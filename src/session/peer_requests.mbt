///|
fn Session::receive_peer_request(
  self : Session,
  stream : StreamId,
  bytes : Bytes,
) -> Result[Array[SessionAction], SessionError] {
  match self.streams.owner(stream) {
    Some(owner) if owner.family() == InboundSubscriptionFamily =>
      match self.requests.inbound_subscription(stream) {
        Some(inbound) =>
          if inbound.core.lifetime.cancelled ||
            inbound.core.lifetime.peer_send_closed {
            return Ok([])
          }
        None => return Ok([])
      }
    _ => ()
  }
  if self.ignore_late_namespace_peer_request(stream) {
    return Ok([])
  }
  let buffer = match self.streams.inbound_buffer(stream) {
    Some(value) => value
    None => ByteQueue::tracked(self.buffer_counter)
  }
  if buffer_limit_exceeded(
      buffer.length(),
      bytes.length(),
      self.config.request_stream_buffer_limit,
    ) {
    return Err(BufferLimitExceeded)
  }
  match self.ensure_session_buffer_budget(bytes.length()) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  buffer.append(bytes)
  let actions : Array[SessionAction] = []
  while !buffer.is_empty() {
    match self.decode_next_session_frame(buffer, RequestStream) {
      Err(error) => {
        self.streams.set_inbound_buffer(stream, buffer)
        return Err(error)
      }
      Ok(Incomplete(_)) => {
        self.streams.set_inbound_buffer(stream, buffer)
        return Ok(actions)
      }
      Ok(Invalid(error)) => {
        let mut malformed_properties = error.field == ObjectPropertiesField
        match error.cause() {
          InvalidTrackPropertyValue => malformed_properties = false
          _ => ()
        }
        let stream_unowned = match self.streams.owner(stream) {
          None => true
          Some(_) => false
        }
        if malformed_properties && stream_unowned {
          match @protocol.peek_publish_identity_view(buffer.view()) {
            Some((publish_request_id, track)) => {
              let request_id = RequestId(publish_request_id)
              let reason = malformed_reason_for_track_property_cause(
                error.cause(),
              )
              for
                action in self.handle_malformed_track(
                  track,
                  reason,
                  Some(request_id),
                  false,
                ) {
                actions.push(action)
              }
              self.release_inbound_buffer(stream)
              self.streams.set_stream_kind(stream, Discarded)
              let code = @protocol.stream_reset_malformed_track
              actions.push(AbortSend(stream, code))
              actions.push(StopReceiving(stream, code))
              return Ok(actions)
            }
            None => ()
          }
        }
        return Err(Decode(error))
      }
      Ok(Complete(message, _)) => {
        match (self.streams.owner(stream), message) {
          (None, Fetch(request)) => {
            if !self.peer_request_id_valid(request.request_id) {
              return Err(InvalidRequestId)
            }
            let request_id = RequestId(request.request_id)
            if self.peer_request_id_seen(request_id) {
              return Err(DuplicateRequestId)
            }
            let inbound_request = InboundRequest::new(request_id, stream)
            let parameters = match
              self.resolve_inbound_auth_tokens(request.parameters) {
              Ok(value) => value
              Err(Close(error)) => return Err(error)
              Err(Reject(code)) => {
                let error = auth_token_request_error(code)
                let error_bytes = match @protocol.encode_request_error(error) {
                  Ok(value) => value
                  Err(codec_error) => return Err(Encoding(codec_error))
                }
                self.requests.map_peer_request(request_id, stream)
                actions.push(SendFin(stream, error_bytes))
                self.emit_notice(
                  Fetch(PeerFetchRejectedNotice(inbound_request, error)),
                )
                continue
              }
            }
            if request.track.is_reserved_namespace() ||
              @protocol.parameters_reference_reserved_namespace(parameters) {
              let error = @protocol.RequestErrorMessage::does_not_exist()
              let error_bytes = match @protocol.encode_request_error(error) {
                Ok(value) => value
                Err(codec_error) => return Err(Encoding(codec_error))
              }
              self.requests.map_peer_request(request_id, stream)
              actions.push(SendFin(stream, error_bytes))
              self.emit_notice(
                Fetch(PeerFetchRejectedNotice(inbound_request, error)),
              )
              continue
            }
            let filter = fetch_location_filter(parameters)
            let resolved = match self.find_publisher(request.track) {
              Some(publisher_id) =>
                match
                  fetch_range_from_location_filter(
                    filter,
                    self.requests.largest_published_location(publisher_id),
                  ) {
                  Some((start, end)) => Some((start, end, Resolved(start, end)))
                  None => None
                }
              None =>
                match filter {
                  RelativeStart(_) | NextObject =>
                    Some(
                      (
                        fetch_location(0UL, 0UL),
                        fetch_location(0xffffffffffffffffUL, 0UL),
                        Unresolved,
                      ),
                    )
                  _ =>
                    match fetch_range_from_location_filter(filter, None) {
                      Some((start, end)) =>
                        Some((start, end, Resolved(start, end)))
                      None => None
                    }
                }
            }
            guard resolved is Some((start, end, bounds)) else {
              let error = @protocol.RequestErrorMessage::invalid_range()
              let error_bytes = match @protocol.encode_request_error(error) {
                Ok(value) => value
                Err(codec_error) => return Err(Encoding(codec_error))
              }
              self.requests.map_peer_request(request_id, stream)
              actions.push(SendFin(stream, error_bytes))
              self.emit_notice(
                Fetch(PeerFetchRejectedNotice(inbound_request, error)),
              )
              continue
            }
            if @protocol.fetch_range_invalid(start, end) {
              let error = @protocol.RequestErrorMessage::invalid_range()
              let error_bytes = match @protocol.encode_request_error(error) {
                Ok(value) => value
                Err(codec_error) => return Err(Encoding(codec_error))
              }
              self.requests.map_peer_request(request_id, stream)
              actions.push(SendFin(stream, error_bytes))
              self.emit_notice(
                Fetch(PeerFetchRejectedNotice(inbound_request, error)),
              )
            } else if self.control.goaway_sent() ||
              self.control.goaway_received() {
              let error = @protocol.RequestErrorMessage::going_away()
              let error_bytes = match @protocol.encode_request_error(error) {
                Ok(value) => value
                Err(codec_error) => return Err(Encoding(codec_error))
              }
              self.requests.map_peer_request(request_id, stream)
              actions.push(SendFin(stream, error_bytes))
              self.emit_notice(
                Fetch(PeerFetchRejectedNotice(inbound_request, error)),
              )
            } else if range_filters_invalid(
                parameters,
                self.local_max_filter_ranges,
              ) {
              let error = @protocol.RequestErrorMessage::invalid_filter()
              let error_bytes = match @protocol.encode_request_error(error) {
                Ok(value) => value
                Err(codec_error) => return Err(Encoding(codec_error))
              }
              self.requests.map_peer_request(request_id, stream)
              actions.push(SendFin(stream, error_bytes))
              self.emit_notice(
                Fetch(PeerFetchRejectedNotice(inbound_request, error)),
              )
            } else {
              self.requests.map_peer_request(request_id, stream)
              self.set_request_stream_owner(stream, FetchResponse(request_id))
              self.requests.insert_fetch(
                request_id,
                new_client_fetch(
                  request_id,
                  request.track,
                  start,
                  end,
                  false,
                  Some(stream),
                  parameters,
                  self.buffer_counter,
                ),
              )
              self.emit_notice(
                Fetch(
                  PeerFetchRequestedNotice(
                    inbound_request,
                    request.track,
                    bounds,
                    parameters,
                  ),
                ),
              )
            }
          }
          (None, SubscribeTracks(request)) =>
            match self.receive_peer_subscribe_tracks(stream, request) {
              Ok(values) => actions.append(values)
              Err(error) => return Err(error)
            }
          (None, SubscribeNamespace(request)) =>
            match self.receive_peer_namespace_subscription(stream, request) {
              Ok(values) => actions.append(values)
              Err(error) => return Err(error)
            }
          (None, Subscribe(request)) => {
            if !self.peer_request_id_valid(request.request_id) {
              return Err(InvalidRequestId)
            }
            let request_id = RequestId(request.request_id)
            if self.peer_request_id_seen(request_id) {
              return Err(DuplicateRequestId)
            }
            let inbound_subscription = InboundRequest::new(request_id, stream)
            let parameters = match
              self.resolve_inbound_auth_tokens(request.parameters) {
              Ok(value) => value
              Err(Close(error)) => return Err(error)
              Err(Reject(code)) => {
                let error = auth_token_request_error(code)
                let encoded = match @protocol.encode_request_error(error) {
                  Ok(value) => value
                  Err(error) => return Err(Encoding(error))
                }
                self.requests.map_peer_request(request_id, stream)
                actions.push(SendFin(stream, encoded))
                self.emit_notice(
                  Subscribe(
                    PeerSubscriptionRejectedNotice(inbound_subscription),
                  ),
                )
                continue
              }
            }
            if request.track.is_reserved_namespace() ||
              @protocol.parameters_reference_reserved_namespace(parameters) {
              let error = @protocol.RequestErrorMessage::does_not_exist()
              let encoded = match @protocol.encode_request_error(error) {
                Ok(value) => value
                Err(error) => return Err(Encoding(error))
              }
              self.requests.map_peer_request(request_id, stream)
              actions.push(SendFin(stream, encoded))
              self.emit_notice(
                Subscribe(PeerSubscriptionRejectedNotice(inbound_subscription)),
              )
              continue
            }
            if self.control.goaway_sent() || self.control.goaway_received() {
              let error_message = @protocol.RequestErrorMessage::going_away()
              let error = match @protocol.encode_request_error(error_message) {
                Ok(value) => value
                Err(error) => return Err(Encoding(error))
              }
              self.requests.map_peer_request(request_id, stream)
              actions.push(SendFin(stream, error))
              self.emit_notice(
                Subscribe(PeerSubscriptionRejectedNotice(inbound_subscription)),
              )
            } else if range_filters_invalid(
                parameters,
                self.local_max_filter_ranges,
              ) {
              let error = @protocol.RequestErrorMessage::invalid_filter()
              let encoded = match @protocol.encode_request_error(error) {
                Ok(value) => value
                Err(error) => return Err(Encoding(error))
              }
              self.requests.map_peer_request(request_id, stream)
              actions.push(SendFin(stream, encoded))
              self.emit_notice(
                Subscribe(PeerSubscriptionRejectedNotice(inbound_subscription)),
              )
            } else {
              self.requests.map_peer_request(request_id, stream)
              self.requests.insert_inbound_subscription(stream, {
                request_id,
                track: request.track,
                publisher_request_id: None,
                parameters,
                core: RequestCore::new(self.buffer_counter, Some(stream)),
                group_order: Ascending,
              })
              self.set_request_stream_owner(
                stream,
                InboundSubscription(request_id),
              )
              self.emit_notice(
                Subscribe(
                  PeerSubscriptionRequestedNotice(
                    inbound_subscription,
                    request.track,
                    parameters,
                  ),
                ),
              )
            }
          }
          (None, Publish(request)) =>
            match self.receive_peer_publication(stream, request) {
              Ok(values) => actions.append(values)
              Err(error) => return Err(error)
            }
          (None, TrackStatus(request)) =>
            match self.receive_peer_track_status(stream, request) {
              Ok(values) => actions.append(values)
              Err(error) => return Err(error)
            }
          (None, PublishNamespace(request)) =>
            match self.receive_peer_namespace_publication(stream, request) {
              Ok(values) => actions.append(values)
              Err(error) => return Err(error)
            }
          (Some(owner), GoAway(goaway)) if owner.accepts_peer_goaway() =>
            match self.receive_request_goaway(stream, goaway) {
              Ok(values) => actions.append(values)
              Err(error) => return Err(error)
            }
          (Some(owner), RequestUpdate(update)) => {
            let result = match owner.family() {
              InboundSubscriptionFamily =>
                self.receive_peer_subscription_update(stream, update)
              NamespaceRequestFamily =>
                self.receive_peer_namespace_update(stream, update)
              InboundSubscribeTracksFamily =>
                self.receive_peer_subscribe_tracks_update(stream, update)
              InboundNamespaceSubscriptionFamily =>
                self.receive_peer_namespace_subscription_update(stream, update)
              _ => return Err(UnexpectedPeerMessage)
            }
            match result {
              Ok(values) => actions.append(values)
              Err(error) => return Err(error)
            }
          }
          _ => return Err(UnexpectedPeerMessage)
        }
        if self.lifecycle.is_closed() {
          return Ok(actions)
        }
      }
    }
  }
  self.release_inbound_buffer(stream)
  Ok(actions)
}

///|
fn Session::find_publisher(
  self : Session,
  track : @protocol.TrackName,
) -> RequestId? {
  for (request_id, request) in self.requests.all_track_requests() {
    if request.kind == Publishing &&
      request.track == track &&
      request.is_accepted() &&
      !request.is_terminal() {
      return Some(request_id)
    }
  }
  None
}

///|
fn Session::find_namespace_publisher(
  self : Session,
  track : @protocol.TrackName,
) -> RequestId? {
  for (request_id, request) in self.requests.all_namespace_requests() {
    if request.locally_initiated &&
      request.core.state.is_accepted() &&
      !request.core.lifetime.cancelled &&
      !request.core.lifetime.peer_send_closed &&
      track.namespace_fields.has_prefix(request.track_namespace.fields) {
      return Some(request_id)
    }
  }
  None
}

///|
fn Session::track_aliases_in_use(self : Session) -> FixedArray[UInt64] {
  let used : Array[UInt64] = []
  for (_, request) in self.requests.all_track_requests() {
    match request.track_alias {
      Some(track_alias) => used.push(track_alias.to_uint64())
      None => ()
    }
  }
  let result = FixedArray::make(used.length(), 0UL)
  for i = 0; i < used.length(); i = i + 1 {
    result[i] = used[i]
  }
  result
}

///|
fn Session::register_namespace_publisher_track(
  self : Session,
  track : @protocol.TrackName,
) -> Result[RequestId, SessionError] {
  match self.insert_local_published_track(track, 0UL, b"", [], false, true) {
    Ok(value) => Ok(value.0)
    Err(error) => Err(error)
  }
}

///|
fn Session::preview_namespace_publisher(
  self : Session,
) -> (RequestId, TrackAlias) {
  let request_id = RequestId(self.request_ids.peek())
  let track_alias = @lifecycle.allocate_track_alias(
    self.requests.next_track_alias,
    self.track_aliases_in_use(),
  )
  (request_id, TrackAlias(track_alias.track_alias))
}

///|
/// The peer SUBSCRIBE must target one of this session's published tracks.
#warnings("-unused_default_value")
/// @effects-api
fn Session::accept_subscription(
  self : Session,
  request : InboundRequest,
  publisher~ : RequestId? = None,
) -> Result[Array[SessionAction], SessionError] {
  let stream = request.stream
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match self.validate_inbound_request_route(request, InboundSubscriptionRoute) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let inbound = match self.requests.inbound_subscription(stream) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  if !inbound.core.state.is_pending() {
    return Err(UnexpectedMessage)
  }
  let mut publisher_request_id = RequestId(0UL)
  let mut namespace_preview : (RequestId, TrackAlias)? = None
  match inbound.publisher_request_id {
    Some(value) => publisher_request_id = value
    None =>
      match publisher {
        Some(request_id) => {
          let record = match self.requests.track_request(request_id) {
            Some(value) => value
            None => return Err(TrackNotPublished)
          }
          if !record.locally_initiated ||
            record.kind != Publishing ||
            record.track != inbound.track ||
            !record.is_accepted() ||
            record.is_terminal() {
            return Err(TrackNotPublished)
          }
          publisher_request_id = request_id
        }
        None =>
          match self.find_publisher(inbound.track) {
            Some(value) => publisher_request_id = value
            None =>
              match self.find_namespace_publisher(inbound.track) {
                Some(_) => {
                  let preview = self.preview_namespace_publisher()
                  publisher_request_id = preview.0
                  namespace_preview = Some(preview)
                }
                None => return Err(TrackNotPublished)
              }
          }
      }
  }
  let encode_alias = match namespace_preview {
    Some((_, track_alias)) => track_alias
    None =>
      match self.requests.track_request(publisher_request_id) {
        Some(record) =>
          match record.track_alias {
            Some(track_alias) => track_alias
            None => return Err(TrackNotPublished)
          }
        None => return Err(TrackNotPublished)
      }
  }
  let encode_largest = match namespace_preview {
    Some(_) => None
    None => self.requests.largest_published_location(publisher_request_id)
  }
  let encode_properties = match namespace_preview {
    Some(_) => b""
    None =>
      match self.requests.track_request(publisher_request_id) {
        Some(record) =>
          if @protocol.include_properties_requested(inbound.parameters) {
            record.properties
          } else {
            b""
          }
        None => return Err(TrackNotPublished)
      }
  }
  let response = match
    @protocol.encode_subscribe_ok({
      track_alias: encode_alias.to_uint64(),
      parameters: match encode_largest {
        Some((group_id, object_id)) => [LargestObject(group_id, object_id)]
        None => []
      },
      properties: encode_properties,
    }) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  if namespace_preview is Some(_) {
    publisher_request_id = match
      self.register_namespace_publisher_track(inbound.track) {
      Ok(value) => value
      Err(error) => return Err(error)
    }
  }
  inbound.publisher_request_id = Some(publisher_request_id)
  self.requests.relink_inbound_subscription(stream, Some(publisher_request_id))
  let publisher_request = match
    self.requests.track_request(publisher_request_id) {
    Some(value) => value
    None => return Err(TrackNotPublished)
  }
  inbound.group_order = subscription_group_order(
    inbound.parameters,
    publisher_request.properties,
  )
  inbound.core.state = Accepted
  let forward = subscription_forward(inbound.parameters)
  let joining_location : @protocol.FetchLocation? = if forward {
    match self.requests.largest_published_location(publisher_request_id) {
      Some((group_id, object_id)) =>
        Some({ group: group_id, object: object_id, })
      None => None
    }
  } else {
    None
  }
  self.requests.insert_published_subscription(stream, {
    opened_stream_count: 0UL,
    open_stream_count: 0UL,
    parameters: inbound.parameters,
    pending_updates: [],
    pending_failure: None,
    resolved_filter: resolve_subscription_filter(
      inbound.parameters,
      self.requests.largest_published_location(publisher_request_id),
    ),
    resolved_range_filters: resolve_range_filters(
      inbound.parameters,
      publisher_request.properties,
    ),
    request_id: inbound.request_id,
    publisher_request_id,
    core: RequestCore::new(self.buffer_counter, Some(stream)),
    joining_location,
    forward,
    object_timeout: resolve_delivery_timeout(
      publisher_request.properties,
      inbound.parameters,
      @protocol.track_property_object_delivery_timeout,
    ),
    subgroup_timeout: resolve_delivery_timeout(
      publisher_request.properties,
      inbound.parameters,
      @protocol.track_property_subgroup_delivery_timeout,
    ),
  })
  if forward && joining_location is None {
    self.add_pending_joining_location(publisher_request_id, stream)
  }
  self.emit_notice(
    Subscribe(
      PeerSubscriptionAcceptedNotice(
        request,
        match publisher_request.track_alias {
          Some(track_alias) => track_alias
          None => return Err(UnknownRequest)
        },
      ),
    ),
  )
  let actions : Array[SessionAction] = [SendChunk(stream, response)]
  if fill_parameter_list(inbound.parameters) is Some(fill) {
    let filter = fill_location_filter(fill, inbound.parameters)
    match
      resolve_fill_range(
        filter,
        self.requests.largest_published_location(publisher_request_id),
      ) {
      Some((start, end)) => {
        self.register_fill_fetch(
          inbound.request_id,
          inbound.request_id,
          publisher_request.track,
          start,
          end,
          false,
          without_fill_parameters(
            @protocol.merge_parameters(inbound.parameters, fill),
          ),
        )
        match self.requests.published_subscription(stream) {
          Some(subscription) =>
            subscription.opened_stream_count = subscription.opened_stream_count +
              1UL
          None => ()
        }
        actions.push(OpenStream(Unidirectional, FetchData(inbound.request_id)))
      }
      None => ()
    }
  }
  Ok(self.finish_actions(actions))
}

///|
#warnings("-missing_doc")
/// @effects-api
fn Session::reject_subscription(
  self : Session,
  request : InboundRequest,
  error : @protocol.RequestErrorMessage,
) -> Result[Array[SessionAction], SessionError] {
  let stream = request.stream
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match self.validate_inbound_request_route(request, InboundSubscriptionRoute) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let inbound = match self.requests.inbound_subscription(stream) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  if !inbound.core.state.is_pending() {
    return Err(UnexpectedMessage)
  }
  let response = match @protocol.encode_request_error(error) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  inbound.core.state = Terminal
  self.requests.relink_inbound_subscription(stream, None)
  let fill_actions = self.remove_fill_fetches(inbound.request_id, error.code)
  self.note_request_local_fin(stream)
  self.finish_idle_namespace_publisher(inbound.publisher_request_id)
  self.emit_notice(Subscribe(PeerSubscriptionRejectedNotice(request)))
  Ok(self.finish_actions(fill_actions + [SendFin(stream, response)]))
}

///|
fn Session::end_inbound_subscription(
  self : Session,
  stream : StreamId,
  event : @lifecycle.RequestLifetimeEvent,
) -> Array[SessionAction] {
  self.clear_request_goaway_deadlines(stream)
  let inbound = match self.requests.inbound_subscription(stream) {
    Some(value) => value
    None => return []
  }
  self.refresh_request_stream_route(stream)
  if inbound.core.state.is_terminal() &&
    !self.has_pending_publish_done(stream) &&
    !inbound.core.lifetime.cancelled {
    guard self.advance_request_stream_route_lifetime(stream, event, true)
      is Some(_) else {
      return []
    }
    self.refresh_request_stream_route(stream)
    return []
  }
  let update = match
    self.transition_request_stream_route_lifetime(stream, event, true) {
    Some(value) => value
    None => return []
  }
  self.refresh_request_stream_route(stream)
  let effects = update.actions
  if !effects.abort_send && !effects.stop_receiving && !effects.notify_end {
    return []
  }
  let error_code = inbound.core.lifetime.cancel_error_code.unwrap_or(1UL)
  inbound.core.state = Terminal
  // Removing the published subscription record below unlinks this stream from
  // every publisher, so relinking it here would only be undone immediately.
  if self.requests.published_subscription(stream) is None {
    self.requests.relink_inbound_subscription(
      stream,
      inbound.publisher_request_id,
    )
  }
  self.release_inbound_buffer(stream)
  let actions : Array[SessionAction] = self.remove_fill_fetches(
    inbound.request_id,
    error_code,
  )
  if effects.abort_send {
    actions.push(AbortSend(stream, error_code))
  }
  if effects.stop_receiving {
    actions.push(StopReceiving(stream, error_code))
  }
  actions.append(self.cancel_outgoing_object_streams(stream, error_code))
  if effects.notify_end {
    self.emit_notice(
      Subscribe(
        PeerSubscriptionEndedNotice(
          InboundRequest::new(inbound.request_id, stream),
          inbound.track,
        ),
      ),
    )
  }
  self.finish_idle_namespace_publisher(inbound.publisher_request_id)
  actions
}

///|
fn Session::finish_idle_namespace_publisher(
  self : Session,
  request_id : RequestId?,
) -> Unit {
  guard request_id is Some(request_id) else { return }
  guard self.requests.track_request(request_id) is Some(request) &&
    request.namespace_publisher else {
    return
  }
  for (_, inbound) in self.requests.all_inbound_subscriptions() {
    if inbound.publisher_request_id == Some(request_id) &&
      !inbound.core.state.is_terminal() {
      return
    }
  }
  request.mark_terminal()
}

///|
/// Outcome of the shared inbound-request admission path.
priv enum InboundRequestStart {
  Started(InboundRequest, Array[@protocol.MessageParameter])
  Rejected(Array[SessionAction])
}

///|
/// Family-specific early validation hook run after token resolution and
/// reserved-namespace checks and before the GOAWAY rejection.
priv enum InboundRequestCheck {
  Proceed
  Reject(@protocol.RequestErrorMessage)
  Fail(SessionError)
}

///|
fn Session::reject_inbound_request(
  self : Session,
  stream : StreamId,
  token : InboundRequest,
  error : @protocol.RequestErrorMessage,
  reject : (InboundRequest, @protocol.RequestErrorMessage) -> Unit,
) -> Result[Array[SessionAction], SessionError] {
  let bytes = match @protocol.encode_request_error(error) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  self.requests.map_peer_request(token.request_id(), stream)
  reject(token, error)
  Ok([SendFin(stream, bytes)])
}

///|
/// Shared admission path for peer-initiated requests in every family. The
/// order is fixed in one place: Request ID parity and duplicate detection,
/// Authorization Token resolution, reserved-namespace rejection, family early
/// validation, and finally GOAWAY rejection. The peer-request map is updated
/// only after every check and the rejection encode succeed, so an `Err`
/// leaves no request state behind. Rejections encode the REQUEST_ERROR before
/// emitting the family notice and return the stream FIN action; protocol
/// errors are returned as `Err`.
fn Session::begin_inbound_request(
  self : Session,
  stream : StreamId,
  raw_request_id : UInt64,
  parameters : Array[@protocol.MessageParameter],
  namespace_reserved : Bool,
  check_stream_unused : Bool,
  reject : (InboundRequest, @protocol.RequestErrorMessage) -> Unit,
  validate : (Array[@protocol.MessageParameter]) -> InboundRequestCheck,
) -> Result[InboundRequestStart, SessionError] {
  if check_stream_unused && self.request_stream_exists(stream) {
    return Err(UnexpectedPeerMessage)
  }
  if !self.peer_request_id_valid(raw_request_id) {
    return Err(InvalidRequestId)
  }
  let request_id = RequestId(raw_request_id)
  if self.peer_request_id_seen(request_id) {
    return Err(DuplicateRequestId)
  }
  let token = InboundRequest::new(request_id, stream)
  let parameters = match self.resolve_inbound_auth_tokens(parameters) {
    Ok(value) => value
    Err(Close(error)) => return Err(error)
    Err(Reject(code)) => {
      let error = auth_token_request_error(code)
      return match self.reject_inbound_request(stream, token, error, reject) {
        Ok(actions) => Ok(Rejected(actions))
        Err(error) => Err(error)
      }
    }
  }
  if namespace_reserved ||
    @protocol.parameters_reference_reserved_namespace(parameters) {
    let error = @protocol.RequestErrorMessage::does_not_exist()
    return match self.reject_inbound_request(stream, token, error, reject) {
      Ok(actions) => Ok(Rejected(actions))
      Err(error) => Err(error)
    }
  }
  match validate(parameters) {
    Proceed => ()
    Reject(error) =>
      return match self.reject_inbound_request(stream, token, error, reject) {
        Ok(actions) => Ok(Rejected(actions))
        Err(error) => Err(error)
      }
    Fail(error) => return Err(error)
  }
  if self.control.goaway_sent() || self.control.goaway_received() {
    let error = @protocol.RequestErrorMessage::going_away()
    return match self.reject_inbound_request(stream, token, error, reject) {
      Ok(actions) => Ok(Rejected(actions))
      Err(error) => Err(error)
    }
  }
  Ok(Started(token, parameters))
}
