///|
fn Session::receive_peer_request(
  self : Session,
  stream : StreamId,
  bytes : Bytes,
) -> Result[Array[SessionAction], SessionError] {
  match self.request_routing.request_stream_routes.get(stream) {
    Some(InboundSubscription(_)) =>
      match self.track_requests.inbound_subscriptions.get(stream) {
        Some(inbound) =>
          if inbound.lifetime.cancelled || inbound.lifetime.peer_send_closed {
            return Ok([])
          }
        None => return Ok([])
      }
    _ => ()
  }
  if self.ignore_late_namespace_peer_request(stream) {
    return Ok([])
  }
  let buffer = match self.request_routing.inbound_buffers.get(stream) {
    Some(value) => value
    None => ByteQueue::new()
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
  match self.ensure_clock_for_buffered_frames(stream, buffer) {
    Ok(_) => ()
    Err(error) => {
      self.request_routing.inbound_buffers[stream] = buffer
      return Err(error)
    }
  }
  let actions : Array[SessionAction] = []
  while !buffer.is_empty() {
    match self.decode_next_session_frame(buffer, RequestStream) {
      Err(error) => {
        // Keep the unprocessed frame buffered so the caller can supply
        // `Clock` and resume processing the same bytes.
        self.request_routing.inbound_buffers[stream] = buffer
        return Err(error)
      }
      Ok(Incomplete) => {
        self.request_routing.inbound_buffers[stream] = buffer
        return Ok(actions)
      }
      Ok(Invalid(error)) => return Err(Decode(error))
      Ok(Complete(message, _)) => {
        match
          (self.request_routing.request_stream_routes.get(stream), message) {
          (None, Fetch(request)) => {
            if !self.peer_request_id_valid(request.request_id) {
              return Err(InvalidRequestId)
            }
            let request_id = RequestId(request.request_id)
            if self.peer_request_id_seen(request_id) {
              return Err(DuplicateRequestId)
            }
            self.request_routing.peer_request_ids[request_id] = stream
            let inbound_request = InboundRequest::new(request_id, stream)
            if !valid_fetch_group_order(request.parameters) {
              let error = @protocol.RequestErrorMessage::{
                code: 0x11UL,
                retry_interval: 0UL,
                reason: b"",
                redirect: b"",
              }
              let error_bytes = match @protocol.encode_request_error(error) {
                Ok(value) => value
                Err(codec_error) => return Err(Encoding(codec_error))
              }
              actions.push(SendFin(stream, error_bytes))
              self.emit_notice(
                Fetch(PeerFetchRejectedNotice(inbound_request, error)),
              )
              continue
            }
            let (start, end) = fetch_range_from_location_filter(
              fetch_location_filter(request.parameters),
            )
            if @moq_core.fetch_range_invalid(
                fetch_core_point(start),
                fetch_core_point(end),
              ) {
              let error = @protocol.RequestErrorMessage::{
                code: 0x11UL,
                retry_interval: 0UL,
                reason: b"",
                redirect: b"",
              }
              let error_bytes = match @protocol.encode_request_error(error) {
                Ok(value) => value
                Err(codec_error) => return Err(Encoding(codec_error))
              }
              actions.push(SendFin(stream, error_bytes))
              self.emit_notice(
                Fetch(PeerFetchRejectedNotice(inbound_request, error)),
              )
            } else if self.control.control_goaway_sent {
              let error = @protocol.RequestErrorMessage::{
                code: request_error_going_away,
                retry_interval: 0UL,
                reason: b"",
                redirect: b"",
              }
              let error_bytes = match @protocol.encode_request_error(error) {
                Ok(value) => value
                Err(codec_error) => return Err(Encoding(codec_error))
              }
              actions.push(SendFin(stream, error_bytes))
              self.emit_notice(
                Fetch(PeerFetchRejectedNotice(inbound_request, error)),
              )
            } else if range_filters_invalid(
                request.parameters,
                self.local_max_filter_ranges,
              ) {
              let error = @protocol.RequestErrorMessage::{
                code: 0x36UL,
                retry_interval: 0UL,
                reason: b"",
                redirect: b"",
              }
              let error_bytes = match @protocol.encode_request_error(error) {
                Ok(value) => value
                Err(codec_error) => return Err(Encoding(codec_error))
              }
              actions.push(SendFin(stream, error_bytes))
              self.emit_notice(
                Fetch(PeerFetchRejectedNotice(inbound_request, error)),
              )
            } else {
              self.set_request_stream_owner(stream, FetchResponse(request_id))
              self.fetch.fetches[request_id] = new_client_fetch(
                request_id,
                request.track,
                start,
                end,
                false,
                Some(stream),
                request.parameters,
              )
              self.emit_notice(
                Fetch(
                  PeerFetchRequestedNotice(
                    inbound_request,
                    request.track,
                    start,
                    end,
                    request.parameters,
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
            self.request_routing.peer_request_ids[request_id] = stream
            let inbound_subscription = InboundRequest::new(request_id, stream)
            if self.control.control_goaway_sent {
              let error = match
                @protocol.encode_request_error({
                  code: request_error_going_away,
                  retry_interval: 0UL,
                  reason: b"",
                  redirect: b"",
                }) {
                Ok(value) => value
                Err(error) => return Err(Encoding(error))
              }
              actions.push(SendFin(stream, error))
            } else if range_filters_invalid(
                request.parameters,
                self.local_max_filter_ranges,
              ) {
              let error = @protocol.RequestErrorMessage::{
                code: 0x36UL,
                retry_interval: 0UL,
                reason: b"",
                redirect: b"",
              }
              let encoded = match @protocol.encode_request_error(error) {
                Ok(value) => value
                Err(error) => return Err(Encoding(error))
              }
              actions.push(SendFin(stream, encoded))
              self.emit_notice(
                Subscribe(PeerSubscriptionRejectedNotice(inbound_subscription)),
              )
            } else {
              self.track_requests.inbound_subscriptions[stream] = {
                request_id,
                track: request.track,
                publisher_request_id: None,
                state: Pending,
                parameters: request.parameters,
                lifetime: @lifecycle.RequestLifetime::new(),
                completed_queued: false,
              }
              self.set_request_stream_owner(
                stream,
                InboundSubscription(request_id),
              )
              self.emit_notice(
                Subscribe(
                  PeerSubscriptionRequestedNotice(
                    inbound_subscription,
                    request.track,
                    request.parameters,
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
            let result = match owner {
              InboundSubscription(_) =>
                self.receive_peer_subscription_update(stream, update)
              NamespacePublicationResponse(_) | PeerNamespacePublication(_) =>
                self.receive_peer_namespace_update(stream, update)
              InboundSubscribeTracks(_) =>
                self.receive_peer_subscribe_tracks_update(stream, update)
              InboundNamespaceSubscription(_) =>
                self.receive_peer_namespace_subscription_update(stream, update)
              _ => return Err(UnexpectedMessage)
            }
            match result {
              Ok(values) => actions.append(values)
              Err(error) => return Err(error)
            }
          }
          _ => return Err(UnexpectedMessage)
        }
        if self.state == Closed {
          return Ok(actions)
        }
      }
    }
  }
  self.request_routing.inbound_buffers.remove(stream)
  Ok(actions)
}

///|
fn Session::find_publisher(
  self : Session,
  track : @protocol.TrackName,
) -> RequestId? {
  for (request_id, request) in self.track_requests.requests {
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
  for (request_id, request) in self.namespaces.namespace_requests {
    if request.locally_initiated &&
      request.state.is_accepted() &&
      !request.lifetime.cancelled &&
      !request.lifetime.peer_send_closed &&
      track.namespace_fields.has_prefix(request.track_namespace.fields) {
      return Some(request_id)
    }
  }
  None
}

///|
fn Session::track_aliases_in_use(self : Session) -> FixedArray[UInt64] {
  let used : Array[UInt64] = []
  for (_, request) in self.track_requests.requests {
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
/// Register an inbound SUBSCRIBE that falls under an accepted PUBLISH_NAMESPACE
/// as a publishing track so the existing subscription and Object paths can
/// assign a Track Alias and forward Objects.
fn Session::register_namespace_publisher_track(
  self : Session,
  track : @protocol.TrackName,
) -> RequestId {
  self.insert_local_published_track(track, b"", [], false, true).0
}

///|
/// Accept a peer SUBSCRIBE that targets one of this session's published tracks.
pub fn Session::accept_subscription(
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
  let inbound = match self.track_requests.inbound_subscriptions.get(stream) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  if !inbound.state.is_pending() {
    return Err(UnexpectedMessage)
  }
  let mut publisher_request_id = RequestId(0UL)
  let mut create_namespace_publisher = false
  let mut preview_alias : TrackAlias? = None
  match inbound.publisher_request_id {
    Some(value) => publisher_request_id = value
    None =>
      match publisher {
        Some(request_id) => {
          let record = match self.track_requests.requests.get(request_id) {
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
                  // Preview the request ID and alias that registering the
                  // namespace publisher will allocate, so the SUBSCRIBE_OK
                  // encoding can complete before any state changes.
                  let preview_request_id = @lifecycle.allocate_request_id(
                    self.next_request_id,
                  )
                  let preview_track_alias = @lifecycle.allocate_track_alias(
                    self.track_requests.next_track_alias,
                    self.track_aliases_in_use(),
                  )
                  publisher_request_id = RequestId(
                    preview_request_id.request_id,
                  )
                  preview_alias = Some(
                    TrackAlias(preview_track_alias.track_alias),
                  )
                  create_namespace_publisher = true
                }
                None => return Err(TrackNotPublished)
              }
          }
      }
  }
  let encode_alias = match preview_alias {
    Some(track_alias) => track_alias
    None =>
      match self.track_requests.requests.get(publisher_request_id) {
        Some(record) =>
          match record.track_alias {
            Some(track_alias) => track_alias
            None => return Err(TrackNotPublished)
          }
        None => return Err(TrackNotPublished)
      }
  }
  let encode_largest = match preview_alias {
    Some(_) => None
    None =>
      self.track_requests.largest_published_locations.get(publisher_request_id)
  }
  let encode_properties = match preview_alias {
    Some(_) => b""
    None =>
      match self.track_requests.requests.get(publisher_request_id) {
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
        Some((group_id, object_id)) =>
          [{ kind: 0x09UL, value: Location(group_id, object_id), }]
        None => []
      },
      properties: encode_properties,
    }) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  // Encoding succeeded: now commit the publisher binding and subscription.
  if create_namespace_publisher {
    publisher_request_id = self.register_namespace_publisher_track(
      inbound.track,
    )
  }
  inbound.publisher_request_id = Some(publisher_request_id)
  let publisher_request = match
    self.track_requests.requests.get(publisher_request_id) {
    Some(value) => value
    None => return Err(TrackNotPublished)
  }
  inbound.state = Accepted
  let forward = subscription_forward(inbound.parameters)
  let joining_location : @protocol.FetchLocation? = if forward {
    match
      self.track_requests.largest_published_locations.get(publisher_request_id) {
      Some((group_id, object_id)) =>
        Some({ group: group_id, object: object_id, })
      None => None
    }
  } else {
    None
  }
  self.track_requests.published_subscriptions[stream] = {
    opened_stream_count: 0UL,
    open_stream_count: 0UL,
    parameters: inbound.parameters,
    pending_updates: [],
    pending_failure: None,
    resolved_filter: resolve_subscription_filter(
      inbound.parameters,
      self.track_requests.largest_published_locations.get(publisher_request_id),
    ),
    resolved_range_filters: resolve_range_filters(
      inbound.parameters,
      publisher_request.properties,
    ),
    request_id: inbound.request_id,
    publisher_request_id,
    completed_queued: false,
    joining_location,
    forward,
    object_timeout: resolve_delivery_timeout(
      publisher_request.properties,
      inbound.parameters,
      0x02UL,
    ),
    subgroup_timeout: resolve_delivery_timeout(
      publisher_request.properties,
      inbound.parameters,
      0x06UL,
    ),
  }
  if forward && joining_location is None {
    self.add_pending_joining_location(publisher_request_id, stream)
  }
  self.emit_notice(
    Subscribe(
      PeerSubscriptionAcceptedNotice(
        request,
        publisher_request.track_alias.unwrap(),
      ),
    ),
  )
  let actions : Array[SessionAction] = [SendChunk(stream, response)]
  if fill_parameter_list(inbound.parameters) is Some(fill) {
    let filter = fill_location_filter(fill, inbound.parameters)
    match
      resolve_fill_range(
        filter,
        self.track_requests.largest_published_locations.get(
          publisher_request_id,
        ),
      ) {
      Some((start, end)) => {
        self.register_fill_fetch(
          inbound.request_id,
          inbound.request_id,
          publisher_request.track,
          start,
          end,
          false,
          fill,
        )
        self.track_requests.published_subscriptions[stream].opened_stream_count
        = self.track_requests.published_subscriptions[stream].opened_stream_count +
          1UL
        actions.push(OpenStream(Unidirectional, FetchData(inbound.request_id)))
      }
      None => ()
    }
  }
  Ok(self.finish_actions(actions))
}

///|
/// Reject a peer SUBSCRIBE with REQUEST_ERROR.
pub fn Session::reject_subscription(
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
  let inbound = match self.track_requests.inbound_subscriptions.get(stream) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  if !inbound.state.is_pending() {
    return Err(UnexpectedMessage)
  }
  let response = match @protocol.encode_request_error(error) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  inbound.state = Terminal
  self.retention_dirty = true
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
  self.request_routing.request_goaway_deadlines.remove(stream)
  let inbound = match self.track_requests.inbound_subscriptions.get(stream) {
    Some(value) => value
    None => return []
  }
  self.refresh_request_stream_route(stream)
  if inbound.state.is_terminal() &&
    !self.has_pending_publish_done(stream) &&
    !inbound.lifetime.cancelled {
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
  let error_code = inbound.lifetime.cancel_error_code.unwrap()
  inbound.state = Terminal
  self.retention_dirty = true
  self.request_routing.inbound_buffers.remove(stream)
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
  guard self.track_requests.requests.get(request_id) is Some(request) &&
    request.namespace_publisher else {
    return
  }
  for (_, inbound) in self.track_requests.inbound_subscriptions {
    if inbound.publisher_request_id == Some(request_id) &&
      !inbound.state.is_terminal() {
      return
    }
  }
  request.mark_terminal(self)
}
