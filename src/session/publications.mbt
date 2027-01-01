///|
#warnings("-unused_default_value")
/// @effects-api
fn Session::accept_publication(
  self : Session,
  request : InboundRequest,
  response~ : @protocol.RequestOkMessage = { parameters: [], properties: b"", },
) -> Result[Array[SessionAction], SessionError] {
  let stream = request.stream
  let request_id = request.request_id
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match self.validate_inbound_request_route(request, PeerPublicationRoute) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  guard self.requests.track_request(request_id) is Some(stored) else {
    return Err(UnknownStream)
  }
  if stored.locally_initiated || stored.kind != Subscribing {
    return Err(UnknownStream)
  }
  if !stored.core.state.is_pending() {
    return Err(UnexpectedMessage)
  }
  let bytes = match @protocol.encode_request_ok(response, Publish) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  stored.mark_accepted()
  self.emit_notice(Publish(PeerPublicationAcceptedNotice(request)))
  let early_actions = match stored.track_alias {
    Some(track_alias) => {
      let datagram_actions = self.drain_early_datagrams_for_alias(track_alias)
      match self.drain_early_object_streams_for_alias(track_alias) {
        Ok(value) => datagram_actions + value
        Err(error) => return Err(error)
      }
    }
    None => []
  }
  Ok(self.finish_actions([SendChunk(stream, bytes)] + early_actions))
}

///|
/// @effects-api
fn Session::reject_publication(
  self : Session,
  request : InboundRequest,
  error : @protocol.RequestErrorMessage,
) -> Result[Array[SessionAction], SessionError] {
  let stream = request.stream
  let request_id = request.request_id
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match self.validate_inbound_request_route(request, PeerPublicationRoute) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  guard self.requests.track_request(request_id) is Some(stored) else {
    return Err(UnknownStream)
  }
  if stored.locally_initiated ||
    stored.kind != Subscribing ||
    !stored.core.state.is_pending() {
    return Err(UnexpectedMessage)
  }
  let bytes = match @protocol.encode_request_error(error) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  stored.mark_terminal()
  ignore(
    self.advance_request_stream_route_lifetime(stream, Cancel(0x20UL), false),
  )
  self.note_request_local_fin(stream)
  let early_actions = self.cleanup_early_data_for_request(
    request_id,
    stored,
    Some(1UL),
  )
  self.emit_notice(Publish(PeerPublicationRejectedNotice(request, error)))
  Ok(self.finish_actions([SendFin(stream, bytes)] + early_actions))
}

///|
/// Registers an already-accepted local publishing track without opening a
/// PUBLISH request stream. The returned Track Alias is reserved for outgoing
/// Objects of this track. `properties` and `parameters` are validated as for
/// `publish_track`. Multiple publishing tracks for the same TrackName may
/// coexist with distinct Track Aliases. Remains available after a received
/// GOAWAY; only a closed session rejects the registration. `initial_group_id`
/// seeds the track's Group ID cursor; republishing a track that a relay may
/// still remember requires the saved `next_group_id` cursor or an
/// epoch-derived seed.
pub fn Session::register_published_track(
  self : Session,
  track : @protocol.TrackName,
  initial_group_id~ : UInt64 = 0UL,
  properties~ : Bytes = b"",
  parameters~ : Array[@protocol.MessageParameter] = [],
) -> Result[(RequestId, TrackAlias), SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if track.is_reserved_namespace() {
    return Err(ReservedNamespace)
  }
  match @protocol.unknown_mandatory_track_property(properties) {
    Err(_) => return Err(InvalidTrackProperties)
    Ok(Some(kind)) => return Err(UnknownMandatoryTrackProperty(kind))
    Ok(None) => ()
  }
  match @protocol.validate_track_properties(properties) {
    Ok(_) => ()
    Err(_) => return Err(InvalidTrackProperties)
  }
  if !self.lifecycle.handshake_complete() {
    return Err(HandshakeNotComplete)
  }
  let dynamic_groups = match track_supports_dynamic_groups(properties) {
    Some(value) => value
    None => return Err(InvalidTrackProperties)
  }
  if range_filters_invalid(parameters, self.peer_max_filter_ranges) {
    return Err(InvalidFilter)
  }
  let parameters = match self.normalize_local_auth_tokens(parameters) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  Ok(
    self.insert_local_published_track(
      track, initial_group_id, properties, parameters, dynamic_groups, false,
    ),
  )
}

///|
fn Session::insert_local_published_track(
  self : Session,
  track : @protocol.TrackName,
  initial_group_id : UInt64,
  properties : Bytes,
  parameters : Array[@protocol.MessageParameter],
  dynamic_groups : Bool,
  namespace_publisher : Bool,
) -> (RequestId, TrackAlias) {
  let request_id = self.allocate_request_id()
  let allocation = @lifecycle.allocate_track_alias(
    self.requests.track_requests.next_track_alias,
    self.track_aliases_in_use(),
  )
  let track_alias = TrackAlias(allocation.track_alias)
  self.requests.track_requests.next_track_alias = allocation.next
  self.requests.track_requests.requests[request_id] = {
    kind: Publishing,
    properties,
    track,
    locally_initiated: true,
    track_alias: Some(track_alias),
    core: RequestCore::accepted(self.buffer_counter, None),
    dynamic_groups,
    object_drain: {
      observed_streams: 0UL,
      active_streams: 0UL,
      pending_done: None,
      pending_done_deadline: None,
      pending_done_expired: false,
      pending_done_timeout_ms: 0UL,
    },
    parameters,
    desired_parameters: [],
    forward: subscription_forward(parameters),
    group_order: subscription_group_order(parameters, properties),
    object_timeout: resolve_delivery_timeout(
      properties, parameters, @protocol.track_property_object_delivery_timeout,
    ),
    subgroup_timeout: resolve_delivery_timeout(
      properties, parameters, @protocol.track_property_subgroup_delivery_timeout,
    ),
    joining_location: None,
    pending_local_update: None,
    update_failed: false,
    fill_parameters: None,
    namespace_publisher,
  }
  self.requests.track_requests.raise_group_id_cursor(track, initial_group_id)
  (request_id, track_alias)
}

///|
/// Requires all inbound subscriptions referencing the track to be terminal;
/// active or pending subscriptions are rejected with `UnexpectedMessage`.
/// @effects-api
fn Session::remove_published_track(
  self : Session,
  request_id : RequestId,
) -> Result[Unit, SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let request = match self.requests.track_request(request_id) {
    Some(value) if value.kind == Publishing && value.locally_initiated => value
    Some(_) => return Err(UnexpectedMessage)
    None => return Err(UnknownRequest)
  }
  if request.core.stream is Some(_) {
    return Err(UnexpectedMessage)
  }
  let related_streams : Array[StreamId] = []
  for (stream, inbound) in self.requests.track_requests.inbound_subscriptions {
    if inbound.publisher_request_id == Some(request_id) ||
      (inbound.publisher_request_id is None && inbound.track == request.track) {
      if !inbound.core.state.is_terminal() {
        return Err(UnexpectedMessage)
      }
      related_streams.push(stream)
    }
  }
  for stream in related_streams {
    match self.requests.published_subscription(stream) {
      Some(subscription) =>
        if !subscription.pending_updates.is_empty() ||
          subscription.pending_failure is Some(_) ||
          subscription.open_stream_count != 0UL ||
          self.has_pending_object_stream_for(stream) ||
          self.has_outgoing_object_stream_for(stream) {
          return Err(UnexpectedMessage)
        } else {
          self.remove_request_record(PublishedSubscriptionRecord(stream))
        }
      None => self.remove_pending_joining_location(request_id, stream)
    }
  }
  self.remove_request_record(TrackRequestRecord(request_id))
  Ok(())
}

///|
fn Session::receive_peer_publication(
  self : Session,
  stream : StreamId,
  message : @protocol.PublishMessage,
) -> Result[Array[SessionAction], SessionError] {
  if !self.peer_request_id_valid(message.request_id) {
    return Err(InvalidRequestId)
  }
  let request_id = RequestId(message.request_id)
  if self.peer_request_id_seen(request_id) {
    return Err(DuplicateRequestId)
  }
  self.router.map_peer_request(request_id, stream)
  let token = InboundRequest::new(request_id, stream)
  let parameters = match self.resolve_inbound_auth_tokens(message.parameters) {
    Ok(value) => value
    Err(Close(error)) => return Err(error)
    Err(Reject(code)) => {
      let error = auth_token_request_error(code)
      let bytes = match @protocol.encode_request_error(error) {
        Ok(value) => value
        Err(error) => return Err(Encoding(error))
      }
      self.emit_notice(Publish(PeerPublicationRejectedNotice(token, error)))
      return Ok([SendFin(stream, bytes)])
    }
  }
  if message.track.is_reserved_namespace() ||
    @protocol.parameters_reference_reserved_namespace(parameters) {
    let error = @protocol.RequestErrorMessage::does_not_exist()
    let bytes = match @protocol.encode_request_error(error) {
      Ok(value) => value
      Err(error) => return Err(Encoding(error))
    }
    self.emit_notice(Publish(PeerPublicationRejectedNotice(token, error)))
    return Ok([SendFin(stream, bytes)])
  }
  match @protocol.unknown_mandatory_track_property(message.properties) {
    Err(_) => return Err(UnexpectedPeerMessage)
    Ok(Some(_)) => {
      let error = @protocol.RequestErrorMessage::unsupported_extension()
      let bytes = match @protocol.encode_request_error(error) {
        Ok(value) => value
        Err(error) => return Err(Encoding(error))
      }
      self.emit_notice(Publish(PeerPublicationRejectedNotice(token, error)))
      return Ok([SendFin(stream, bytes)])
    }
    Ok(None) => ()
  }
  if self.control.goaway_sent() || self.control.goaway_received() {
    let error = @protocol.RequestErrorMessage::going_away()
    let bytes = match @protocol.encode_request_error(error) {
      Ok(value) => value
      Err(codec_error) => return Err(Encoding(codec_error))
    }
    self.emit_notice(Publish(PeerPublicationRejectedNotice(token, error)))
    return Ok([SendFin(stream, bytes)])
  }
  let track_alias = TrackAlias(message.track_alias)
  if self.requests.track_alias_request(track_alias) is Some(_) {
    return Err(AliasInUse)
  }
  let dynamic_groups = match track_supports_dynamic_groups(message.properties) {
    Some(value) => value
    None => return Err(UnexpectedPeerMessage)
  }
  self.requests.track_requests.aliases[track_alias] = request_id
  let forward = subscription_forward(parameters)
  self.requests.track_requests.requests[request_id] = {
    kind: Subscribing,
    properties: message.properties,
    track: message.track,
    locally_initiated: false,
    track_alias: Some(track_alias),
    core: RequestCore::new(self.buffer_counter, Some(stream)),
    dynamic_groups,
    object_drain: {
      observed_streams: 0UL,
      active_streams: 0UL,
      pending_done: None,
      pending_done_deadline: None,
      pending_done_expired: false,
      pending_done_timeout_ms: 0UL,
    },
    parameters,
    desired_parameters: [],
    forward,
    group_order: subscription_group_order(parameters, message.properties),
    object_timeout: resolve_delivery_timeout(
      message.properties,
      parameters,
      @protocol.track_property_object_delivery_timeout,
    ),
    subgroup_timeout: resolve_delivery_timeout(
      message.properties,
      parameters,
      @protocol.track_property_subgroup_delivery_timeout,
    ),
    joining_location: if forward {
      match subscription_largest_location(parameters) {
        Some((group_id, object_id)) =>
          Some({ group: group_id, object: object_id, })
        None => None
      }
    } else {
      None
    },
    pending_local_update: None,
    update_failed: false,
    fill_parameters: None,
    namespace_publisher: false,
  }
  self.set_request_stream_owner(stream, PublicationResponse(request_id))
  self.emit_notice(
    Publish(
      PeerPublicationRequestedNotice(
        token,
        message.track,
        parameters,
        message.properties,
      ),
    ),
  )
  Ok([])
}

///|
fn Session::receive_publication_message(
  self : Session,
  request_id : RequestId,
  stream : StreamId,
  bytes : Bytes,
) -> Result[Array[SessionAction], SessionError] {
  let request = match self.requests.track_request(request_id) {
    Some(value) => value
    None => return Ok([])
  }
  if request.core.lifetime.cancelled || request.core.lifetime.peer_send_closed {
    return Ok([])
  }
  if request.core.state.is_terminal() &&
    request.object_drain.pending_done is None {
    return Err(UnexpectedPeerMessage)
  }
  if buffer_limit_exceeded(
      request.core.response_buffer.length(),
      bytes.length(),
      self.config.request_stream_buffer_limit,
    ) {
    return Err(BufferLimitExceeded)
  }
  match self.ensure_session_buffer_budget(bytes.length()) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  request.core.response_buffer.append(bytes)
  match
    self.ensure_clock_for_buffered_frames(stream, request.core.response_buffer) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let actions : Array[SessionAction] = []
  while true {
    let context = if request.pending_local_update is Some(_) {
      @protocol.RequestStreamFor(RequestUpdate)
    } else {
      RequestStream
    }
    match
      self.decode_next_session_frame(request.core.response_buffer, context) {
      Err(error) => return Err(error)
      Ok(Incomplete(_)) => return Ok(actions)
      Ok(Invalid(error)) =>
        match
          self.track_properties_decode_malformed(
            request.track,
            error,
            Some(request_id),
            false,
          ) {
          Some(more) => {
            request.core.response_buffer.clear()
            actions.append(more)
            return Ok(actions)
          }
          None => return Err(Decode(error))
        }
      Ok(Complete(message, _)) => {
        if control_message_acknowledges_auth_tokens(message) {
          self.acknowledge_outbound_auth_tokens(stream)
        }
        let remainder = request.core.response_buffer.take_remainder()
        let frame_actions = match message {
          PublishStateNotify(notify) if request.is_accepted() => {
            request.parameters = merge_subscription_parameters(
              request.parameters,
              notify.parameters,
            )
            request.forward = subscription_forward(request.parameters)
            request.object_timeout = resolve_delivery_timeout(
              request.properties,
              request.parameters,
              @protocol.track_property_object_delivery_timeout,
            )
            request.subgroup_timeout = resolve_delivery_timeout(
              request.properties,
              request.parameters,
              @protocol.track_property_subgroup_delivery_timeout,
            )
            self.emit_notice(
              Publish(PublishStateNotifyReceivedNotice(request_id, notify)),
            )
            []
          }
          PublishDone(done) if request.is_accepted() =>
            match self.receive_publish_done(request_id, done) {
              Ok(values) => values
              Err(error) => return Err(error)
            }
          RequestOk(response) if request.pending_local_update is Some(pending) => {
            let was_forwarding = request.forward
            let forwarding = subscription_forward(pending.effective_parameters)
            request.parameters = pending.effective_parameters
            request.forward = forwarding
            request.object_timeout = resolve_delivery_timeout(
              request.properties,
              pending.effective_parameters,
              @protocol.track_property_object_delivery_timeout,
            )
            request.subgroup_timeout = resolve_delivery_timeout(
              request.properties,
              pending.effective_parameters,
              @protocol.track_property_subgroup_delivery_timeout,
            )
            if !was_forwarding && forwarding {
              request.joining_location = match
                subscription_largest_location(response.parameters) {
                Some((group_id, object_id)) =>
                  Some({ group: group_id, object: object_id, })
                None => request.joining_location
              }
            }
            let fill_actions = if pending.fill is Some(fill) {
              let largest = match
                subscription_largest_location(response.parameters) {
                Some(value) => Some(value)
                None =>
                  match request.joining_location {
                    Some(location) => Some((location.group, location.object))
                    None => None
                  }
              }
              self.apply_update_fill_range(
                request_id,
                pending.request_id,
                request.track,
                fill,
                request.parameters,
                largest,
              )
            } else {
              []
            }
            request.pending_local_update = None
            self.emit_notice(
              Subscribe(
                LocalSubscriptionUpdateAcceptedNotice(
                  request_id,
                  pending.request_id,
                  response,
                ),
              ),
            )
            fill_actions
          }
          RequestError(error) if request.pending_local_update is Some(pending) => {
            request.pending_local_update = None
            request.update_failed = true
            let fill_actions = if pending.fill is Some(_) {
              self.remove_update_fill_fetch(
                request_id,
                pending.request_id,
                error.code,
              )
            } else {
              []
            }
            self.emit_notice(
              Subscribe(
                LocalSubscriptionUpdateRejectedNotice(
                  request_id,
                  pending.request_id,
                  error,
                ),
              ),
            )
            fill_actions
          }
          GoAway(goaway) =>
            match self.receive_request_goaway(stream, goaway) {
              Ok(actions) => actions
              Err(error) => return Err(error)
            }
          _ => return Err(UnexpectedPeerMessage)
        }
        actions.append(frame_actions)
        if self.lifecycle.is_closed() {
          return Ok(actions)
        }
        if remainder.is_empty() {
          return Ok(actions)
        }
        if request.core.lifetime.cancelled ||
          request.core.lifetime.peer_send_closed {
          return Ok(actions)
        }
        if request.core.state.is_terminal() &&
          request.object_drain.pending_done is None {
          return Err(UnexpectedPeerMessage)
        }
        if buffer_limit_exceeded(
            0,
            remainder.length(),
            self.config.request_stream_buffer_limit,
          ) {
          return Err(BufferLimitExceeded)
        }
        request.core.response_buffer.replace_with(remainder)
      }
    }
  }
  return Ok(actions)
}
