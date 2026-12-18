///|
/// Sends REQUEST_OK for a peer-initiated PUBLISH and starts delivering the
/// subscription's Objects.
pub fn ClientSession::accept_publication(
  self : ClientSession,
  request : InboundRequest,
  response~ : @protocol.RequestOkMessage = { parameters: [], properties: b"", },
) -> Result[Array[SessionAction], ClientSessionError] {
  let stream = request.stream.to_int64()
  let request_id = request.request_id.to_uint64()
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let route_id = match self.request_stream_routes.get(stream) {
    Some(PublicationResponse(request_id)) => request_id
    _ => return Err(UnknownStream)
  }
  if route_id != request_id {
    return Err(UnknownRequest)
  }
  guard self.requests.get(request_id) is Some(stored) else {
    return Err(UnknownStream)
  }
  if stored.locally_initiated || stored.kind != Subscribing {
    return Err(UnknownStream)
  }
  if !stored.state.is_pending() {
    return Err(UnexpectedMessage)
  }
  let bytes = match @protocol.encode_request_ok_for(response, Publish) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  stored.mark_accepted()
  self.emit_notice(PeerPublicationAccepted(request))
  Ok(self.finish_actions([SendChunk(stream, bytes)]))
}

///|
/// Sends REQUEST_ERROR with `error` and FINs the request stream.
pub fn ClientSession::reject_publication(
  self : ClientSession,
  request : InboundRequest,
  error : @protocol.RequestErrorMessage,
) -> Result[Array[SessionAction], ClientSessionError] {
  let stream = request.stream.to_int64()
  let request_id = request.request_id.to_uint64()
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let route_id = match self.request_stream_routes.get(stream) {
    Some(PublicationResponse(request_id)) => request_id
    _ => return Err(UnknownStream)
  }
  if route_id != request_id {
    return Err(UnknownRequest)
  }
  guard self.requests.get(request_id) is Some(stored) else {
    return Err(UnknownStream)
  }
  if stored.locally_initiated ||
    stored.kind != Subscribing ||
    !stored.state.is_pending() {
    return Err(UnexpectedMessage)
  }
  let bytes = match @protocol.encode_request_error(error) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  stored.mark_terminal()
  stored.lifetime = stored.lifetime.advance(Cancel(0x20UL), false)
  self.note_request_local_fin(stream)
  self.emit_notice(PeerPublicationRejected(request, error))
  Ok(self.finish_actions([SendFin(stream, bytes)]))
}

///|
fn ClientSession::receive_peer_publication(
  self : ClientSession,
  stream : Int64,
  message : @protocol.PublishMessage,
) -> Result[Array[SessionAction], ClientSessionError] {
  if (message.request_id & 1UL) != 1UL {
    return Err(InvalidRequestId)
  }
  if self.peer_request_ids.get(message.request_id) is Some(_) {
    return Err(DuplicateRequestId)
  }
  self.peer_request_ids[message.request_id] = stream
  if self.control_goaway_sent {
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
    return Ok([SendFin(stream, error)])
  }
  if self.aliases.get(message.track_alias) is Some(_) {
    return Err(AliasInUse)
  }
  let dynamic_groups = match track_supports_dynamic_groups(message.properties) {
    Some(value) => value
    None => return Err(UnexpectedMessage)
  }
  self.aliases[message.track_alias] = message.request_id
  self.requests[message.request_id] = {
    kind: Subscribing,
    properties: message.properties,
    track: message.track,
    locally_initiated: false,
    track_alias: Some(message.track_alias),
    stream: Some(stream),
    response_buffer: b"",
    state: Pending,
    dynamic_groups,
    lifetime: @lifecycle.RequestLifetime::new(),
    object_drain: {
      observed_streams: 0UL,
      active_streams: 0UL,
      pending_done: None,
    },
    parameters: message.parameters,
    joining_location: if subscription_forward(message.parameters) {
      match subscription_largest_location(message.parameters) {
        Some((group_id, object_id)) =>
          Some({ group: group_id, object: object_id, })
        None => None
      }
    } else {
      None
    },
    pending_local_update: None,
    update_failed: false,
    namespace_publisher: false,
  }
  self.set_request_stream_owner(stream, PublicationResponse(message.request_id))
  self.emit_notice(
    PeerPublicationRequested(
      InboundRequest::new(RequestId(message.request_id), StreamId(stream)),
      message.track,
      message.parameters,
      message.properties,
    ),
  )
  Ok([])
}

///|
fn ClientSession::receive_publication_message(
  self : ClientSession,
  request_id : UInt64,
  stream : Int64,
  bytes : Bytes,
) -> Result[Array[SessionAction], ClientSessionError] {
  let request = self.requests.get(request_id).unwrap()
  if request.lifetime.cancelled || request.lifetime.peer_send_closed {
    return Ok([])
  }
  if request.state.is_terminal() && request.object_drain.pending_done is None {
    return Err(UnexpectedMessage)
  }
  if bytes.length() > 65546 - request.response_buffer.length() {
    return Err(BufferLimitExceeded)
  }
  request.response_buffer = request.response_buffer + bytes
  let context = if request.pending_local_update is Some(_) {
    @protocol.RequestStreamFor(RequestUpdate)
  } else {
    RequestStream
  }
  match
    @protocol.decode_control_with_context(request.response_buffer, context) {
    Incomplete => Ok([])
    Invalid(_) => Err(UnexpectedMessage)
    Complete(message, consumed) => {
      let trailing = request.response_buffer[consumed:].to_owned()
      request.response_buffer = b""
      let actions = match message {
        PublishStateNotify(notify) if request.is_accepted() => {
          request.parameters = merge_subscription_parameters(
            request.parameters,
            notify.parameters,
          )
          self.emit_notice(
            PublishStateNotifyReceived(RequestId(request_id), notify),
          )
          []
        }
        PublishDone(done) if request.is_accepted() =>
          match self.receive_publish_done(request_id, done) {
            Ok(values) => values
            Err(error) => return Err(error)
          }
        RequestOk(response) if request.pending_local_update is Some(pending) => {
          let was_forwarding = subscription_forward(request.parameters)
          let forwarding = subscription_forward(pending.effective_parameters)
          request.parameters = pending.effective_parameters
          if !was_forwarding && forwarding {
            request.joining_location = match
              subscription_largest_location(response.parameters) {
              Some((group_id, object_id)) =>
                Some({ group: group_id, object: object_id, })
              None => request.joining_location
            }
          }
          if pending.fill is Some(fill) {
            let filter = fill_location_filter(fill, request.parameters)
            let largest = match
              subscription_largest_location(response.parameters) {
              Some(value) => Some(value)
              None =>
                match request.joining_location {
                  Some(location) => Some((location.group, location.object))
                  None => None
                }
            }
            match resolve_fill_range(filter, largest) {
              Some((start, end)) =>
                self.register_fill_fetch(
                  request_id,
                  pending.request_id,
                  request.track,
                  start,
                  end,
                  true,
                  fill,
                )
              None => ()
            }
          }
          request.pending_local_update = None
          self.emit_notice(
            LocalSubscriptionUpdateAccepted(
              RequestId(request_id),
              RequestId(pending.request_id),
              response,
            ),
          )
          []
        }
        RequestError(error) if request.pending_local_update is Some(pending) => {
          request.pending_local_update = None
          request.update_failed = true
          self.emit_notice(
            LocalSubscriptionUpdateRejected(
              RequestId(request_id),
              RequestId(pending.request_id),
              error,
            ),
          )
          []
        }
        GoAway(goaway) => self.receive_request_goaway(stream, goaway)
        _ => return Err(UnexpectedMessage)
      }
      if self.state == Closed {
        return Ok(actions)
      }
      if trailing.is_empty() {
        Ok(actions)
      } else {
        match self.receive_publication_message(request_id, stream, trailing) {
          Ok(more) => Ok(actions + more)
          Err(error) => Err(error)
        }
      }
    }
  }
}
