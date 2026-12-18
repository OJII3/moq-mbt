///|
priv struct TrackStatusRequest {
  track : @protocol.TrackName
  parameters : Array[@protocol.MessageParameter]
  mut stream : Int64?
  mut response_buffer : Bytes
  mut state : RequestPhase
  mut lifetime : @lifecycle.RequestLifetime
}

///|
priv struct InboundTrackStatus {
  request_id : UInt64
  track : @protocol.TrackName
  parameters : Array[@protocol.MessageParameter]
  mut state : RequestPhase
  mut lifetime : @lifecycle.RequestLifetime
}

///|
/// Ask a publisher for the current status of a track. The response is delivered
/// as `LocalTrackStatusReceived` or `LocalTrackStatusRejected`.
pub fn ClientSession::track_status(
  self : ClientSession,
  track : @protocol.TrackName,
  parameters~ : Array[@protocol.MessageParameter] = [],
) -> Result[(RequestId, Array[SessionAction]), ClientSessionError] {
  match self.ensure_new_request_allowed() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if !self.ready {
    return Err(HandshakeNotComplete)
  }
  let request_id = self.allocate_request_id()
  self.track_status_requests[request_id] = {
    track,
    parameters,
    stream: None,
    response_buffer: b"",
    state: Pending,
    lifetime: @lifecycle.RequestLifetime::new(),
  }
  Ok(
    (
      RequestId(request_id),
      self.finish_actions([
        OpenStream(Bidirectional, Request(RequestId(request_id))),
      ]),
    ),
  )
}

///|
fn ClientSession::open_track_status_stream(
  self : ClientSession,
  request_id : UInt64,
  stream : Int64,
) -> Result[Array[SessionAction], ClientSessionError]? {
  guard self.track_status_requests.get(request_id) is Some(request) else {
    return None
  }
  if request.stream is Some(_) {
    return Some(Err(DuplicateStream))
  }
  request.stream = Some(stream)
  self.set_request_stream_owner(stream, TrackStatusResponse(request_id))
  if request.state.is_terminal() {
    if request.lifetime.cancelled {
      let code = request.lifetime.cancel_error_code.unwrap_or(1UL)
      return Some(Ok([AbortSend(stream, code), StopReceiving(stream, code)]))
    }
    return Some(Ok([]))
  }
  let bytes = match
    @protocol.encode_track_status({
      request_id,
      track: request.track,
      parameters: request.parameters,
    }) {
    Ok(value) => value
    Err(error) => return Some(Err(Encoding(error)))
  }
  Some(Ok([SendChunk(stream, bytes)]))
}

///|
fn ClientSession::receive_track_status_response(
  self : ClientSession,
  request_id : UInt64,
  stream : Int64,
  bytes : Bytes,
) -> Result[Array[SessionAction], ClientSessionError] {
  let request = self.track_status_requests.get(request_id).unwrap()
  if request.lifetime.cancelled || request.lifetime.peer_send_closed {
    return Ok([])
  }
  if request.state.is_terminal() {
    return Err(UnexpectedMessage)
  }
  if bytes.length() > 65546 - request.response_buffer.length() {
    return Err(BufferLimitExceeded)
  }
  request.response_buffer = request.response_buffer + bytes
  match
    @protocol.decode_control_with_context(
      request.response_buffer,
      RequestStreamFor(TrackStatus),
    ) {
    Incomplete => Ok([])
    Invalid(_) => Err(UnexpectedMessage)
    Complete(message, consumed) => {
      let trailing = request.response_buffer[consumed:].to_owned()
      request.response_buffer = b""
      let actions = match message {
        RequestOk(response) => {
          request.state = Terminal
          let actions = self.request_local_fin_actions(stream)
          self.emit_notice(
            LocalTrackStatusReceived(RequestId(request_id), response),
          )
          actions
        }
        RequestError(error) => {
          request.state = Terminal
          let actions = self.request_local_fin_actions(stream)
          self.emit_notice(
            LocalTrackStatusRejected(RequestId(request_id), error),
          )
          actions
        }
        _ => return Err(UnexpectedMessage)
      }
      if self.state == Closed {
        return Ok(actions)
      }
      if trailing.is_empty() {
        Ok(actions)
      } else {
        match self.receive_track_status_response(request_id, stream, trailing) {
          Ok(more) => Ok(actions + more)
          Err(error) => Err(error)
        }
      }
    }
  }
}

///|
/// Sends TRACK_STATUS_OK and FINs the request stream.
pub fn ClientSession::accept_track_status(
  self : ClientSession,
  request : InboundRequest,
  response : @protocol.RequestOkMessage,
) -> Result[Array[SessionAction], ClientSessionError] {
  let stream = request.stream.to_int64()
  let request_id = request.request_id.to_uint64()
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let route_id = match self.request_stream_routes.get(stream) {
    Some(InboundTrackStatus(request_id)) => request_id
    _ => return Err(UnknownStream)
  }
  if route_id != request_id {
    return Err(UnknownRequest)
  }
  let inbound = self.inbound_track_status.get(stream).unwrap()
  if !inbound.state.is_pending() {
    return Err(UnexpectedMessage)
  }
  let bytes = match @protocol.encode_request_ok_for(response, TrackStatus) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  inbound.state = Terminal
  self.note_request_local_fin(stream)
  self.emit_notice(PeerTrackStatusAccepted(request))
  Ok(self.finish_actions([SendFin(stream, bytes)]))
}

///|
/// Sends TRACK_STATUS_ERROR and FINs the request stream.
pub fn ClientSession::reject_track_status(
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
    Some(InboundTrackStatus(request_id)) => request_id
    _ => return Err(UnknownStream)
  }
  if route_id != request_id {
    return Err(UnknownRequest)
  }
  let inbound = self.inbound_track_status.get(stream).unwrap()
  if !inbound.state.is_pending() {
    return Err(UnexpectedMessage)
  }
  let bytes = match @protocol.encode_request_error(error) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  inbound.state = Terminal
  self.note_request_local_fin(stream)
  self.emit_notice(PeerTrackStatusRejected(request, error))
  Ok(self.finish_actions([SendFin(stream, bytes)]))
}

///|
fn ClientSession::receive_peer_track_status(
  self : ClientSession,
  stream : Int64,
  message : @protocol.SubscribeMessage,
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
  let inbound = InboundTrackStatus::{
    request_id: message.request_id,
    track: message.track,
    parameters: message.parameters,
    state: Pending,
    lifetime: @lifecycle.RequestLifetime::new(),
  }
  self.inbound_track_status[stream] = inbound
  self.set_request_stream_owner(stream, InboundTrackStatus(inbound.request_id))
  self.emit_notice(
    PeerTrackStatusRequested(
      InboundRequest::new(RequestId(inbound.request_id), StreamId(stream)),
      inbound.track,
      inbound.parameters,
    ),
  )
  Ok([])
}

///|
fn ClientSession::end_track_status_request(
  self : ClientSession,
  stream : Int64,
  event : @lifecycle.RequestLifetimeEvent,
) -> Array[SessionAction] {
  self.request_goaway_deadlines.remove(stream)
  match self.request_stream_routes.get(stream) {
    Some(TrackStatusResponse(request_id)) => {
      let request = self.track_status_requests.get(request_id).unwrap()
      let update = request.lifetime.transition(event, true)
      request.lifetime = update.state
      request.state = Terminal
      request.response_buffer = b""
      self.inbound_buffers.remove(stream)
      lifetime_transition_actions(stream, update)
    }
    Some(InboundTrackStatus(_)) => {
      let inbound = self.inbound_track_status.get(stream).unwrap()
      let update = inbound.lifetime.transition(event, true)
      inbound.lifetime = update.state
      inbound.state = Terminal
      self.inbound_buffers.remove(stream)
      lifetime_transition_actions(stream, update)
    }
    _ => []
  }
}

///|
fn ClientSession::finish_track_status_local_stream(
  self : ClientSession,
  stream : Int64,
  request_id : UInt64,
) -> Result[Array[SessionAction], ClientSessionError] {
  let request = self.track_status_requests.get(request_id).unwrap()
  if request.state.is_pending() ||
    !request.response_buffer.is_empty() ||
    !self.inbound_buffers.get(stream).unwrap_or(b"").is_empty() {
    return Err(UnexpectedMessage)
  }
  request.lifetime = request.lifetime.advance(PeerFin, true)
  request.response_buffer = b""
  self.inbound_buffers.remove(stream)
  Ok([])
}

///|
fn ClientSession::finish_inbound_track_status_stream(
  self : ClientSession,
  stream : Int64,
) -> Result[Array[SessionAction], ClientSessionError] {
  let inbound = self.inbound_track_status.get(stream).unwrap()
  inbound.lifetime = inbound.lifetime.advance(PeerFin, true)
  self.inbound_buffers.remove(stream)
  Ok([])
}
