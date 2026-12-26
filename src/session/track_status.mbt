///|
priv struct TrackStatusRequest {
  track : @protocol.TrackName
  parameters : Array[@protocol.MessageParameter]
  mut stream : StreamId?
  response_buffer : ByteQueue
  mut state : RequestPhase
  mut lifetime : @lifecycle.RequestLifetime
  mut completed_queued : Bool
}

///|
priv struct InboundTrackStatus {
  request_id : RequestId
  track : @protocol.TrackName
  parameters : Array[@protocol.MessageParameter]
  mut state : RequestPhase
  mut lifetime : @lifecycle.RequestLifetime
  mut completed_queued : Bool
}

///|
/// Ask a publisher for the current status of a track. The response is delivered
/// as `LocalTrackStatusReceivedNotice` or `LocalTrackStatusRejectedNotice`.
pub fn Session::track_status(
  self : Session,
  track : @protocol.TrackName,
  parameters~ : Array[@protocol.MessageParameter] = [],
) -> Result[(RequestId, Array[SessionAction]), SessionError] {
  match self.ensure_new_request_allowed() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if !self.ready {
    return Err(HandshakeNotComplete)
  }
  let request_id = self.allocate_request_id()
  self.track_status.track_status_requests[request_id] = {
    track,
    parameters,
    stream: None,
    response_buffer: ByteQueue::new(),
    state: Pending,
    lifetime: @lifecycle.RequestLifetime::new(),
    completed_queued: false,
  }
  Ok(
    (
      request_id,
      self.finish_actions([OpenStream(Bidirectional, Request(request_id))]),
    ),
  )
}

///|
fn Session::open_track_status_stream(
  self : Session,
  request_id : RequestId,
  stream : StreamId,
) -> Result[Array[SessionAction], SessionError]? {
  guard self.track_status.track_status_requests.get(request_id) is Some(request) else {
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
      ignore(
        self
        .advance_request_stream_route_lifetime(stream, Cancel(code), true)
        .unwrap(),
      )
      self.refresh_request_stream_route(stream)
      return Some(Ok([AbortSend(stream, code), StopReceiving(stream, code)]))
    }
    return Some(Ok([]))
  }
  let bytes = match
    @protocol.encode_track_status({
      request_id: request_id.to_uint64(),
      track: request.track,
      parameters: request.parameters,
    }) {
    Ok(value) => value
    Err(error) => return Some(Err(Encoding(error)))
  }
  Some(Ok([SendChunk(stream, bytes)]))
}

///|
fn Session::receive_track_status_response(
  self : Session,
  request_id : RequestId,
  stream : StreamId,
  bytes : Bytes,
) -> Result[Array[SessionAction], SessionError] {
  let request = match self.track_status.track_status_requests.get(request_id) {
    Some(value) => value
    None => return Ok([])
  }
  if request.lifetime.cancelled || request.lifetime.peer_send_closed {
    return Ok([])
  }
  if request.state.is_terminal() {
    return Err(UnexpectedMessage)
  }
  if buffer_limit_exceeded(
      request.response_buffer.length(),
      bytes.length(),
      self.config.request_stream_buffer_limit,
    ) {
    return Err(BufferLimitExceeded)
  }
  match self.ensure_session_buffer_budget(bytes.length()) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  request.response_buffer.append(bytes)
  match self.ensure_clock_for_buffered_frames(stream, request.response_buffer) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let actions : Array[SessionAction] = []
  while true {
    match
      self.decode_next_session_frame(
        request.response_buffer,
        RequestStreamFor(TrackStatus),
      ) {
      Err(error) => return Err(error)
      Ok(Incomplete) => return Ok(actions)
      Ok(Invalid(error)) => return Err(Decode(error))
      Ok(Complete(message, _)) => {
        let remainder = request.response_buffer.take_remainder()
        let frame_actions = match message {
          RequestOk(response) => {
            request.state = Terminal
            let actions = self.request_local_fin_actions(stream)
            self.emit_notice(
              TrackStatus(LocalTrackStatusReceivedNotice(request_id, response)),
            )
            actions
          }
          RequestError(error) => {
            request.state = Terminal
            let actions = self.request_local_fin_actions(stream)
            self.emit_notice(
              TrackStatus(LocalTrackStatusRejectedNotice(request_id, error)),
            )
            actions
          }
          _ => return Err(UnexpectedMessage)
        }
        actions.append(frame_actions)
        if self.state == Closed {
          return Ok(actions)
        }
        if remainder.is_empty() {
          return Ok(actions)
        }
        if request.lifetime.cancelled || request.lifetime.peer_send_closed {
          return Ok(actions)
        }
        if request.state.is_terminal() {
          return Err(UnexpectedMessage)
        }
        if buffer_limit_exceeded(
            0,
            remainder.length(),
            self.config.request_stream_buffer_limit,
          ) {
          return Err(BufferLimitExceeded)
        }
        request.response_buffer.replace_with(remainder)
      }
    }
  }
  return Ok(actions)
}

///|
/// Sends TRACK_STATUS_OK and FINs the request stream.
pub fn Session::accept_track_status(
  self : Session,
  request : InboundRequest,
  response : @protocol.RequestOkMessage,
) -> Result[Array[SessionAction], SessionError] {
  let stream = request.stream
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match self.validate_inbound_request_route(request, InboundTrackStatusRoute) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let inbound = match self.track_status.inbound_track_status.get(stream) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  if !inbound.state.is_pending() {
    return Err(UnexpectedMessage)
  }
  let bytes = match @protocol.encode_request_ok_for(response, TrackStatus) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  inbound.state = Terminal
  self.note_request_local_fin(stream)
  self.emit_notice(TrackStatus(PeerTrackStatusAcceptedNotice(request)))
  Ok(self.finish_actions([SendFin(stream, bytes)]))
}

///|
/// Sends TRACK_STATUS_ERROR and FINs the request stream.
pub fn Session::reject_track_status(
  self : Session,
  request : InboundRequest,
  error : @protocol.RequestErrorMessage,
) -> Result[Array[SessionAction], SessionError] {
  let stream = request.stream
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match self.validate_inbound_request_route(request, InboundTrackStatusRoute) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let inbound = match self.track_status.inbound_track_status.get(stream) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  if !inbound.state.is_pending() {
    return Err(UnexpectedMessage)
  }
  let bytes = match @protocol.encode_request_error(error) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  inbound.state = Terminal
  self.note_request_local_fin(stream)
  self.emit_notice(TrackStatus(PeerTrackStatusRejectedNotice(request, error)))
  Ok(self.finish_actions([SendFin(stream, bytes)]))
}

///|
fn Session::receive_peer_track_status(
  self : Session,
  stream : StreamId,
  message : @protocol.SubscribeMessage,
) -> Result[Array[SessionAction], SessionError] {
  if !self.peer_request_id_valid(message.request_id) {
    return Err(InvalidRequestId)
  }
  let request_id = RequestId(message.request_id)
  if self.peer_request_id_seen(request_id) {
    return Err(DuplicateRequestId)
  }
  self.request_routing.peer_request_ids[request_id] = stream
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
    return Ok([SendFin(stream, error)])
  }
  let inbound = InboundTrackStatus::{
    request_id,
    track: message.track,
    parameters: message.parameters,
    state: Pending,
    lifetime: @lifecycle.RequestLifetime::new(),
    completed_queued: false,
  }
  self.track_status.inbound_track_status[stream] = inbound
  self.set_request_stream_owner(stream, InboundTrackStatus(inbound.request_id))
  self.emit_notice(
    TrackStatus(
      PeerTrackStatusRequestedNotice(
        InboundRequest::new(inbound.request_id, stream),
        inbound.track,
        inbound.parameters,
      ),
    ),
  )
  Ok([])
}

///|
fn Session::end_track_status_local_request(
  self : Session,
  stream : StreamId,
  request_id : RequestId,
  event : @lifecycle.RequestLifetimeEvent,
) -> Array[SessionAction] {
  self.request_routing.request_goaway_deadlines.remove(stream)
  let request = match self.track_status.track_status_requests.get(request_id) {
    Some(value) => value
    None => return []
  }
  let update = match
    self.transition_request_stream_route_lifetime(stream, event, true) {
    Some(value) => value
    None => return []
  }
  request.state = Terminal
  request.response_buffer.clear()
  self.request_routing.inbound_buffers.remove(stream)
  lifetime_transition_actions(stream, update)
}

///|
fn Session::end_inbound_track_status_request(
  self : Session,
  stream : StreamId,
  event : @lifecycle.RequestLifetimeEvent,
) -> Array[SessionAction] {
  self.request_routing.request_goaway_deadlines.remove(stream)
  let inbound = match self.track_status.inbound_track_status.get(stream) {
    Some(value) => value
    None => return []
  }
  let update = match
    self.transition_request_stream_route_lifetime(stream, event, true) {
    Some(value) => value
    None => return []
  }
  inbound.state = Terminal
  self.request_routing.inbound_buffers.remove(stream)
  lifetime_transition_actions(stream, update)
}

///|
fn Session::finish_track_status_local_stream(
  self : Session,
  stream : StreamId,
  request_id : RequestId,
) -> Result[Array[SessionAction], SessionError] {
  let request = match self.track_status.track_status_requests.get(request_id) {
    Some(value) => value
    None => return Ok([])
  }
  if request.state.is_pending() ||
    !request.response_buffer.is_empty() ||
    self.has_inbound_buffer(stream) {
    return Err(UnexpectedMessage)
  }
  guard self.advance_request_stream_route_lifetime(stream, PeerFin, true)
    is Some(_) else {
    return Ok([])
  }
  request.response_buffer.clear()
  self.request_routing.inbound_buffers.remove(stream)
  Ok([])
}

///|
fn Session::finish_inbound_track_status_stream(
  self : Session,
  stream : StreamId,
) -> Result[Array[SessionAction], SessionError] {
  guard self.track_status.inbound_track_status.get(stream) is Some(_) else {
    return Ok([])
  }
  guard self.advance_request_stream_route_lifetime(stream, PeerFin, true)
    is Some(_) else {
    return Ok([])
  }
  self.request_routing.inbound_buffers.remove(stream)
  Ok([])
}
