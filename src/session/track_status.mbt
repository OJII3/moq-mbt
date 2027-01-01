///|
priv struct TrackStatusRequest {
  track : @protocol.TrackName
  mut parameters : Array[@protocol.MessageParameter]
  core : RequestCore
}

///|
priv struct InboundTrackStatus {
  request_id : RequestId
  track : @protocol.TrackName
  parameters : Array[@protocol.MessageParameter]
  core : RequestCore
}

///|
/// The response is delivered as `LocalTrackStatusReceivedNotice` or
/// `LocalTrackStatusRejectedNotice`.
#warnings("-unused_default_value")
/// @effects-api
fn Session::track_status(
  self : Session,
  track : @protocol.TrackName,
  parameters~ : Array[@protocol.MessageParameter] = [],
) -> Result[(RequestId, Array[SessionAction]), SessionError] {
  match self.ensure_new_request_allowed() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if track.is_reserved_namespace() {
    return Err(ReservedNamespace)
  }
  if !self.lifecycle.handshake_complete() {
    return Err(HandshakeNotComplete)
  }
  match self.validate_outbound_parameters(parameters) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let request_id = self.allocate_request_id()
  self.requests.track_status.track_status_requests[request_id] = {
    track,
    parameters,
    core: RequestCore::new(self.buffer_counter, None),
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
  guard self.requests.track_status_request(request_id) is Some(request) else {
    return None
  }
  if request.core.stream is Some(_) {
    return Some(Err(DuplicateStream))
  }
  if request.core.state.is_terminal() {
    request.core.stream = Some(stream)
    self.set_request_stream_owner(stream, TrackStatusResponse(request_id))
    if request.core.lifetime.cancelled {
      let code = request.core.lifetime.cancel_error_code.unwrap_or(1UL)
      ignore(
        self.advance_request_stream_route_lifetime(stream, Cancel(code), true),
      )
      self.refresh_request_stream_route(stream)
      return Some(Ok([AbortSend(stream, code), StopReceiving(stream, code)]))
    }
    return Some(Ok([]))
  }
  let prepared = match
    self.prepare_outbound_parameters(stream, request.parameters) {
    Ok(value) => value
    Err(error) => return Some(Err(error))
  }
  let bytes = match
    @protocol.encode_track_status({
      request_id: request_id.to_uint64(),
      track: request.track,
      parameters: prepared.parameters,
    }) {
    Ok(value) => value
    Err(error) => return Some(Err(Encoding(error)))
  }
  self.commit_outbound_parameters(prepared)
  request.parameters = prepared.parameters
  request.core.stream = Some(stream)
  self.set_request_stream_owner(stream, TrackStatusResponse(request_id))
  Some(Ok([SendChunk(stream, bytes)]))
}

///|
fn Session::receive_track_status_response(
  self : Session,
  request_id : RequestId,
  stream : StreamId,
  bytes : Bytes,
) -> Result[Array[SessionAction], SessionError] {
  let request = match self.requests.track_status_request(request_id) {
    Some(value) => value
    None => return Ok([])
  }
  if request.core.lifetime.cancelled || request.core.lifetime.peer_send_closed {
    return Ok([])
  }
  if request.core.state.is_terminal() {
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
    match
      self.decode_next_session_frame(
        request.core.response_buffer,
        RequestStreamFor(TrackStatus),
      ) {
      Err(error) => return Err(error)
      Ok(Incomplete(_)) => return Ok(actions)
      Ok(Invalid(error)) => return Err(Decode(error))
      Ok(Complete(message, _)) => {
        if control_message_acknowledges_auth_tokens(message) {
          self.acknowledge_outbound_auth_tokens(stream)
        }
        let remainder = request.core.response_buffer.take_remainder()
        let frame_actions = match message {
          RequestOk(response) => {
            request.core.state = Terminal
            let actions = self.request_local_fin_actions(stream)
            self.emit_notice(
              TrackStatus(LocalTrackStatusReceivedNotice(request_id, response)),
            )
            actions
          }
          RequestError(error) => {
            request.core.state = Terminal
            let actions = self.request_local_fin_actions(stream)
            self.emit_notice(
              TrackStatus(LocalTrackStatusRejectedNotice(request_id, error)),
            )
            actions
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
        if request.core.state.is_terminal() {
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

///|
/// @effects-api
fn Session::accept_track_status(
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
  let inbound = match self.requests.inbound_track_status(stream) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  if !inbound.core.state.is_pending() {
    return Err(UnexpectedMessage)
  }
  let bytes = match @protocol.encode_request_ok(response, TrackStatus) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  inbound.core.state = Terminal
  self.note_request_local_fin(stream)
  self.emit_notice(TrackStatus(PeerTrackStatusAcceptedNotice(request)))
  Ok(self.finish_actions([SendFin(stream, bytes)]))
}

///|
/// @effects-api
fn Session::reject_track_status(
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
  let inbound = match self.requests.inbound_track_status(stream) {
    Some(value) => value
    None => return Err(UnknownRequest)
  }
  if !inbound.core.state.is_pending() {
    return Err(UnexpectedMessage)
  }
  let bytes = match @protocol.encode_request_error(error) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  inbound.core.state = Terminal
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
      self.emit_notice(TrackStatus(PeerTrackStatusRejectedNotice(token, error)))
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
    self.emit_notice(TrackStatus(PeerTrackStatusRejectedNotice(token, error)))
    return Ok([SendFin(stream, bytes)])
  }
  if self.control.goaway_sent() || self.control.goaway_received() {
    let error = @protocol.RequestErrorMessage::going_away()
    let bytes = match @protocol.encode_request_error(error) {
      Ok(value) => value
      Err(codec_error) => return Err(Encoding(codec_error))
    }
    self.emit_notice(TrackStatus(PeerTrackStatusRejectedNotice(token, error)))
    return Ok([SendFin(stream, bytes)])
  }
  let inbound = InboundTrackStatus::{
    request_id,
    track: message.track,
    parameters,
    core: RequestCore::new(self.buffer_counter, Some(stream)),
  }
  self.requests.track_status.inbound_track_status[stream] = inbound
  self.set_request_stream_owner(stream, InboundTrackStatus(inbound.request_id))
  self.emit_notice(
    TrackStatus(
      PeerTrackStatusRequestedNotice(token, inbound.track, inbound.parameters),
    ),
  )
  Ok([])
}

///|
fn Session::end_track_status_local_request(
  self : Session,
  stream : StreamId,
  request_id : RequestId,
  event : @moq_lifecycle.RequestLifetimeEvent,
) -> Array[SessionAction] {
  self.router.clear_request_goaway_deadline(stream)
  let request = match self.requests.track_status_request(request_id) {
    Some(value) => value
    None => return []
  }
  let update = match
    self.transition_request_stream_route_lifetime(stream, event, true) {
    Some(value) => value
    None => return []
  }
  request.core.state = Terminal
  request.core.response_buffer.clear()
  self.release_inbound_buffer(stream)
  lifetime_transition_actions(stream, update)
}

///|
fn Session::end_inbound_track_status_request(
  self : Session,
  stream : StreamId,
  event : @moq_lifecycle.RequestLifetimeEvent,
) -> Array[SessionAction] {
  self.router.clear_request_goaway_deadline(stream)
  let inbound = match self.requests.inbound_track_status(stream) {
    Some(value) => value
    None => return []
  }
  let update = match
    self.transition_request_stream_route_lifetime(stream, event, true) {
    Some(value) => value
    None => return []
  }
  inbound.core.state = Terminal
  self.release_inbound_buffer(stream)
  lifetime_transition_actions(stream, update)
}

///|
fn Session::finish_track_status_local_stream(
  self : Session,
  stream : StreamId,
  request_id : RequestId,
) -> Result[Array[SessionAction], SessionError] {
  let request = match self.requests.track_status_request(request_id) {
    Some(value) => value
    None => return Ok([])
  }
  if request.core.state.is_pending() ||
    !request.core.response_buffer.is_empty() ||
    self.has_inbound_buffer(stream) {
    return Err(UnexpectedPeerMessage)
  }
  guard self.advance_request_stream_route_lifetime(stream, PeerFin, true)
    is Some(_) else {
    return Ok([])
  }
  request.core.response_buffer.clear()
  self.release_inbound_buffer(stream)
  Ok([])
}

///|
fn Session::finish_inbound_track_status_stream(
  self : Session,
  stream : StreamId,
) -> Result[Array[SessionAction], SessionError] {
  guard self.requests.inbound_track_status(stream) is Some(_) else {
    return Ok([])
  }
  guard self.advance_request_stream_route_lifetime(stream, PeerFin, true)
    is Some(_) else {
    return Ok([])
  }
  self.release_inbound_buffer(stream)
  Ok([])
}
