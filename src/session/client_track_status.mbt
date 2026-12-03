///|
#derive(Eq)
priv enum TrackStatusRequestState {
  TrackStatusPending
  TrackStatusTerminal
}

///|
/// A local TRACK_STATUS request. It does not create subscription state.
priv struct TrackStatusRequest {
  track : @protocol.TrackName
  parameters : Array[@protocol.MessageParameter]
  mut stream : Int64?
  mut response_buffer : Bytes
  mut state : TrackStatusRequestState
  mut lifetime : @lifecycle.RequestLifetime
}

///|
/// A peer TRACK_STATUS request that the application must answer.
priv struct InboundTrackStatus {
  request_id : UInt64
  track : @protocol.TrackName
  parameters : Array[@protocol.MessageParameter]
  mut answered : Bool
  mut lifetime : @lifecycle.RequestLifetime
}

///|
/// Ask a publisher for the current status of a track. The response is delivered
/// as `TrackStatusReceived` or `TrackStatusRequestRejected`.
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
    state: TrackStatusPending,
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
  self.track_status_streams[stream] = request_id
  if request.state == TrackStatusTerminal {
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
  if request.state == TrackStatusTerminal {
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
          request.state = TrackStatusTerminal
          let actions = self.request_local_fin_actions(stream)
          actions +
          [EmitNotice(TrackStatusReceived(RequestId(request_id), response))]
        }
        RequestError(error) => {
          request.state = TrackStatusTerminal
          let actions = self.request_local_fin_actions(stream)
          actions +
          [EmitNotice(TrackStatusRequestRejected(RequestId(request_id), error))]
        }
        _ => return Err(UnexpectedMessage)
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
/// Answer an inbound TRACK_STATUS with REQUEST_OK and close the response
/// direction with FIN.
pub fn ClientSession::accept_track_status(
  self : ClientSession,
  stream : StreamId,
  response : @protocol.RequestOkMessage,
) -> Result[Array[SessionAction], ClientSessionError] {
  let stream = stream.to_int64()
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  guard self.inbound_track_status.get(stream) is Some(inbound) else {
    return Err(UnknownStream)
  }
  if inbound.answered {
    return Err(UnexpectedMessage)
  }
  let bytes = match @protocol.encode_request_ok_for(response, TrackStatus) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  inbound.answered = true
  self.note_request_local_fin(stream)
  Ok(
    self.finish_actions([
      SendFin(stream, bytes),
      EmitNotice(
        TrackStatusAccepted(RequestId(inbound.request_id), StreamId(stream)),
      ),
    ]),
  )
}

///|
/// Reject an inbound TRACK_STATUS with REQUEST_ERROR and FIN.
pub fn ClientSession::reject_track_status(
  self : ClientSession,
  stream : StreamId,
  error : @protocol.RequestErrorMessage,
) -> Result[Array[SessionAction], ClientSessionError] {
  let stream = stream.to_int64()
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  guard self.inbound_track_status.get(stream) is Some(inbound) else {
    return Err(UnknownStream)
  }
  if inbound.answered {
    return Err(UnexpectedMessage)
  }
  let bytes = match @protocol.encode_request_error(error) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  inbound.answered = true
  self.note_request_local_fin(stream)
  Ok(
    self.finish_actions([
      SendFin(stream, bytes),
      EmitNotice(
        TrackStatusRejected(
          RequestId(inbound.request_id),
          StreamId(stream),
          error,
        ),
      ),
    ]),
  )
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
    answered: false,
    lifetime: @lifecycle.RequestLifetime::new(),
  }
  self.inbound_track_status[stream] = inbound
  Ok([
    EmitNotice(
      TrackStatusRequested(
        RequestId(inbound.request_id),
        StreamId(stream),
        inbound.track,
        inbound.parameters,
      ),
    ),
  ])
}

///|
fn ClientSession::end_track_status_request(
  self : ClientSession,
  stream : Int64,
  event : @lifecycle.RequestLifetimeEvent,
) -> Array[SessionAction] {
  self.request_goaway_deadlines.remove(stream)
  if self.track_status_streams.get(stream) is Some(request_id) {
    let request = self.track_status_requests.get(request_id).unwrap()
    let update = request.lifetime.transition(event, true)
    request.lifetime = update.state
    request.state = TrackStatusTerminal
    request.response_buffer = b""
    self.inbound_buffers.remove(stream)
    let actions : Array[SessionAction] = []
    if update.actions.abort_send {
      actions.push(
        AbortSend(stream, request.lifetime.cancel_error_code.unwrap()),
      )
    }
    if update.actions.stop_receiving {
      actions.push(
        StopReceiving(stream, request.lifetime.cancel_error_code.unwrap()),
      )
    }
    return actions
  }
  if self.inbound_track_status.get(stream) is Some(inbound) {
    let update = inbound.lifetime.transition(event, true)
    inbound.lifetime = update.state
    self.inbound_buffers.remove(stream)
    let actions : Array[SessionAction] = []
    if update.actions.abort_send {
      actions.push(
        AbortSend(stream, inbound.lifetime.cancel_error_code.unwrap()),
      )
    }
    if update.actions.stop_receiving {
      actions.push(
        StopReceiving(stream, inbound.lifetime.cancel_error_code.unwrap()),
      )
    }
    return actions
  }
  []
}

///|
fn ClientSession::finish_track_status_stream(
  self : ClientSession,
  stream : Int64,
) -> Result[Array[SessionAction], ClientSessionError]? {
  if self.track_status_streams.get(stream) is Some(request_id) {
    let request = self.track_status_requests.get(request_id).unwrap()
    if request.state == TrackStatusPending ||
      !request.response_buffer.is_empty() ||
      !self.inbound_buffers.get(stream).unwrap_or(b"").is_empty() {
      return Some(Err(UnexpectedMessage))
    }
    request.lifetime = request.lifetime.advance(PeerFin, true)
    request.response_buffer = b""
    self.inbound_buffers.remove(stream)
    return Some(Ok([]))
  }
  if self.inbound_track_status.get(stream) is Some(inbound) {
    inbound.lifetime = inbound.lifetime.advance(PeerFin, true)
    self.inbound_buffers.remove(stream)
    return Some(Ok([]))
  }
  None
}

///|
fn ClientSession::has_active_track_status_work(self : ClientSession) -> Bool {
  for (_, request) in self.track_status_requests {
    if request.state != TrackStatusTerminal {
      return true
    }
  }
  for (_, inbound) in self.inbound_track_status {
    if !inbound.answered {
      return true
    }
  }
  false
}
