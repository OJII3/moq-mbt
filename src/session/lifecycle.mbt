///|
let request_error_going_away : UInt64 = 6UL

///|
let request_reset_going_away : UInt64 = 4UL

///|
let close_protocol_violation : UInt64 = 3UL

///|
let close_invalid_request_id : UInt64 = 4UL

///|
let close_goaway_timeout : UInt64 = 0x10UL

///|
fn Session::ensure_open(self : Session) -> Result[Unit, SessionError] {
  if self.state == Closed {
    Err(SessionClosed)
  } else {
    Ok(())
  }
}

///|
fn Session::ensure_new_request_allowed(
  self : Session,
) -> Result[Unit, SessionError] {
  if self.state == Closed {
    Err(SessionClosed)
  } else if self.peer_goaway_boundary is Some(_) {
    Err(SessionDraining)
  } else {
    Ok(())
  }
}

///|
fn Session::finish_actions(
  self : Session,
  actions : Array[SessionAction],
) -> Array[SessionAction] {
  for action in actions {
    match action {
      SendChunk(stream, _)
      | SendObjectChunk(stream, _, _)
      | SendFin(stream, _) =>
        self.pending_sends[stream] = self.pending_sends
          .get(stream)
          .unwrap_or(0UL) +
          1UL
      SendDatagram(token, _) | SendObjectDatagram(token, _, _) =>
        self.pending_datagram_sends[token] = true
      // An aborted stream will never accept another send. Late SendCompleted
      // events are ignored by note_send_complete, so release the slot now to
      // let GOAWAY drain finish.
      AbortSend(stream, _) => self.pending_sends.remove(stream)
      _ => ()
    }
  }
  actions + self.maybe_finish_drain()
}

///|
fn Session::note_send_complete(self : Session, stream : StreamId) -> Unit {
  match self.pending_sends.get(stream) {
    Some(count) if count > 1UL => self.pending_sends[stream] = count - 1UL
    Some(_) => self.pending_sends.remove(stream)
    None => ()
  }
}

///|
fn Session::has_active_requests(self : Session) -> Bool {
  if self.has_active_request_family_work() {
    return true
  }
  !self.incoming_object_streams.is_empty() ||
  !self.outgoing_fetch_streams.is_empty() ||
  !self.ignored_object_streams.is_empty() ||
  !self.pending_object_streams.is_empty() ||
  !self.outgoing_object_streams.is_empty()
}

///|
fn Session::has_drain_work(self : Session) -> Bool {
  self.has_active_requests() ||
  !self.pending_sends.is_empty() ||
  !self.pending_datagram_sends.is_empty()
}

///|
fn Session::maybe_finish_drain(self : Session) -> Array[SessionAction] {
  if self.state != Draining || self.has_drain_work() {
    return []
  }
  self.end_session(Local(0UL, b""), Some(0UL), b"")
}

///|
fn Session::end_session(
  self : Session,
  end : SessionEnd,
  close_code : UInt64?,
  reason : Bytes,
) -> Array[SessionAction] {
  if self.state == Closed {
    return []
  }
  self.state = Closed
  self.control_goaway_deadline = None
  self.control_buffer.clear()
  self.handshake.buffer.clear()
  self.pending_sends.clear()
  self.pending_datagram_sends.clear()
  self.request_goaway_streams.clear()
  self.request_goaway_deadlines.clear()
  self.inbound_stream_kinds.clear()
  self.inbound_unclassified_buffers.clear()
  self.requests.clear()
  self.fetches.clear()
  self.inbound_fetch_streams.clear()
  self.inbound_fetch_request_ids.clear()
  self.outgoing_fetch_streams.clear()
  self.request_stream_routes.clear()
  self.closed_request_stream_routes.clear()
  self.inbound_buffers.clear()
  self.inbound_subscriptions.clear()
  self.peer_request_ids.clear()
  self.namespace_requests.clear()
  self.namespace_subscriptions.clear()
  self.track_status_requests.clear()
  self.inbound_track_status.clear()
  self.subscribe_tracks_requests.clear()
  self.inbound_subscribe_tracks.clear()
  self.inbound_namespace_subscriptions.clear()
  self.application_namespaces.clear()
  self.largest_published_locations.clear()
  self.aliases.clear()
  self.incoming_object_streams.clear()
  self.published_subscriptions.clear()
  self.ignored_object_streams.clear()
  self.pending_object_streams.clear()
  self.outgoing_object_streams.clear()
  self.group_streams.clear()
  // Retain desired_subscriptions so reconnect snapshots remain available after
  // the session closes.
  let actions : Array[SessionAction] = []
  if close_code is Some(code) {
    actions.push(CloseConnection(code, reason))
  }
  self.emit_notice(SessionEnded(end))
  actions
}

///|
/// Install a monotonic millisecond time source for this session. Timed
/// operations read it directly; raw Sans-I/O callers without a source must
/// supply explicit `Clock` events before timed operations.
pub fn Session::set_clock_source(self : Session, source : () -> UInt64) -> Unit {
  self.clock_source = Some(source)
}

///|
fn Session::update_time(self : Session, now_ms : UInt64) -> Unit {
  if !self.clock_initialized || now_ms > self.now_ms {
    self.now_ms = now_ms
  }
  self.clock_initialized = true
}

///|
/// Read the current monotonic time from the installed source, or fall back to
/// the latest explicit Clock event. The session clock never rewinds.
fn Session::current_time(self : Session) -> UInt64 {
  match self.clock_source {
    Some(source) => {
      self.update_time(source())
      self.now_ms
    }
    None => self.now_ms
  }
}

///|
fn Session::clock(self : Session, now_ms : UInt64) -> Array[SessionAction] {
  self.update_time(now_ms)
  let actions : Array[SessionAction] = self.expire_object_streams()
  let expired_requests = self.request_goaway_deadlines
    .iter()
    .filter_map(fn(entry) {
      let (stream, deadline) = entry
      if self.now_ms >= deadline {
        Some(stream)
      } else {
        None
      }
    })
    .to_array()
  for stream in expired_requests {
    self.request_goaway_deadlines.remove(stream)
    for
      action in self.end_request_stream(
        stream,
        Cancel(request_reset_going_away),
      ) {
      actions.push(action)
    }
  }
  match self.control_goaway_deadline {
    Some(deadline) if self.now_ms >= deadline && self.has_active_requests() =>
      return actions +
        self.end_session(
          Local(close_goaway_timeout, b""),
          Some(close_goaway_timeout),
          b"",
        )
    _ => ()
  }
  actions
}

///|
/// Return the current session lifecycle state.
pub fn Session::state(self : Session) -> SessionState {
  self.state
}

///|
/// Send a control GOAWAY with an empty New Session URI.
pub fn Session::send_goaway(
  self : Session,
  timeout_ms : UInt64,
) -> Result[Array[SessionAction], SessionError] {
  if self.state == Closed {
    return Err(SessionClosed)
  }
  if !self.ready {
    return Err(HandshakeNotComplete)
  }
  if self.control_goaway_sent {
    return Err(UnexpectedMessage)
  }
  guard self.outbound_control_stream is Some(stream) else {
    return Err(HandshakeNotComplete)
  }
  let bytes = match @protocol.encode_goaway({ uri: b"", timeout_ms, }) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  self.control_goaway_sent = true
  self.state = Draining
  self.control_goaway_deadline = if timeout_ms == 0UL {
    None
  } else {
    Some(self.current_time() + timeout_ms)
  }
  Ok(self.finish_actions([SendChunk(stream, bytes)]))
}

///|
fn Session::receive_control_goaway(
  self : Session,
  message : @protocol.GoAwayMessage,
) -> Array[SessionAction] {
  if self.control_goaway_received {
    return self.end_session(
      Local(close_protocol_violation, b""),
      Some(close_protocol_violation),
      b"",
    )
  }
  self.control_goaway_received = true
  // Draft 22 removes the Request ID boundary. Stop initiating new requests,
  // but leave in-flight requests to their normal responses.
  self.peer_goaway_boundary = Some(0UL)
  self.state = Draining
  self.emit_notice(ControlGoAwayReceived(message.uri, message.timeout_ms))
  []
}

///|
fn Session::receive_request_goaway(
  self : Session,
  stream : StreamId,
  message : @protocol.GoAwayMessage,
) -> Array[SessionAction] {
  if self.request_goaway_streams.get(stream) is Some(_) {
    return self.end_session(
      Local(close_protocol_violation, b""),
      Some(close_protocol_violation),
      b"",
    )
  }
  self.request_goaway_streams[stream] = true
  if message.timeout_ms > 0UL {
    self.request_goaway_deadlines[stream] = self.current_time() +
      message.timeout_ms
  }
  let request_id = self.request_stream_id(stream)
  self.emit_notice(
    RequestGoAwayReceived(request_id, stream, message.uri, message.timeout_ms),
  )
  []
}

///|
pub extend SessionState with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend SessionState with Eq::{equal, not_equal}

///|
pub extend SessionEnd with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend SessionEnd with Eq::{equal, not_equal}
