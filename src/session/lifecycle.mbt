///|
let request_error_going_away : UInt64 = 6UL

///|
let request_reset_going_away : UInt64 = 4UL

///|
/// Draft 22 request error code EXCESSIVE_LOAD (0x9), used when a peer exceeds
/// a configured session resource bound.
let request_error_excessive_load : UInt64 = 0x9UL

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
  // Draft 22 §9.2 only forbids initiating new requests after receiving a
  // GOAWAY. Sending a GOAWAY does not prevent the sender from initiating new
  // requests, though the sender SHOULD avoid doing so unless required by
  // migration.
  if self.state == Closed {
    Err(SessionClosed)
  } else if self.control.peer_goaway_boundary is Some(_) {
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
      SendChunk(stream, _) | SendObjectChunk(stream, _, _) =>
        self.pending_sends[stream] = self.pending_sends
          .get(stream)
          .unwrap_or(0UL) +
          1UL
      SendFin(stream, _) => {
        self.pending_sends[stream] = self.pending_sends
          .get(stream)
          .unwrap_or(0UL) +
          1UL
        self.retention_dirty = true
      }
      SendDatagram(token, _) | SendObjectDatagram(token, _, _) =>
        self.pending_datagram_sends[token] = true
      // An aborted stream will never accept another send. Late SendCompleted
      // events are ignored by note_send_complete, so release the slot now to
      // let GOAWAY drain finish.
      AbortSend(stream, _) => {
        self.pending_sends.remove(stream)
        self.retention_dirty = true
      }
      StopReceiving(_, _) => self.retention_dirty = true
      _ => ()
    }
  }
  self.evict_completed_requests()
  if self.state != Draining || self.has_drain_work() {
    return actions
  }
  let extra = self.end_session(Local(0UL, b""), Some(0UL), b"")
  if actions.is_empty() {
    return extra
  }
  if extra.is_empty() {
    return actions
  }
  actions + extra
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
  !self.object_streams.incoming_object_streams.is_empty() ||
  !self.fetch.outgoing_fetch_streams.is_empty() ||
  !self.object_streams.ignored_object_streams.is_empty() ||
  !self.object_streams.pending_object_streams.is_empty() ||
  !self.object_streams.outgoing_object_streams.is_empty()
}

///|
fn Session::has_drain_work(self : Session) -> Bool {
  self.has_active_requests() ||
  !self.pending_sends.is_empty() ||
  !self.pending_datagram_sends.is_empty()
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
  self.control.clear()
  self.handshake.clear_buffer()
  self.pending_sends.clear()
  self.pending_datagram_sends.clear()
  self.request_routing.clear()
  self.inbound_stream_kinds.clear()
  self.inbound_unclassified_buffers.clear()
  self.clock_blocked_streams.clear()
  self.track_requests.clear()
  self.fetch.clear()
  self.namespaces.clear()
  self.track_status.clear()
  self.subscription_tracks.clear()
  self.object_streams.clear()
  self.completed_requests.clear()
  self.retention_dirty = false
  // Retain desired_subscriptions so reconnect snapshots remain available after
  // the session closes.
  let actions : Array[SessionAction] = []
  if close_code is Some(code) {
    actions.push(CloseConnection(code, reason))
  }
  self.emit_notice(Lifecycle(SessionEndedNotice(end)))
  actions
}

///|
fn Session::update_time(self : Session, now_ms : UInt64) -> Unit {
  self.now_ms = @moq_core.monotonic_clock_next(self.now_ms, now_ms)
  self.clock_initialized = true
}

///|
/// Read the monotonic time from the latest explicit Clock event. The session
/// clock never rewinds.
fn Session::current_time(self : Session) -> UInt64 {
  self.now_ms
}

///|
fn Session::clock(self : Session, now_ms : UInt64) -> Array[SessionAction] {
  self.update_time(now_ms)
  let actions : Array[SessionAction] = self.expire_object_streams()
  if !self.request_routing.request_goaway_deadlines.is_empty() {
    let expired_requests : Array[StreamId] = []
    for (stream, deadline) in self.request_routing.request_goaway_deadlines {
      if self.now_ms >= deadline {
        expired_requests.push(stream)
      }
    }
    for stream in expired_requests {
      self.request_routing.request_goaway_deadlines.remove(stream)
      for
        action in self.end_request_stream(
          stream,
          Cancel(request_reset_going_away),
        ) {
        actions.push(action)
      }
    }
  }
  // Draft 22 §9.2/§9.3: a control GOAWAY timeout closes the session with
  // GOAWAY_TIMEOUT only while open requests remain. Outstanding sends alone
  // are allowed to drain to a normal NO_ERROR close via finish_actions.
  match self.control.control_goaway_deadline {
    Some(deadline) if self.now_ms >= deadline =>
      if self.has_active_requests() {
        return actions +
          self.end_session(
            Local(close_goaway_timeout, b""),
            Some(close_goaway_timeout),
            b"",
          )
      } else {
        self.control.control_goaway_deadline = None
      }
    _ => ()
  }
  actions
}

///|
/// Return the earliest absolute deadline in the session clock domain, or None
/// when the session is closed or has no pending deadlines. Past deadlines are
/// returned unchanged so callers can process them immediately.
pub fn Session::next_deadline_ms(self : Session) -> UInt64? {
  if self.state == Closed {
    return None
  }
  let mut earliest = self.control.control_goaway_deadline
  if !self.request_routing.request_goaway_deadlines.is_empty() {
    for (_, deadline) in self.request_routing.request_goaway_deadlines {
      earliest = @moq_core.min_deadline(earliest, Some(deadline))
    }
  }
  if self.object_streams.timed_outgoing_streams > 0 {
    for (_, outgoing) in self.object_streams.outgoing_object_streams {
      match outgoing.delivery_deadline_ms {
        Some(deadline) =>
          earliest = @moq_core.min_deadline(earliest, Some(deadline))
        None => ()
      }
    }
  }
  if !self.object_streams.pending_object_streams.is_empty() {
    for (_, pending) in self.object_streams.pending_object_streams {
      if pending.cancelled_error_code is None {
        match pending.finish_time_ms {
          Some(time) =>
            match self.subgroup_deadline(pending.subscription_stream, time) {
              Some(deadline) =>
                earliest = @moq_core.min_deadline(earliest, Some(deadline))
              None => ()
            }
          None => ()
        }
      }
    }
  }
  earliest
}

///|
/// Return the current session lifecycle state.
pub fn Session::state(self : Session) -> SessionState {
  self.state
}

///|
/// Whether the session reached its terminal `Closed` state.
///
/// The transition to `Closed` emits exactly one `SessionEndedNotice`, queued
/// for `take_notices`. Adapters and drivers can poll `is_closed()` to observe
/// termination without depending on notice draining. Once closed, `receive`
/// returns `Ok([])` without emitting actions or notices, and `close` returns
/// no actions.
pub fn Session::is_closed(self : Session) -> Bool {
  self.state == Closed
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
  if self.control.control_goaway_sent {
    return Err(UnexpectedMessage)
  }
  guard self.control.outbound_control_stream is Some(stream) else {
    return Err(HandshakeNotComplete)
  }
  let bytes = match @protocol.encode_goaway({ uri: b"", timeout_ms, }) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  let deadline = match self.deadline_after_timeout(timeout_ms) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  self.control.control_goaway_sent = true
  self.state = Draining
  self.control.control_goaway_deadline = deadline
  Ok(self.finish_actions([SendChunk(stream, bytes)]))
}

///|
/// Resolve an optional timeout into an absolute deadline in the session clock
/// domain. A nonzero timeout requires an initialized clock, matching the
/// Object Delivery Timeout contract; zero means no deadline and needs no clock.
fn Session::deadline_after_timeout(
  self : Session,
  timeout_ms : UInt64,
) -> Result[UInt64?, SessionError] {
  if timeout_ms == 0UL {
    Ok(None)
  } else if !self.clock_initialized {
    Err(ClockNotInitialized)
  } else {
    Ok(Some(@moq_core.deadline_after(self.current_time(), timeout_ms)))
  }
}

///|
fn Session::receive_control_goaway(
  self : Session,
  message : @protocol.GoAwayMessage,
) -> Array[SessionAction] {
  if self.control.control_goaway_received {
    return self.end_session(
      Local(close_protocol_violation, b""),
      Some(close_protocol_violation),
      b"",
    )
  }
  self.control.control_goaway_received = true
  // Draft 22 removes the Request ID boundary. Stop initiating new requests,
  // but leave in-flight requests to their normal responses.
  self.control.peer_goaway_boundary = Some(0UL)
  self.state = Draining
  self.emit_notice(
    Control(ControlGoAwayReceivedNotice(message.uri, message.timeout_ms)),
  )
  []
}

///|
fn Session::receive_request_goaway(
  self : Session,
  stream : StreamId,
  message : @protocol.GoAwayMessage,
) -> Result[Array[SessionAction], SessionError] {
  if self.request_routing.request_goaway_streams.get(stream) is Some(_) {
    return Ok(
      self.end_session(
        Local(close_protocol_violation, b""),
        Some(close_protocol_violation),
        b"",
      ),
    )
  }
  let deadline = match self.deadline_after_timeout(message.timeout_ms) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  self.request_routing.request_goaway_streams[stream] = true
  match deadline {
    Some(value) => self.request_routing.request_goaway_deadlines[stream] = value
    None => ()
  }
  let request_id = self.request_stream_id(stream)
  self.emit_notice(
    Lifecycle(
      RequestGoAwayReceivedNotice(
        request_id,
        stream,
        message.uri,
        message.timeout_ms,
      ),
    ),
  )
  Ok([])
}

///|
pub extend SessionState with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend SessionState with Eq::{equal, not_equal}

///|
pub extend SessionEnd with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend SessionEnd with Eq::{equal, not_equal}
