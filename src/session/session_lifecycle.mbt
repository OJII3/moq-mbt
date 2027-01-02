///|
fn Session::ensure_open(self : Session) -> Result[Unit, SessionError] {
  if self.lifecycle.is_closed() {
    Err(SessionClosed)
  } else {
    Ok(())
  }
}

///|
fn Session::ensure_new_request_allowed(
  self : Session,
) -> Result[Unit, SessionError] {
  if self.lifecycle.is_closed() {
    Err(SessionClosed)
  } else if self.control.peer_goaway_received() {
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
      SendFin(stream, _) =>
        self.pending_sends[stream] = self.pending_sends
          .get(stream)
          .unwrap_or(0UL) +
          1UL
      SendDatagram(token, _) | SendObjectDatagram(token, _, _) =>
        self.pending_datagram_sends[token] = true
      AbortSend(stream, _) => self.pending_sends.remove(stream)
      _ => ()
    }
  }
  self.evict_completed_requests()
  if !self.lifecycle.is_draining() || self.has_drain_work() {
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
  self.streams.has_active_work() || self.objects.has_pending_work()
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
  if self.lifecycle.is_closed() {
    return []
  }
  self.lifecycle = ClosedPhase
  self.reset_connection_state()
  let actions : Array[SessionAction] = []
  if close_code is Some(code) {
    actions.push(CloseConnection(code, reason))
  }
  self.emit_notice(Lifecycle(SessionEndedNotice(end)))
  actions
}

///|
fn Session::reset_connection_state(self : Session) -> Unit {
  self.control.clear()
  self.deadlines.clear()
  self.handshake.clear_buffer()
  self.pending_sends.clear()
  self.pending_datagram_sends.clear()
  self.streams.clear()
  self.goaways.clear()
  self.release_all_request_response_buffers()
  self.requests.clear()
  self.objects.clear()
  self.completed_requests.clear()
  self.buffer_counter.reset()
  self.capabilities.reset()
  self.clock.reset()
  self.peer_max_filter_ranges = 0UL
  self.peer_max_request_updates = 0UL
  self.peer_max_auth_token_cache_size = 0UL
  self.auth_token_cache.clear()
  self.track_validations.clear()
  self.track_validation_next_seq = 0UL
}

///|
fn Session::update_time(self : Session, now_ms : UInt64) -> Unit {
  self.clock.now_ms = @primitives.monotonic_clock_next(
    self.clock.now_ms,
    now_ms,
  )
  self.clock.initialized = true
}

///|
fn Session::current_time(self : Session) -> UInt64 {
  self.clock.now_ms
}

///|
fn Session::clock(
  self : Session,
  now_ms : UInt64,
) -> Result[Array[SessionAction], SessionError] {
  let was_initialized = self.clock.initialized
  self.update_time(now_ms)
  let actions : Array[SessionAction] = match self.expire_object_streams() {
    Ok(actions) => actions
    Err(error) => return Err(error)
  }
  actions.append(self.expire_publish_done_drains(!was_initialized))
  if !was_initialized {
    self.arm_request_goaway_deadlines()
  }
  for key in self.deadlines.expired(self.clock.now_ms) {
    if !self.deadlines.has(key) {
      continue
    }
    match key {
      ReceivedRequestGoAway(stream) | SentRequestGoAway(stream) => {
        self.goaways.clear_request_goaway(stream)
        self.clear_request_goaway_deadlines(stream)
        let end_actions = match
          self.end_request_stream(
            stream,
            Cancel(@protocol.stream_reset_going_away),
          ) {
          Ok(actions) => actions
          Err(error) => return Err(error)
        }
        for action in end_actions {
          actions.push(action)
        }
      }
      // Draft 22 §9.2/§9.3: a control GOAWAY timeout closes the session with
      // GOAWAY_TIMEOUT only while open requests remain. Outstanding sends
      // alone drain to a normal NO_ERROR close via finish_actions.
      ControlGoAway =>
        if self.has_active_requests() {
          return Ok(
            actions +
            self.end_session(
              Local(@protocol.session_error_goaway_timeout, b""),
              Some(@protocol.session_error_goaway_timeout),
              b"",
            ),
          )
        } else {
          self.deadlines.clear_key(ControlGoAway)
        }
      _ => ()
    }
  }
  Ok(actions)
}

///|
fn Session::arm_request_goaway_deadlines(self : Session) -> Unit {
  let now_ms = self.clock.now_ms
  for (stream, message) in self.goaways.entries() {
    if message.timeout_ms > 0UL &&
      !self.deadlines.has(ReceivedRequestGoAway(stream)) {
      self.deadlines.set(
        ReceivedRequestGoAway(stream),
        Some(@primitives.deadline_after(now_ms, message.timeout_ms)),
      )
    }
  }
}

///|
fn Session::clear_request_goaway_deadlines(
  self : Session,
  stream : StreamId,
) -> Unit {
  self.deadlines.clear_key(ReceivedRequestGoAway(stream))
  self.deadlines.clear_key(SentRequestGoAway(stream))
}

///|
/// Return the earliest absolute deadline in the session clock domain, or None
/// when the session is closed or has no pending deadlines. Past deadlines are
/// returned unchanged so callers can process them immediately.
pub fn Session::next_deadline_ms(self : Session) -> UInt64? {
  if self.lifecycle.is_closed() {
    return None
  }
  self.deadlines.min_deadline()
}

///|
#warnings("-missing_doc")
pub fn Session::state(self : Session) -> SessionState {
  match self.lifecycle {
    DrainingPhase => Draining
    ClosedPhase => Closed
    Handshaking | Ready => Active
  }
}

///|
/// The transition to `Closed` emits exactly one `SessionEndedNotice`, returned
/// with the effects of the call that closed the session. Adapters and drivers
/// can poll `is_closed()` to observe termination without depending on notice
/// delivery.
/// Once closed, `receive` returns `Ok([])` without emitting actions or notices,
/// and `close` returns no actions.
pub fn Session::is_closed(self : Session) -> Bool {
  self.lifecycle.is_closed()
}

///|
/// While true, new requests are rejected with `SessionDraining` and
/// applications should stop issuing or retrying requests until they reconnect.
pub fn Session::goaway_received(self : Session) -> Bool {
  self.control.peer_goaway_received()
}

///|
/// The peer's advertised MAX_REQUEST_UPDATES limit from its SETUP (Draft 22
/// §9.1.7), or 0 when the option was absent, the peer's SETUP has not been
/// received, or the session has been reset. Zero means the peer does not
/// limit REQUEST_UPDATE concurrency.
pub fn Session::peer_max_request_updates(self : Session) -> UInt64 {
  self.peer_max_request_updates
}

///|
/// Effective local MAX_REQUEST_UPDATES value enforced on inbound
/// REQUEST_UPDATE messages: the explicit local SETUP option when present,
/// otherwise `SessionConfig::max_request_updates`. Zero means unlimited.
pub fn Session::local_max_request_updates(self : Session) -> UInt64 {
  self.local_max_request_updates
}

///|
/// Effective local maximum Range Filter range count advertised in SETUP and
/// enforced on outbound parameters. Zero means no filter ranges are accepted.
pub fn Session::local_max_filter_ranges(self : Session) -> UInt64 {
  self.local_max_filter_ranges
}

///|
/// Peer's advertised maximum Range Filter range count from its SETUP, or zero
/// before the peer SETUP is received or after the session resets.
pub fn Session::peer_max_filter_ranges(self : Session) -> UInt64 {
  self.peer_max_filter_ranges
}

///|
/// Absolute deadline in the session clock domain for a control GOAWAY sent by
/// this session, or `None` when no GOAWAY was sent, its timeout was zero, or
/// the session has since ended.
pub fn Session::goaway_deadline_ms(self : Session) -> UInt64? {
  self.deadlines.deadline(ControlGoAway)
}

///|
fn Session::validate_outbound_goaway(
  self : Session,
  message : @protocol.GoAwayMessage,
) -> Result[Unit, SessionError] {
  if !@protocol.goaway_uri_valid(message.uri) {
    return Err(InvalidGoAwayUri)
  }
  match self.handshake.role() {
    Client => if !message.uri.is_empty() { return Err(ClientGoAwayUriNonEmpty) }
    Server => ()
  }
  Ok(())
}

///|
/// @effects-api
fn Session::send_goaway(
  self : Session,
  message : @protocol.GoAwayMessage,
) -> Result[Array[SessionAction], SessionError] {
  if self.lifecycle.is_closed() {
    return Err(SessionClosed)
  }
  if !self.lifecycle.handshake_complete() {
    return Err(HandshakeNotComplete)
  }
  if self.control.goaway_sent() {
    return Err(UnexpectedMessage)
  }
  match self.validate_outbound_goaway(message) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  guard self.control.outbound_stream() is Some(stream) else {
    return Err(HandshakeNotComplete)
  }
  let bytes = match @protocol.encode_goaway(message) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  let deadline = match self.deadline_after_timeout(message.timeout_ms) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  self.lifecycle = DrainingPhase
  self.control.mark_goaway_sent()
  self.deadlines.set(ControlGoAway, deadline)
  Ok(self.finish_actions([SendChunk(stream, bytes)]))
}

///|
/// Send a GOAWAY on an active request stream to migrate that request (Draft 22
/// §9.2). The sender resets the stream with GOING_AWAY after `timeout_ms` if
/// the receiver has not closed it. Sending a second GOAWAY on the same stream
/// is rejected locally; receiving a second one is a PROTOCOL_VIOLATION.
/// @effects-api
fn Session::send_request_goaway(
  self : Session,
  stream : StreamId,
  message : @protocol.GoAwayMessage,
) -> Result[Array[SessionAction], SessionError] {
  if self.lifecycle.is_closed() {
    return Err(SessionClosed)
  }
  if !self.lifecycle.handshake_complete() {
    return Err(HandshakeNotComplete)
  }
  match self.validate_outbound_goaway(message) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  guard self.streams.owner(stream) is Some(owner) else {
    return Err(UnknownStream)
  }
  match self.request_stream_route_lifetime(stream, owner) {
    Some(lifetime) if lifetime.local_send_closed =>
      return Err(UnexpectedMessage)
    Some(_) => ()
    None => return Err(UnknownStream)
  }
  if self.goaways.has_sent_request_goaway(stream) {
    return Err(UnexpectedMessage)
  }
  let bytes = match @protocol.encode_goaway(message) {
    Ok(value) => value
    Err(error) => return Err(Encoding(error))
  }
  let deadline = match self.deadline_after_timeout(message.timeout_ms) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  self.goaways.mark_sent_request_goaway(stream)
  self.deadlines.set(SentRequestGoAway(stream), deadline)
  Ok(self.finish_actions([SendChunk(stream, bytes)]))
}

///|
fn Session::deadline_after_timeout(
  self : Session,
  timeout_ms : UInt64,
) -> Result[UInt64?, SessionError] {
  if timeout_ms == 0UL {
    Ok(None)
  } else if !self.clock.initialized {
    Err(ClockNotInitialized)
  } else {
    Ok(Some(@primitives.deadline_after(self.current_time(), timeout_ms)))
  }
}

///|
fn Session::receive_control_goaway(
  self : Session,
  message : @protocol.GoAwayMessage,
) -> Array[SessionAction] {
  if self.control.goaway_received() {
    return self.end_session(
      Local(@protocol.session_error_protocol_violation, b""),
      Some(@protocol.session_error_protocol_violation),
      b"",
    )
  }
  match self.handshake.role() {
    Server =>
      if !message.uri.is_empty() {
        return self.end_session(
          Local(@protocol.session_error_protocol_violation, b""),
          Some(@protocol.session_error_protocol_violation),
          b"",
        )
      }
    Client => ()
  }
  self.control.mark_goaway_received()
  self.lifecycle = DrainingPhase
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
  if self.goaways.has_request_goaway(stream) {
    return Ok(
      self.end_session(
        Local(@protocol.session_error_protocol_violation, b""),
        Some(@protocol.session_error_protocol_violation),
        b"",
      ),
    )
  }
  match self.handshake.role() {
    Server =>
      if !message.uri.is_empty() {
        return Ok(
          self.end_session(
            Local(@protocol.session_error_protocol_violation, b""),
            Some(@protocol.session_error_protocol_violation),
            b"",
          ),
        )
      }
    Client => ()
  }
  let deadline = if message.timeout_ms == 0UL || !self.clock.initialized {
    None
  } else {
    Some(@primitives.deadline_after(self.current_time(), message.timeout_ms))
  }
  self.goaways.mark_request_goaway(stream, message)
  self.deadlines.set(ReceivedRequestGoAway(stream), deadline)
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
