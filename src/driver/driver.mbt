///|
/// Result of handing one session action to a transport.
///
/// `Accepted` means the transport took ownership of the action and will report
/// its completion through the callback passed with the action. `Retry` means
/// the action was not taken and must be attempted again later, usually because
/// the transport queue is full. `Fatal` ends the session with `TransportFailed`.
#derive(Debug, Eq)
pub(all) enum TransportAcceptance {
  Accepted
  Retry
  Fatal(@session.TransportFailure)
}

///|
/// The result of an asynchronous stream open.
#derive(Debug, Eq)
pub(all) enum TransportOpenOutcome {
  Opened(@session.StreamId)
  OpenFailed(@session.TransportFailure)
}

///|
/// Local completion of a stream write or datagram send, not peer delivery.
///
/// `Abandoned` reports that the transport will never report this send again,
/// for example after a local abort. It only releases the driver's in-flight
/// slot and does not produce a session event.
#derive(Debug, Eq)
pub(all) enum TransportWriteOutcome {
  Written
  WriteCanceled
  WriteReset(UInt64)
  WriteFailed(@session.TransportFailure)
  Abandoned
}

///|
/// Reason a `SessionDriver` entered its terminal failure state.
#derive(Debug, Eq)
pub(all) enum SessionDriverFailureReason {
  SessionError(@session.SessionError)
  Transport(@session.TransportFailure)
  PendingOverflow
}

///|
/// Transport operations required by `SessionDriver`.
///
/// Implementations must invoke the completion callback exactly once for every
/// `Accepted` action, either before returning or later. They must not invoke it
/// for `Retry` or `Fatal`. `SessionDriver` is single-thread confined: its public
/// methods and completion callbacks must run serially on the same thread. A
/// transport that receives a completion on another thread must marshal the
/// callback invocation back to the driver's thread.
pub(open) trait SessionTransport {
  fn open_stream(
    Self,
    @session.StreamDirection,
    @session.StreamPurpose,
    (TransportOpenOutcome) -> Unit,
  ) -> TransportAcceptance
  fn send(Self, @session.StreamId, Bytes, Bool, (TransportWriteOutcome) -> Unit) -> TransportAcceptance
  fn send_datagram(Self, Bytes, (TransportWriteOutcome) -> Unit) -> TransportAcceptance
  fn abort_send(Self, @session.StreamId, UInt64) -> Unit
  fn stop_receiving(Self, @session.StreamId, UInt64) -> Unit
  fn close_connection(Self, UInt64, Bytes) -> Unit
}

///|
/// Maximum number of transport-accepted operations awaiting completion.
/// In-flight limits may be disabled with zero. Pending action and byte limits
/// must be positive; control actions are exempt so aborts remain available.
/// Stream writes are divided into chunks of at most max_send_chunk_bytes.
#derive(Debug, Eq)
pub(all) struct SessionDriverConfig {
  max_in_flight_opens : Int32
  max_in_flight_sends : Int32
  max_in_flight_datagrams : Int32
  max_pending_actions : Int32
  max_pending_bytes : Int64
  max_send_chunk_bytes : Int32
}

///|
/// The result of handing one action batch to the driver. `QueueFull` means
/// the same batch can be retried after progress. `TooLarge` means the batch
/// exceeds a configured per-dispatch limit: split a multi-action batch and
/// dispatch the smaller batches in order. Only a single action larger than the
/// byte limit is unrecoverable and must be aborted at the session level.
#derive(Debug, Eq)
pub(all) enum DriverDispatchResult {
  Accepted
  QueueFull
  TooLarge
  DriverFailed
}

///|
priv struct PendingAction {
  action : @session.SessionAction
  offset : Int32
  state : PendingState
}

///|
priv struct PendingState {
  mut failed : Bool
}

///|
/// Monotonic clock shared by a driver and its session. The session reads the
/// same boxed time source without capturing the driver itself.
priv struct DriverClock {
  mut now_ms : UInt64
  mut source : (() -> UInt64)?
  mut configured : Bool
}

///|
fn DriverClock::new() -> DriverClock {
  { now_ms: 0UL, source: None, configured: false, }
}

///|
fn DriverClock::current(self : DriverClock) -> UInt64 {
  match self.source {
    Some(source) => source()
    None => self.now_ms
  }
}

///|
/// Portable pump for `SessionAction` values.
///
/// The driver tracks transport-accepted operations in flight, retries
/// temporarily refused actions without blocking unrelated streams, and turns
/// transport completions back into session events. Pending data is bounded
/// by the configured action and byte limits. All calls,
/// including transport completion callbacks, must be serialized on one thread.
/// Adapters only implement `SessionTransport`; they do not match on
/// `SessionAction`.
struct SessionDriver[T] {
  transport : T
  session : @session.Session
  config : SessionDriverConfig
  mut pending : Array[PendingAction]
  clock : DriverClock
  mut last_clock_ms : UInt64?
  mut events : Array[@session.SessionEvent]
  mut notices : Array[@session.SessionNotice]
  mut opened_streams : Array[(@session.StreamPurpose, @session.StreamId)]
  mut in_flight_opens : Int32
  mut in_flight_sends : Int32
  send_streams : Map[@session.StreamId, Int32]
  mut in_flight_datagrams : Int32
  blocked_streams : Array[@session.StreamId]
  chunk_blocked_streams : Array[@session.StreamId]
  mut blocked_datagrams : Bool
  mut blocked_opens : Bool
  mut pumping : Bool
  mut repump : Bool
  mut failed : Bool
  mut failure_reason : SessionDriverFailureReason?
  mut update_handler : (() -> Unit)?
  mut observed_version : UInt64
  mut notified_version : UInt64
  mut notifying_update : Bool
}

///|
/// Create a driver that pumps `session` through `transport` under `config`.
pub fn[T] SessionDriver::new(
  transport : T,
  session : @session.Session,
  config : SessionDriverConfig,
) -> SessionDriver[T] {
  {
    transport,
    session,
    config,
    pending: [],
    clock: DriverClock::new(),
    last_clock_ms: None,
    events: [],
    notices: [],
    opened_streams: [],
    in_flight_opens: 0,
    in_flight_sends: 0,
    send_streams: Map([]),
    in_flight_datagrams: 0,
    blocked_streams: [],
    chunk_blocked_streams: [],
    blocked_datagrams: false,
    blocked_opens: false,
    pumping: false,
    repump: false,
    failed: false,
    failure_reason: None,
    update_handler: None,
    observed_version: 0UL,
    notified_version: 0UL,
    notifying_update: false,
  }
}

///|
/// Register a callback invoked after the driver changes its notices, opened
/// streams, or failure state. Adapters use it to wake pending waiters.
pub fn[T] SessionDriver::set_update_handler(
  self : SessionDriver[T],
  handler : () -> Unit,
) -> Unit {
  self.update_handler = Some(handler)
}

///|
/// Whether the driver has entered its terminal failure state.
pub fn[T] SessionDriver::failed(self : SessionDriver[T]) -> Bool {
  self.failed
}

///|
/// The reason the driver entered its terminal failure state, if any.
pub fn[T] SessionDriver::failure(
  self : SessionDriver[T],
) -> SessionDriverFailureReason? {
  self.failure_reason
}

///|
/// Atomically accept and enqueue a complete action batch, then pump it through
/// the transport. `Accepted` means the batch was admitted, not that any bytes
/// reached the peer. When a transport asks for `Retry`, retain the entire batch
/// and dispatch it again after progress; never repeat the session operation
/// that produced it. `TooLarge` means the batch exceeds a configured limit and
/// cannot be admitted as-is: split it and dispatch the smaller batches in
/// order. Only a single action larger than the byte limit is unrecoverable.
/// Control-only batches remain admissible when the data queue is full.
pub fn[T : SessionTransport] SessionDriver::dispatch(
  self : SessionDriver[T],
  actions : Array[@session.SessionAction],
) -> DriverDispatchResult {
  self.drain_session_notices()
  if self.failed {
    self.notify_update()
    return DriverFailed
  }
  let clock_actions = self.advance_session_clock()
  if self.failed {
    self.notify_update()
    return DriverFailed
  }
  let (count, bytes) = action_size(actions)
  let max_actions = self.config.max_pending_actions.to_int64()
  let max_bytes = self.config.max_pending_bytes
  let within_batch = if max_actions < 0L || max_bytes < 0L {
    false
  } else {
    @moq_core.pending_batch_fits_limits(count, bytes, max_actions, max_bytes)
  }
  if !within_batch {
    if clock_actions {
      self.pump()
    }
    self.notify_update()
    return TooLarge
  }
  let existing = self.pending.map(fn(item) { item.action })
  let (pending_count, pending_bytes) = action_size(existing)
  if !@moq_core.pending_totals_fit_limits(
      count, bytes, pending_count, pending_bytes, max_actions, max_bytes,
    ) {
    if clock_actions {
      self.pump()
    }
    self.notify_update()
    return QueueFull
  }
  self.append_actions(actions)
  self.pump()
  Accepted
}

///|
fn action_size(actions : Array[@session.SessionAction]) -> (Int64, Int64) {
  let mut count = 0L
  let mut bytes = 0L
  for action in actions {
    match action {
      SendChunk(_, data)
      | SendFin(_, data)
      | SendObjectChunk(_, data, _)
      | SendDatagram(_, data)
      | SendObjectDatagram(_, data, _) => {
        count = count + 1L
        bytes = bytes + data.length().to_int64()
      }
      OpenStream(_, _) => count = count + 1L
      _ => ()
    }
  }
  (count, bytes)
}

///|
fn[T] SessionDriver::append_actions(
  self : SessionDriver[T],
  actions : Array[@session.SessionAction],
) -> Unit {
  for action in actions {
    self.pending.push({ action, offset: 0, state: { failed: false, }, })
  }
}

///|
/// Update the monotonic time shared with the session and used to expire queued
/// object writes. Call `tick` or `pump` to apply it to session deadlines.
pub fn[T] SessionDriver::set_now_ms(
  self : SessionDriver[T],
  now_ms : UInt64,
) -> Unit {
  self.clock.now_ms = now_ms
  self.clock.configured = true
}

///|
/// Supply the monotonic clock shared by the driver and its session. Timed
/// session operations read it directly, and driver boundaries feed it as
/// `Clock` events before delivering events, dispatching actions, and pumping.
pub fn[T] SessionDriver::set_clock(
  self : SessionDriver[T],
  clock : () -> UInt64,
) -> Unit {
  self.clock.source = Some(clock)
  self.clock.configured = true
}

///|
fn[T] SessionDriver::current_time(self : SessionDriver[T]) -> UInt64 {
  self.clock.current()
}

///|
/// Advance the session to the shared clock time at a driver boundary. Returns
/// true when expiry produced actions.
fn[T : SessionTransport] SessionDriver::advance_session_clock(
  self : SessionDriver[T],
) -> Bool {
  if self.failed || !self.clock.configured {
    return false
  }
  let now_ms = self.clock.current()
  let monotonic_now = match self.last_clock_ms {
    Some(last) => @moq_core.monotonic_clock_next(last, now_ms)
    None => now_ms
  }
  match self.last_clock_ms {
    Some(last) if monotonic_now == last => return false
    _ => ()
  }
  self.last_clock_ms = Some(monotonic_now)
  match self.session.receive(Clock(monotonic_now)) {
    Ok(actions) => {
      self.drain_session_notices()
      let had_actions = !actions.is_empty()
      self.route_session_actions(actions)
      had_actions
    }
    Err(error) => {
      self.drain_session_notices()
      self.fail_session(error)
      true
    }
  }
}

///|
/// Advance the shared monotonic clock, expire timed session state, and pump
/// pending actions. Adapters use this for periodic deadline checks.
pub fn[T : SessionTransport] SessionDriver::tick(
  self : SessionDriver[T],
) -> Unit {
  self.drain_session_notices()
  if self.failed {
    self.notify_update()
    return
  }
  if self.pumping {
    self.repump = true
    self.notify_update()
    return
  }
  self.pump()
}

///|
/// Feed a transport event to the session and pump the resulting actions.
pub fn[T : SessionTransport] SessionDriver::receive(
  self : SessionDriver[T],
  event : @session.SessionEvent,
) -> Unit {
  self.enqueue_event(event)
}

///|
/// Drain session notices produced since the last call.
pub fn[T] SessionDriver::take_notices(
  self : SessionDriver[T],
) -> Array[@session.SessionNotice] {
  for notice in self.session.take_notices() {
    self.notices.push(notice)
  }
  let notices = self.notices
  self.notices = []
  notices
}

///|
/// Drain streams opened since the last call. The transport reference is
/// intentionally not exposed here; it stays opaque to the session.
pub fn[T] SessionDriver::take_opened_streams(
  self : SessionDriver[T],
) -> Array[(@session.StreamPurpose, @session.StreamId)] {
  let opened = self.opened_streams
  self.opened_streams = []
  opened
}

///|
/// Whether a send accepted for this stream has not completed yet.
pub fn[T] SessionDriver::has_pending_sends(
  self : SessionDriver[T],
  stream : @session.StreamId,
) -> Bool {
  match self.send_streams.get(stream) {
    Some(count) => count > 0
    None => false
  }
}

///|
/// Number of actions still waiting for transport acceptance. Exposed for
/// adapter diagnostics and tests.
pub fn[T] SessionDriver::pending_action_count(self : SessionDriver[T]) -> Int32 {
  self.pending.length()
}

///|
fn[T] SessionDriver::drain_session_notices(self : SessionDriver[T]) -> Unit {
  let drained = self.session.take_notices()
  if !drained.is_empty() {
    for notice in drained {
      self.notices.push(notice)
    }
    self.observed_version = self.observed_version + 1UL
  }
}

///|
fn[T] SessionDriver::mark_update(self : SessionDriver[T]) -> Unit {
  self.observed_version = self.observed_version + 1UL
}

///|
fn[T] SessionDriver::notify_update(self : SessionDriver[T]) -> Unit {
  while true {
    match self.update_handler {
      None => {
        self.notified_version = self.observed_version
        return
      }
      Some(_) => ()
    }
    if self.notifying_update || self.notified_version == self.observed_version {
      return
    }
    self.notified_version = self.observed_version
    self.notifying_update = true
    match self.update_handler {
      Some(handler) => handler()
      None => ()
    }
    self.notifying_update = false
  }
}

///|
fn[T : SessionTransport] SessionDriver::enqueue_event(
  self : SessionDriver[T],
  event : @session.SessionEvent,
) -> Unit {
  self.drain_session_notices()
  if self.failed {
    self.notify_update()
    return
  }
  self.events.push(event)
  self.pump()
}

///|

///|
/// Retry actions that were temporarily refused by the transport. Adapters
/// call this after transport progress that did not arrive as a session event.
pub fn[T : SessionTransport] SessionDriver::pump(
  self : SessionDriver[T],
) -> Unit {
  self.drain_session_notices()
  if self.failed || self.pumping {
    self.notify_update()
    return
  }
  self.pumping = true
  self.blocked_streams.clear()
  self.blocked_datagrams = false
  self.blocked_opens = false
  while true {
    self.repump = false
    self.chunk_blocked_streams.clear()
    ignore(self.advance_session_clock())
    self.deliver_events()
    if !self.failed {
      self.attempt_pending()
    }
    if self.failed || !self.repump {
      break
    }
  }
  self.pumping = false
  self.drain_session_notices()
  self.notify_update()
}

///|
fn[T : SessionTransport] SessionDriver::attempt_pending(
  self : SessionDriver[T],
) -> Unit {
  let remaining : Array[PendingAction] = []
  let aborted_streams : Array[@session.StreamId] = []
  // Cancellation takes precedence over data already waiting in the queue.
  for item in self.pending {
    if item.action is AbortSend(stream, _) {
      aborted_streams.push(stream)
    }
  }
  let mut index = 0
  while index < self.pending.length() && !self.failed {
    // Process synchronous completions before attempting another action. They
    // can terminate the session or cancel a stream.
    if !self.events.is_empty() {
      self.repump = true
      break
    }
    let item = self.pending[index]
    let action = item.action
    index = index + 1
    if item.state.failed {
      continue
    }
    match action {
      OpenStream(direction, purpose) =>
        if self.blocked_opens || self.at_open_limit() {
          remaining.push(item)
        } else {
          self.in_flight_opens = self.in_flight_opens + 1
          let accepted = self.transport.open_stream(direction, purpose, fn(
            outcome,
          ) {
            self.note_open(purpose, outcome)
          })
          match accepted {
            Accepted => self.repump = true
            Retry => {
              self.in_flight_opens = self.in_flight_opens - 1
              self.blocked_opens = true
              remaining.push(item)
            }
            Fatal(status) => {
              self.in_flight_opens = self.in_flight_opens - 1
              self.fail(status)
            }
          }
        }
      SendChunk(stream, bytes)
      | SendFin(stream, bytes)
      | SendObjectChunk(stream, bytes, _) =>
        if aborted_streams.contains(stream) {
          self.repump = true
        } else if action is SendObjectChunk(_, _, deadline) &&
          @moq_core.deadline_reached(self.current_time(), deadline) {
          aborted_streams.push(stream)
          self.events.push(ActionDeadlineExpired(StreamSend(stream)))
          self.repump = true
        } else if self.blocked_streams.contains(stream) ||
          self.chunk_blocked_streams.contains(stream) ||
          self.at_send_limit() ||
          (
            bytes.length() > self.config.max_send_chunk_bytes &&
            self.has_pending_sends(stream)
          ) {
          remaining.push(item)
          self.chunk_blocked_streams.push(stream)
        } else {
          let fin = match action {
            SendFin(_, _) => true
            _ => false
          }
          let end = @moq_core.next_chunk_end(
            item.offset,
            bytes.length(),
            self.config.max_send_chunk_bytes,
          )
          let last = end == bytes.length()
          let chunk = bytes[item.offset:end].to_owned()
          self.in_flight_sends = self.in_flight_sends + 1
          self.note_send_started(stream)
          let accepted = self.transport.send(stream, chunk, fin && last, fn(
            outcome,
          ) {
            if outcome != Written {
              item.state.failed = true
            }
            self.note_send(
              stream,
              if outcome == Written && !last {
                Abandoned
              } else {
                outcome
              },
            )
          })
          match accepted {
            Accepted => {
              if !last {
                remaining.push({ action, offset: end, state: item.state, })
                self.chunk_blocked_streams.push(stream)
              }
              self.repump = true
            }
            Retry => {
              self.in_flight_sends = self.in_flight_sends - 1
              self.note_send_settled(stream)
              self.blocked_streams.push(stream)
              remaining.push(item)
            }
            Fatal(status) => {
              self.in_flight_sends = self.in_flight_sends - 1
              self.note_send_settled(stream)
              self.fail(status)
            }
          }
        }
      SendDatagram(token, bytes) | SendObjectDatagram(token, bytes, _) =>
        if action is SendObjectDatagram(_, _, deadline) &&
          @moq_core.deadline_reached(self.current_time(), deadline) {
          self.events.push(ActionDeadlineExpired(DatagramSend(token)))
          self.repump = true
        } else if self.blocked_datagrams || self.at_datagram_limit() {
          remaining.push(item)
        } else {
          self.in_flight_datagrams = self.in_flight_datagrams + 1
          let accepted = self.transport.send_datagram(bytes, fn(outcome) {
            self.note_datagram(token, outcome)
          })
          match accepted {
            Accepted => self.repump = true
            Retry => {
              self.in_flight_datagrams = self.in_flight_datagrams - 1
              self.blocked_datagrams = true
              remaining.push(item)
            }
            Fatal(status) => {
              self.in_flight_datagrams = self.in_flight_datagrams - 1
              self.fail(status)
            }
          }
        }
      AbortSend(stream, code) => {
        aborted_streams.push(stream)
        self.transport.abort_send(stream, code)
        self.repump = true
      }
      StopReceiving(stream, code) => {
        self.transport.stop_receiving(stream, code)
        self.repump = true
      }
      CloseConnection(code, reason) => {
        self.transport.close_connection(code, reason)
        self.repump = true
      }
    }
  }
  if self.failed {
    self.pending = []
    return
  }
  while index < self.pending.length() {
    remaining.push(self.pending[index])
    index = index + 1
  }
  let filtered : Array[PendingAction] = []
  for item in remaining {
    match item.action {
      SendChunk(stream, _)
      | SendFin(stream, _)
      | SendObjectChunk(stream, _, _) if aborted_streams.contains(stream) =>
        self.repump = true
      _ => filtered.push(item)
    }
  }
  self.pending = filtered
}

///|
/// Route session actions through the normal pending limits and keep pumping.
fn[T : SessionTransport] SessionDriver::route_session_actions(
  self : SessionDriver[T],
  actions : Array[@session.SessionAction],
) -> Unit {
  if actions.is_empty() {
    return
  }
  let existing = self.pending.map(fn(item) { item.action })
  let (pending_count, pending_bytes) = action_size(existing)
  let (count, bytes) = action_size(actions)
  let max_actions = self.config.max_pending_actions.to_int64()
  let max_bytes = self.config.max_pending_bytes
  let fits = if max_actions < 0L || max_bytes < 0L {
    false
  } else {
    @moq_core.pending_totals_fit_limits(
      count, bytes, pending_count, pending_bytes, max_actions, max_bytes,
    )
  }
  if !fits {
    self.failure_reason = Some(PendingOverflow)
    self.transport.close_connection(1UL, b"driver pending queue overflow")
    self.abort()
  } else {
    self.append_actions(actions)
  }
  self.repump = true
}

///|
fn[T : SessionTransport] SessionDriver::fail_session(
  self : SessionDriver[T],
  error : @session.SessionError,
) -> Unit {
  let code = match error.close_code() {
    Some(code) => code
    None => close_driver_session_error
  }
  self.failure_reason = Some(SessionError(error))
  self.transport.close_connection(code, b"session error")
  self.abort()
}

///|
fn[T : SessionTransport] SessionDriver::deliver_events(
  self : SessionDriver[T],
) -> Unit {
  let mut index = 0
  while index < self.events.length() && !self.failed {
    let event = self.events[index]
    index += 1
    match event {
      TransportFailed(status) => self.fail(status)
      _ =>
        match self.session.receive(event) {
          Ok(actions) => {
            self.drain_session_notices()
            self.route_session_actions(actions)
          }
          Err(error) => {
            self.drain_session_notices()
            self.fail_session(error)
          }
        }
    }
  }
  if index > 0 {
    let delivered = if index < self.events.length() {
      index
    } else {
      self.events.length()
    }
    if delivered > 0 {
      ignore(self.events.drain(0, delivered))
    }
  }
}

///|
fn[T : SessionTransport] SessionDriver::note_open(
  self : SessionDriver[T],
  purpose : @session.StreamPurpose,
  outcome : TransportOpenOutcome,
) -> Unit {
  if self.in_flight_opens > 0 {
    self.in_flight_opens = self.in_flight_opens - 1
  }
  if self.failed {
    return
  }
  match outcome {
    Opened(stream) => {
      self.opened_streams.push((purpose, stream))
      self.events.push(StreamOpened(purpose, stream))
      self.mark_update()
    }
    OpenFailed(status) => self.events.push(TransportFailed(status))
  }
  if !self.pumping {
    self.pump()
  }
}

///|
fn[T : SessionTransport] SessionDriver::note_send(
  self : SessionDriver[T],
  stream : @session.StreamId,
  outcome : TransportWriteOutcome,
) -> Unit {
  if self.in_flight_sends > 0 {
    self.in_flight_sends = self.in_flight_sends - 1
  }
  self.note_send_settled(stream)
  if self.failed {
    return
  }
  match outcome {
    Written => self.events.push(SendCompleted(stream, Sent))
    WriteCanceled => self.events.push(SendCompleted(stream, Reset))
    WriteReset(code) => self.events.push(StreamReset(stream, code))
    WriteFailed(status) => self.events.push(TransportFailed(status))
    Abandoned => ()
  }
  if !self.pumping {
    self.pump()
  }
}

///|
fn[T] SessionDriver::note_send_started(
  self : SessionDriver[T],
  stream : @session.StreamId,
) -> Unit {
  self.send_streams[stream] = self.send_streams.get(stream).unwrap_or(0) + 1
}

///|
fn[T] SessionDriver::note_send_settled(
  self : SessionDriver[T],
  stream : @session.StreamId,
) -> Unit {
  match self.send_streams.get(stream) {
    Some(count) if count > 1 => self.send_streams[stream] = count - 1
    Some(_) => self.send_streams.remove(stream)
    None => ()
  }
}

///|
fn[T : SessionTransport] SessionDriver::note_datagram(
  self : SessionDriver[T],
  token : @session.DatagramToken,
  outcome : TransportWriteOutcome,
) -> Unit {
  if self.in_flight_datagrams > 0 {
    self.in_flight_datagrams = self.in_flight_datagrams - 1
  }
  if self.failed {
    return
  }
  match outcome {
    Written => self.events.push(DatagramSendComplete(token))
    WriteCanceled => self.events.push(DatagramSendFailed(token, Closed))
    WriteReset(code) =>
      self.events.push(
        DatagramSendFailed(token, Backend(code.reinterpret_as_int64())),
      )
    WriteFailed(status) => self.events.push(DatagramSendFailed(token, status))
    Abandoned => self.events.push(DatagramSendComplete(token))
  }
  if !self.pumping {
    self.pump()
  }
}

///|
fn[T] SessionDriver::at_open_limit(self : SessionDriver[T]) -> Bool {
  self.config.max_in_flight_opens > 0 &&
  self.in_flight_opens >= self.config.max_in_flight_opens
}

///|
fn[T] SessionDriver::at_send_limit(self : SessionDriver[T]) -> Bool {
  self.config.max_in_flight_sends > 0 &&
  self.in_flight_sends >= self.config.max_in_flight_sends
}

///|
fn[T] SessionDriver::at_datagram_limit(self : SessionDriver[T]) -> Bool {
  self.config.max_in_flight_datagrams > 0 &&
  self.in_flight_datagrams >= self.config.max_in_flight_datagrams
}

///|
/// Stop without a transport event. Used when the session rejects an event.
fn[T] SessionDriver::abort(self : SessionDriver[T]) -> Unit {
  self.drain_session_notices()
  self.failed = true
  self.pending = []
  self.events = []
  self.mark_update()
}

///|
/// MoQT Internal Error close code used when a session rejects an event with
/// an error that carries no more specific close code.
let close_driver_session_error : UInt64 = 1UL

///|
/// Report an unrecoverable transport failure to the session and execute only
/// the terminal actions, since no further I/O can be accepted.
fn[T : SessionTransport] SessionDriver::fail(
  self : SessionDriver[T],
  status : @session.TransportFailure,
) -> Unit {
  if self.failed {
    return
  }
  self.failure_reason = Some(Transport(status))
  self.failed = true
  self.pending = []
  self.events = []
  self.mark_update()
  match self.session.receive(TransportFailed(status)) {
    Ok(actions) => {
      self.drain_session_notices()
      for action in actions {
        match action {
          CloseConnection(code, reason) =>
            self.transport.close_connection(code, reason)
          _ => ()
        }
      }
    }
    Err(_) => self.drain_session_notices()
  }
}

///|
pub extend TransportAcceptance with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend TransportAcceptance with Eq::{equal, not_equal}

///|
pub extend TransportOpenOutcome with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend TransportOpenOutcome with Eq::{equal, not_equal}

///|
pub extend TransportWriteOutcome with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend TransportWriteOutcome with Eq::{equal, not_equal}

///|
pub extend SessionDriverFailureReason with @moonbitlang/core/debug.Debug::{
  to_repr,
}

///|
pub extend SessionDriverFailureReason with Eq::{equal, not_equal}

///|
pub extend SessionDriverConfig with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend SessionDriverConfig with Eq::{equal, not_equal}

///|
pub extend DriverDispatchResult with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend DriverDispatchResult with Eq::{equal, not_equal}
