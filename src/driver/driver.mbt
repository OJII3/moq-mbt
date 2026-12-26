///|
/// Result of handing one session action to a transport.
///
/// `Accepted` means the transport took ownership of the action and will report
/// its completion through the callback passed with the action. `Retry` means
/// the action was not taken and must be attempted again later, usually because
/// the transport queue is full. `Fatal` ends the session with `TransportFailed`.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum TransportAcceptance {
  Accepted
  Retry
  Fatal(@session.TransportFailure)
}

///|
/// The result of an asynchronous stream open.
#derive(Debug, Eq)
#non_exhaustive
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
#non_exhaustive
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
#non_exhaustive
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
/// How a driver handles session output that does not fit a configured pending
/// limit.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum SessionDriverOverflowPolicy {
  /// Retain the excess output and report backpressure to callers. Notices stay
  /// queued in the session and actions wait in driver order until the bounded
  /// queues drain. This is the default so a high-rate peer does not lose its
  /// connection when the application temporarily stops draining output.
  Backpressure
  /// Treat output that does not fit the configured limits as a terminal
  /// `PendingOverflow` failure and close the connection.
  FailSession
}

///|
/// Limits and overflow behavior for one `SessionDriver`.
///
/// In-flight limits may be disabled with zero. Pending action, notice, opened
/// stream, and byte limits must be positive; control actions are exempt so
/// aborts remain available. Stream writes are divided into chunks of at most
/// max_send_chunk_bytes. The pending limits bound driver-owned queues: the
/// defaults allow a burst of 1024 queued actions or notices and 16 MiB of
/// each while keeping memory bounded. A notice or action that does not fit is
/// retained by the session or by the driver's ordered action staging unless
/// `pending_overflow` selects `FailSession`. Opened-stream overflow and a
/// single action that exceeds the action-count limit remain terminal failures.
#derive(Debug, Eq)
pub(all) struct SessionDriverConfig {
  max_in_flight_opens : Int32
  max_in_flight_sends : Int32
  max_in_flight_datagrams : Int32
  max_pending_actions : Int32
  max_pending_bytes : Int64
  max_send_chunk_bytes : Int32
  max_pending_notices : Int32
  max_pending_notice_bytes : Int64
  max_pending_opened_streams : Int32
  /// Maximum number of session actions retained in the ordered backpressure
  /// staging queue before they are admitted to the bounded pending queue.
  /// Default 4096. Zero disables staging and a negative value is treated as
  /// zero: any positive cost action still waiting after the pending queue is
  /// filled makes the driver fail with `PendingOverflow`.
  max_deferred_actions : Int32
  /// Maximum payload bytes retained in the ordered backpressure staging
  /// queue. Default 64 MiB. Zero disables retaining staged payload bytes and
  /// a negative value is treated as zero.
  max_deferred_bytes : Int64
  pending_overflow : SessionDriverOverflowPolicy
}

///|
/// Shared default driver limits: 8 in-flight opens, 128 sends, 32 datagrams,
/// 1024 pending actions, 16 MiB pending bytes, 64 KiB send chunks, 1024
/// pending notices, 16 MiB pending notice payload bytes, 4096 staged actions,
/// 64 MiB staged bytes, 1024 pending opened streams, and `Backpressure` when
/// output exceeds a pending limit. Staging overflow is always terminal
/// (`PendingOverflow`) because ordered session output cannot be dropped. The
/// defaults are sized for ordinary control-response bursts and data queues;
/// a caller that expects larger bursts should pass its own limits through the
/// facade's driver configuration.
pub fn SessionDriverConfig::default() -> SessionDriverConfig {
  {
    max_in_flight_opens: 8,
    max_in_flight_sends: 128,
    max_in_flight_datagrams: 32,
    max_pending_actions: 1024,
    max_pending_bytes: 16777216L,
    max_send_chunk_bytes: 65536,
    max_pending_notices: 1024,
    max_pending_notice_bytes: 16777216L,
    max_pending_opened_streams: 1024,
    max_deferred_actions: 4096,
    max_deferred_bytes: 67108864L,
    pending_overflow: Backpressure,
  }
}

///|
/// The result of handing one action batch to the driver. `QueueFull` means
/// the same batch can be retried after progress. `TooLarge` means the batch
/// exceeds a configured per-dispatch limit: split a multi-action batch and
/// dispatch the smaller batches in order. Only a single action larger than the
/// byte limit is unrecoverable and must be aborted at the session level.
/// `Accepted` means the batch was admitted into the driver's ordered pending
/// queue; check `SessionDriver::backpressured` (the output-side condition) to
/// decide whether to stop producing more session operations until the driver
/// drains.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum DriverDispatchResult {
  Accepted
  QueueFull
  TooLarge
  DriverFailed
}

///|
/// The result of feeding one transport event to the driver.
///
/// `Accepted` means the event was consumed and the driver can accept more.
/// `Backpressure` means the event was consumed but session notices are waiting
/// for notice capacity (the input-side condition reported by
/// `SessionDriver::input_backpressured`); the caller should stop feeding
/// events, drain notices and opened streams, and pump until input
/// backpressure clears, then resume. Output-side backpressure (deferred
/// actions) alone does not stop event processing. The driver retains the
/// event and all output, so the caller must not resend it.
/// `Closed` means the session reached its terminal closed state (the event was
/// ignored). `DriverFailed` means the driver entered its terminal failure
/// state (the event was ignored).
/// A local `ClockNotInitialized` condition is not fatal: the session keeps
/// the event's frames buffered and reports `Accepted`; install a clock with
/// `set_clock` / `set_now_ms` and call `tick` or `pump` to resume them.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum DriverReceiveResult {
  Accepted
  Backpressure
  Closed
  DriverFailed
}

///|
priv struct QueuedNotice {
  notice : @session.SessionNotice
  bytes : Int64
}

///|
/// Portable pump for `SessionAction` values.
///
/// The driver tracks transport-accepted operations in flight, retries
/// temporarily refused actions without blocking unrelated streams, and turns
/// transport completions back into session events. Pending actions, notices,
/// opened streams, and payload bytes are bounded by the configured limits.
/// Output that does not fit those limits is retained in order and reported as
/// output backpressure through `backpressured` unless the configuration
/// selects `FailSession`. Input backpressure through `input_backpressured`
/// means session notices are waiting for notice capacity; only that condition
/// stops the driver from consuming transport events, so in-flight completion
/// events can still be processed while output is staged. The driver does not
/// require notice draining to observe that its session has closed.
/// All calls, including transport completion callbacks, must be serialized on
/// one thread. Adapters only implement `SessionTransport`; they do not match
/// on `SessionAction`.
struct SessionDriver[T] {
  transport : T
  session : @session.Session
  config : SessionDriverConfig
  mut pending : @deque.Deque[PendingAction]
  mut pending_scratch : @deque.Deque[PendingAction]
  mut deferred_actions : @deque.Deque[@session.SessionAction]
  mut deferred_scratch : @deque.Deque[@session.SessionAction]
  mut pending_accounted_count : Int64
  mut pending_accounted_bytes : Int64
  mut pending_timed_count : Int32
  mut pending_abort_count : Int32
  pending_deadline_counts : Map[UInt64, Int32]
  mut pending_min_deadline : UInt64?
  mut pending_min_deadline_count : Int32
  clock : DriverClock
  mut last_clock_ms : UInt64?
  events : @deque.Deque[@session.SessionEvent]
  notices : @deque.Deque[QueuedNotice]
  mut notice_bytes : Int64
  opened_streams : @deque.Deque[(@session.StreamPurpose, @session.StreamId)]
  mut in_flight_opens : Int32
  mut in_flight_sends : Int32
  send_streams : Map[@session.StreamId, Int32]
  mut in_flight_datagrams : Int32
  blocked_streams : Map[@session.StreamId, Bool]
  chunk_blocked_streams : Map[@session.StreamId, Bool]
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
///
/// The shared clock starts unconfigured, so the driver sends no `Clock` events
/// until `set_clock` or `set_now_ms` is called. A timed request-stream GOAWAY
/// received before then is retained by the session rather than failing the
/// driver; calling `tick` / `pump` after configuring the clock resumes it.
/// The transport facades (`QuicSessionDriver`, `QuicSessionPump`,
/// `NativeClient`, and the browser facades) install a clock by default.
pub fn[T] SessionDriver::new(
  transport : T,
  session : @session.Session,
  config : SessionDriverConfig,
) -> SessionDriver[T] {
  {
    transport,
    session,
    config,
    pending: @deque.from_array([]),
    pending_scratch: @deque.from_array([]),
    deferred_actions: @deque.from_array([]),
    deferred_scratch: @deque.from_array([]),
    pending_accounted_count: 0L,
    pending_accounted_bytes: 0L,
    pending_timed_count: 0,
    pending_abort_count: 0,
    pending_deadline_counts: Map([]),
    pending_min_deadline: None,
    pending_min_deadline_count: 0,
    clock: DriverClock::new(),
    last_clock_ms: None,
    events: @deque.from_array([]),
    notices: @deque.from_array([]),
    notice_bytes: 0L,
    opened_streams: @deque.from_array([]),
    in_flight_opens: 0,
    in_flight_sends: 0,
    send_streams: Map([]),
    in_flight_datagrams: 0,
    blocked_streams: Map([]),
    chunk_blocked_streams: Map([]),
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
/// streams, pending actions, or failure state. Adapters use it to wake
/// pending waiters and reschedule deadline timers.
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
/// Whether the driver or its session reached a terminal state: either the
/// session reached `Closed` or the driver entered its terminal failure state.
/// This does not depend on draining notices. Output already queued for the
/// application may still be drained after this returns true.
pub fn[T] SessionDriver::is_closed(self : SessionDriver[T]) -> Bool {
  self.failed || self.session.is_closed()
}

///|
/// Whether the driver is holding session output that does not fit its bounded
/// queues. While true, callers should stop producing new session operations
/// and drain notices and opened streams, then pump until this returns false.
/// The driver retains all such output in order. This is the output-side
/// condition; transport events are still accepted while only deferred actions
/// are staged (see `input_backpressured`).
pub fn[T] SessionDriver::backpressured(self : SessionDriver[T]) -> Bool {
  !self.is_closed() &&
  (!self.deferred_actions.is_empty() || self.session.pending_notice_count() > 0)
}

///|
/// Whether the driver needs the caller to drain session notices before it can
/// consume more transport events. This is true while the session still holds
/// notices that do not fit the driver's bounded notice queue. Output-side
/// backpressure from deferred actions does not set this condition, because
/// the driver can keep consuming events and stage the resulting actions in
/// order. Draining notices (and pumping) resumes event processing.
pub fn[T] SessionDriver::input_backpressured(self : SessionDriver[T]) -> Bool {
  !self.is_closed() && self.session.pending_notice_count() > 0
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
/// `QueueFull` also reports output-side staging: while older deferred actions
/// wait for admission, a data batch is refused so callers can retry it in
/// order after `backpressured` clears.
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
  ignore(self.flush_deferred_actions())
  if self.failed {
    self.notify_update()
    return DriverFailed
  }
  if !self.deferred_actions.is_empty() {
    // Older session actions are still waiting for admission. Keep ordering by
    // refusing a data batch the caller can retain and retry; zero-cost control
    // actions may still pass so aborts remain available.
    let (batch_count, batch_bytes) = batch_pending_metadata(actions)
    let max_actions = self.config.max_pending_actions.to_int64()
    let max_bytes = self.config.max_pending_bytes
    if max_actions < 0L ||
      max_bytes < 0L ||
      !@moq_core.pending_batch_fits_limits(
        batch_count, batch_bytes, max_actions, max_bytes,
      ) {
      if clock_actions {
        self.pump()
      }
      self.notify_update()
      return TooLarge
    }
    if batch_count > 0L || batch_bytes > 0L {
      if clock_actions {
        self.pump()
      }
      self.notify_update()
      return QueueFull
    }
  }
  match self.admit_and_append_actions(actions) {
    Accepted => {
      self.pump()
      Accepted
    }
    result => {
      if clock_actions {
        self.pump()
      }
      self.notify_update()
      result
    }
  }
}

///|
fn[T] SessionDriver::admit_and_append_actions(
  self : SessionDriver[T],
  actions : Array[@session.SessionAction],
) -> DriverDispatchResult {
  let max_actions = self.config.max_pending_actions.to_int64()
  let max_bytes = self.config.max_pending_bytes
  if max_actions < 0L || max_bytes < 0L {
    return TooLarge
  }
  let base_count = self.pending_accounted_count
  let base_bytes = self.pending_accounted_bytes
  let mut count = 0L
  let mut bytes = 0L
  let mut added_deadline = false
  let mut appended = 0
  for action in actions {
    let (item_count, item_bytes, deadline, abort) = action_pending_metadata(
      action,
    )
    count = count + item_count
    bytes = bytes + item_bytes
    self.pending.push_back({
      action,
      offset: 0,
      state: { failed: false, },
      accounted_count: item_count,
      accounted_bytes: item_bytes,
    })
    self.pending_accounted_count = self.pending_accounted_count + item_count
    self.pending_accounted_bytes = self.pending_accounted_bytes + item_bytes
    self.pending_note_add(deadline, abort)
    if deadline is Some(_) {
      added_deadline = true
    }
    appended += 1
  }
  let result = if !@moq_core.pending_batch_fits_limits(
      count, bytes, max_actions, max_bytes,
    ) {
    TooLarge
  } else if !@moq_core.pending_totals_fit_limits(
      count, bytes, base_count, base_bytes, max_actions, max_bytes,
    ) {
    QueueFull
  } else {
    Accepted
  }
  if result != Accepted {
    while appended > 0 {
      let item = self.pending.pop_back().unwrap()
      self.pending_forget(item)
      appended -= 1
    }
    return result
  }
  if added_deadline {
    self.mark_update()
  }
  Accepted
}

///|
fn aborted_stream_contains(
  aborted : Map[@session.StreamId, Bool]?,
  stream : @session.StreamId,
) -> Bool {
  match aborted {
    Some(streams) => streams.contains(stream)
    None => false
  }
}

///|
fn aborted_stream_mark(
  aborted : Map[@session.StreamId, Bool]?,
  stream : @session.StreamId,
) -> Map[@session.StreamId, Bool]? {
  match aborted {
    Some(streams) => {
      streams[stream] = true
      Some(streams)
    }
    None => {
      let streams : Map[@session.StreamId, Bool] = Map([])
      streams[stream] = true
      Some(streams)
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
///
/// The event is always consumed into the driver's ordered event queue before
/// it is delivered, so a `Backpressure` result never loses the event. When
/// `Backpressure` is reported, session notices need draining: the caller
/// should stop feeding events and drain notices, opened streams, and pending
/// work before resuming. Output-side backpressure alone does not make this
/// return `Backpressure`; the driver keeps consuming and staging output.
/// `Closed` and
/// `DriverFailed` mean the driver ignored the event because the session or
/// driver has already ended. A session `ClockNotInitialized` error is a local
/// contract condition, not a terminal failure: the event is consumed and its
/// frames stay buffered in the session until a clock is supplied and
/// `tick` / `pump` runs.
pub fn[T : SessionTransport] SessionDriver::receive(
  self : SessionDriver[T],
  event : @session.SessionEvent,
) -> DriverReceiveResult {
  self.drain_session_notices()
  if self.failed {
    self.notify_update()
    return DriverFailed
  }
  if self.session.is_closed() {
    self.notify_update()
    return Closed
  }
  self.events.push_back(event)
  self.pump()
  if self.failed {
    DriverFailed
  } else if self.session.is_closed() {
    Closed
  } else if self.input_backpressured() {
    Backpressure
  } else {
    Accepted
  }
}

///|
/// Drain queued notices in FIFO order. At most the configured pending notice
/// limits are returned per call; notices that do not fit stay queued in the
/// session and are returned by later calls without loss or duplication.
pub fn[T : SessionTransport] SessionDriver::take_notices(
  self : SessionDriver[T],
) -> Array[@session.SessionNotice] {
  self.drain_session_notices()
  if self.failed {
    self.notify_update()
  }
  let notices : Array[@session.SessionNotice] = []
  for item in self.notices {
    notices.push(item.notice)
  }
  self.notices.clear()
  self.notice_bytes = 0L
  self.drain_session_notices()
  if self.failed {
    self.notify_update()
  }
  self.resume_blocked_events()
  notices
}

///|
/// Remove and return the oldest queued notice, if any. Removing a notice
/// frees capacity, so notices still waiting in the session are pulled forward
/// without changing their order.
pub fn[T : SessionTransport] SessionDriver::pop_notice(
  self : SessionDriver[T],
) -> @session.SessionNotice? {
  self.drain_session_notices()
  if self.failed {
    self.notify_update()
  }
  let result = match self.notices.pop_front() {
    Some(item) => {
      self.notice_bytes = self.notice_bytes - item.bytes
      Some(item.notice)
    }
    None => None
  }
  self.drain_session_notices()
  if self.failed {
    self.notify_update()
  }
  self.resume_blocked_events()
  result
}

///|
/// Pump queued transport events after notice capacity was freed, unless the
/// driver still needs notices drained or is already pumping. Events can be
/// left queued when input backpressure stopped delivery; draining notices
/// from the driving adapter is what releases that condition.
fn[T : SessionTransport] SessionDriver::resume_blocked_events(
  self : SessionDriver[T],
) -> Unit {
  if !self.failed &&
    !self.pumping &&
    !self.events.is_empty() &&
    !self.input_backpressured() {
    self.pump()
  }
}

///|
/// Drain streams opened since the last call in FIFO order and clear the queue.
/// The transport reference is intentionally not exposed here; it stays opaque
/// to the session.
pub fn[T] SessionDriver::take_opened_streams(
  self : SessionDriver[T],
) -> Array[(@session.StreamPurpose, @session.StreamId)] {
  let opened = self.opened_streams.to_array()
  self.opened_streams.clear()
  opened
}

///|
/// Remove and return the oldest opened stream, if any.
pub fn[T] SessionDriver::pop_opened_stream(
  self : SessionDriver[T],
) -> (@session.StreamPurpose, @session.StreamId)? {
  self.opened_streams.pop_front()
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
/// Number of actions in the pending queue still waiting for transport
/// acceptance. Actions staged by backpressure are reported through
/// `backpressured`. Exposed for adapter diagnostics and tests.
pub fn[T] SessionDriver::pending_action_count(self : SessionDriver[T]) -> Int32 {
  self.pending.length()
}

///|
/// Earliest absolute deadline in the shared monotonic clock domain, or None
/// when the driver or session has ended or there are no pending deadlines.
/// Includes session deadlines and deadlines embedded in queued object send
/// actions; past deadlines are returned unchanged. A closed session has no
/// meaningful future deadlines, so termination is observable without draining
/// notices.
pub fn[T] SessionDriver::next_deadline_ms(self : SessionDriver[T]) -> UInt64? {
  if self.is_closed() {
    return None
  }
  let session_deadline = self.session.next_deadline_ms()
  let pending_deadline = match
    (self.pending_min_deadline, self.deferred_min_deadline()) {
    (None, deferred) => deferred
    (pending, None) => pending
    (Some(pending), Some(deferred)) =>
      Some(if deferred < pending { deferred } else { pending })
  }
  match (session_deadline, pending_deadline) {
    (None, pending) => pending
    (session, None) => session
    (Some(session), Some(pending)) =>
      Some(if pending < session { pending } else { session })
  }
}

///|
/// Whether one notice of `bytes` fits the bounded notice queue when `count`
/// notices and `total` bytes are already accounted. An empty queue always
/// accepts one notice when at least one notice is permitted, even if that
/// single notice exceeds the byte budget, so a large notice cannot stall
/// delivery forever or be lost.
fn[T] SessionDriver::notice_fits_limits(
  self : SessionDriver[T],
  bytes : Int64,
  count : Int64,
  total : Int64,
) -> Bool {
  let max_count = self.config.max_pending_notices.to_int64()
  let max_bytes = self.config.max_pending_notice_bytes
  if max_count < 0L || max_bytes < 0L {
    return false
  }
  if count == 0L && max_count >= 1L {
    return true
  }
  @moq_core.pending_totals_fit_limits(
    1L, bytes, count, total, max_count, max_bytes,
  )
}

///|
/// Move as many notices as fit from the session queue into the bounded driver
/// notice queue. Notices that do not fit stay queued in the session in order.
/// In `FailSession` mode a notice left behind by overflow is terminal.
fn[T : SessionTransport] SessionDriver::drain_session_notices(
  self : SessionDriver[T],
) -> Unit {
  if self.config.max_pending_notices <= 0 ||
    self.config.max_pending_notice_bytes < 0L {
    self.fail_pending_overflow()
    return
  }
  if self.session.pending_notice_count() == 0 {
    return
  }
  let count = Ref(self.notices.length().to_int64())
  let total = Ref(self.notice_bytes)
  let taken = self.session.take_notices_while(fn(notice) {
    let bytes = notice_size_bytes(notice)
    if self.notice_fits_limits(bytes, count.val, total.val) {
      count.val = count.val + 1L
      total.val = total.val + bytes
      true
    } else {
      false
    }
  })
  if !taken.is_empty() {
    for notice in taken {
      let bytes = notice_size_bytes(notice)
      self.notices.push_back({ notice, bytes, })
      self.notice_bytes = self.notice_bytes + bytes
    }
    self.mark_update()
  }
  if self.session.pending_notice_count() > 0 &&
    self.config.pending_overflow == FailSession {
    self.fail_pending_overflow()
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
fn[T : SessionTransport] SessionDriver::pump_inner(
  self : SessionDriver[T],
  skip_idle : Bool,
) -> Unit {
  if self.failed || self.pumping {
    return
  }
  self.pumping = true
  self.blocked_streams.clear()
  self.blocked_datagrams = false
  self.blocked_opens = false
  self.repump = false
  self.chunk_blocked_streams.clear()
  ignore(self.advance_session_clock())
  if skip_idle &&
    !self.failed &&
    !self.repump &&
    self.events.is_empty() &&
    self.pending.is_empty() &&
    self.deferred_actions.is_empty() {
    self.pumping = false
    return
  }
  self.deliver_events()
  if !self.failed {
    self.attempt_pending()
  }
  while !self.failed && self.repump {
    self.repump = false
    self.chunk_blocked_streams.clear()
    ignore(self.advance_session_clock())
    self.deliver_events()
    if !self.failed {
      self.attempt_pending()
    }
  }
  self.pumping = false
}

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
  self.pump_inner(false)
  self.drain_session_notices()
  self.notify_update()
}

///|
/// Admit staged session actions as pending capacity becomes available, then
/// attempt the pending queue. Loops while pending progress frees room for more
/// staged actions.
fn[T : SessionTransport] SessionDriver::attempt_pending(
  self : SessionDriver[T],
) -> Unit {
  while !self.failed {
    ignore(self.flush_deferred_actions())
    if self.failed || self.pending.is_empty() {
      return
    }
    let pending_before = self.pending.length()
    let accounted_before = self.pending_accounted_count
    self.attempt_pending_once()
    if self.failed || self.deferred_actions.is_empty() {
      return
    }
    let progressed = self.pending.length() < pending_before ||
      self.pending_accounted_count < accounted_before
    if !progressed {
      return
    }
  }
}

///|
fn[T : SessionTransport] SessionDriver::attempt_pending_once(
  self : SessionDriver[T],
) -> Unit {
  if self.pending.is_empty() {
    return
  }
  self.pending_scratch.clear()
  let timed_before = self.pending_timed_count
  let mut aborted_streams : Map[@session.StreamId, Bool]? = None
  // Cancellation takes precedence over data already waiting in the queue.
  if self.pending_abort_count > 0 {
    for item in self.pending {
      if item.action is AbortSend(stream, _) {
        aborted_streams = aborted_stream_mark(aborted_streams, stream)
      }
    }
  }
  match aborted_streams {
    Some(streams) => self.drop_deferred_sends_for_streams(streams)
    None => ()
  }
  while !self.pending.is_empty() && !self.failed {
    // Process synchronous completions before attempting another action. They
    // can terminate the session or cancel a stream.
    if !self.events.is_empty() && !self.input_backpressured() {
      // Events queued while input backpressured cannot be delivered until the
      // caller drains session notices. Re-arming `repump` here would spin
      // forever because `deliver_events` stops at the input backpressure
      // check; instead, keep processing pending actions so draining can make
      // progress.
      self.repump = true
      break
    }
    let item = self.pending.pop_front().unwrap()
    let action = item.action
    if item.state.failed {
      self.pending_forget(item)
      continue
    }
    match action {
      OpenStream(direction, purpose) =>
        if self.blocked_opens || self.at_open_limit() {
          self.pending_scratch.push_back(item)
        } else {
          self.in_flight_opens = self.in_flight_opens + 1
          let in_flight_before = self.in_flight_opens
          let accepted = self.transport.open_stream(direction, purpose, fn(
            outcome,
          ) {
            self.note_open(purpose, outcome)
          })
          match accepted {
            Accepted => {
              self.pending_forget(item)
              if !self.events.is_empty() ||
                self.in_flight_opens != in_flight_before {
                self.repump = true
              }
            }
            Retry => {
              self.in_flight_opens = self.in_flight_opens - 1
              self.blocked_opens = true
              self.pending_scratch.push_back(item)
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
        if aborted_stream_contains(aborted_streams, stream) {
          self.pending_forget(item)
          self.repump = true
        } else if action is SendObjectChunk(_, _, deadline) &&
          @moq_core.deadline_reached(self.current_time(), deadline) {
          self.pending_forget(item)
          aborted_streams = aborted_stream_mark(aborted_streams, stream)
          self.drop_deferred_sends_for_stream(stream)
          self.events.push_back(ActionDeadlineExpired(StreamSend(stream)))
          self.repump = true
        } else if self.blocked_streams.contains(stream) ||
          self.chunk_blocked_streams.contains(stream) ||
          self.at_send_limit() ||
          (
            bytes.length() > self.config.max_send_chunk_bytes &&
            self.has_pending_sends(stream)
          ) {
          self.pending_scratch.push_back(item)
          self.chunk_blocked_streams[stream] = true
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
          let chunk = if item.offset == 0 && last {
            bytes
          } else {
            bytes[item.offset:end].to_owned()
          }
          self.in_flight_sends = self.in_flight_sends + 1
          let in_flight_before = self.in_flight_sends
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
                self.pending_scratch.push_back({
                  action,
                  offset: end,
                  state: item.state,
                  accounted_count: item.accounted_count,
                  accounted_bytes: item.accounted_bytes,
                })
                self.chunk_blocked_streams[stream] = true
              } else {
                self.pending_forget(item)
              }
              if !last ||
                !self.events.is_empty() ||
                self.in_flight_sends != in_flight_before {
                self.repump = true
              }
            }
            Retry => {
              self.in_flight_sends = self.in_flight_sends - 1
              self.note_send_settled(stream)
              self.blocked_streams[stream] = true
              self.pending_scratch.push_back(item)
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
          self.pending_forget(item)
          self.events.push_back(ActionDeadlineExpired(DatagramSend(token)))
          self.repump = true
        } else if self.blocked_datagrams || self.at_datagram_limit() {
          self.pending_scratch.push_back(item)
        } else {
          self.in_flight_datagrams = self.in_flight_datagrams + 1
          let in_flight_before = self.in_flight_datagrams
          let accepted = self.transport.send_datagram(bytes, fn(outcome) {
            self.note_datagram(token, outcome)
          })
          match accepted {
            Accepted => {
              self.pending_forget(item)
              if !self.events.is_empty() ||
                self.in_flight_datagrams != in_flight_before {
                self.repump = true
              }
            }
            Retry => {
              self.in_flight_datagrams = self.in_flight_datagrams - 1
              self.blocked_datagrams = true
              self.pending_scratch.push_back(item)
            }
            Fatal(status) => {
              self.in_flight_datagrams = self.in_flight_datagrams - 1
              self.fail(status)
            }
          }
        }
      AbortSend(stream, code) => {
        aborted_streams = aborted_stream_mark(aborted_streams, stream)
        self.drop_deferred_sends_for_stream(stream)
        self.pending_forget(item)
        self.transport.abort_send(stream, code)
        self.repump = true
      }
      StopReceiving(stream, code) => {
        self.pending_forget(item)
        self.transport.stop_receiving(stream, code)
        self.repump = true
      }
      CloseConnection(code, reason) => {
        self.pending_forget(item)
        self.transport.close_connection(code, reason)
        self.repump = true
      }
      // A future `SessionAction` variant from a newer session package has no
      // transport mapping in this driver; fail rather than silently drop it.
      @session.SessionAction::.. => {
        self.pending_forget(item)
        self.fail(Internal)
      }
    }
  }
  if self.failed {
    self.clear_pending()
    return
  }
  while !self.pending.is_empty() {
    match self.pending.pop_front() {
      Some(item) => self.pending_scratch.push_back(item)
      None => ()
    }
  }
  match aborted_streams {
    Some(streams) =>
      while !self.pending_scratch.is_empty() {
        let item = self.pending_scratch.pop_front().unwrap()
        let drop = match item.action {
          SendChunk(stream, _)
          | SendFin(stream, _)
          | SendObjectChunk(stream, _, _) => streams.contains(stream)
          _ => false
        }
        if drop {
          self.pending_forget(item)
          self.repump = true
        } else {
          self.pending.push_back(item)
        }
      }
    None => {
      let previous = self.pending
      self.pending = self.pending_scratch
      self.pending_scratch = previous
    }
  }
  if timed_before != self.pending_timed_count {
    self.mark_update()
  }
}

///|
/// Route session actions through the normal pending limits and keep pumping.
/// In `Backpressure` mode actions that do not fit are staged in order and
/// admitted later; in `FailSession` mode overflow is terminal.
fn[T : SessionTransport] SessionDriver::route_session_actions(
  self : SessionDriver[T],
  actions : Array[@session.SessionAction],
) -> Unit {
  if actions.is_empty() {
    return
  }
  if self.config.pending_overflow == FailSession {
    match self.admit_and_append_actions(actions) {
      Accepted => self.mark_update()
      _ => self.fail_pending_overflow()
    }
    self.repump = true
    return
  }
  for action in actions {
    self.deferred_actions.push_back(action)
  }
  ignore(self.flush_deferred_actions())
  if !self.failed {
    let (staged_count, staged_bytes) = self.deferred_accounted()
    let max_actions = if self.config.max_deferred_actions < 0 {
      0L
    } else {
      self.config.max_deferred_actions.to_int64()
    }
    let max_bytes = if self.config.max_deferred_bytes < 0L {
      0L
    } else {
      self.config.max_deferred_bytes
    }
    if staged_count > max_actions || staged_bytes > max_bytes {
      // Ordered session output that still does not fit after admitting into
      // the pending queue cannot be dropped safely; make the overflow
      // terminal and report PendingOverflow.
      self.fail_pending_overflow()
    }
  }
  if !self.failed {
    self.mark_update()
  }
  self.repump = true
}

///|
fn[T : SessionTransport] SessionDriver::fail_session(
  self : SessionDriver[T],
  error : @session.SessionError,
) -> Unit {
  let code = match error.protocol_close_code() {
    Some(code) => code
    None => close_driver_session_error
  }
  self.transport.close_connection(code, b"session error")
  self.abort(SessionError(error))
}

///|
fn[T : SessionTransport] SessionDriver::deliver_events(
  self : SessionDriver[T],
) -> Unit {
  while !self.events.is_empty() && !self.failed {
    if self.input_backpressured() {
      break
    }
    let event = self.events.pop_front().unwrap()
    match event {
      TransportFailed(status) => self.fail(status)
      _ =>
        match self.session.receive(event) {
          Ok(actions) => {
            self.drain_session_notices()
            if !self.failed {
              self.route_session_actions(actions)
            }
          }
          Err(error) => {
            self.drain_session_notices()
            if !self.failed {
              match error {
                ClockNotInitialized =>
                  // A missing clock is a local contract condition, not a
                  // peer protocol violation. The session kept the frame
                  // buffered; a later Clock event resumes it. The event
                  // itself is consumed and must not be delivered again.
                  self.mark_update()
                _ => self.fail_session(error)
              }
            }
          }
        }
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
      let max_opened = self.config.max_pending_opened_streams
      if max_opened <= 0 || self.opened_streams.length() >= max_opened {
        self.fail_pending_overflow()
        return
      }
      self.opened_streams.push_back((purpose, stream))
      self.events.push_back(StreamOpened(purpose, stream))
      self.mark_update()
    }
    OpenFailed(status) => self.events.push_back(TransportFailed(status))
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
    Written => self.events.push_back(SendCompleted(stream, Sent))
    WriteCanceled => self.events.push_back(SendCompleted(stream, Reset))
    WriteReset(code) => self.events.push_back(StreamReset(stream, code))
    WriteFailed(status) => self.events.push_back(TransportFailed(status))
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
    Written => self.events.push_back(DatagramSendComplete(token))
    WriteCanceled => self.events.push_back(DatagramSendFailed(token, Closed))
    WriteReset(code) =>
      self.events.push_back(
        DatagramSendFailed(token, Backend(code.reinterpret_as_int64())),
      )
    WriteFailed(status) =>
      self.events.push_back(DatagramSendFailed(token, status))
    Abandoned => self.events.push_back(DatagramSendComplete(token))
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
fn[T] SessionDriver::abort(
  self : SessionDriver[T],
  reason : SessionDriverFailureReason,
) -> Unit {
  self.failure_reason = Some(reason)
  self.failed = true
  self.clear_pending()
  self.events.clear()
  self.mark_update()
}

///|
fn[T : SessionTransport] SessionDriver::fail_pending_overflow(
  self : SessionDriver[T],
) -> Unit {
  if self.failed {
    return
  }
  self.transport.close_connection(1UL, b"driver pending queue overflow")
  self.abort(PendingOverflow)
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
  self.clear_pending()
  self.events.clear()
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
pub extend SessionDriverOverflowPolicy with @moonbitlang/core/debug.Debug::{
  to_repr,
}

///|
pub extend SessionDriverOverflowPolicy with Eq::{equal, not_equal}

///|
pub extend DriverDispatchResult with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend DriverDispatchResult with Eq::{equal, not_equal}

///|
pub extend DriverReceiveResult with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend DriverReceiveResult with Eq::{equal, not_equal}
