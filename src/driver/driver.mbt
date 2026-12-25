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
/// In-flight limits may be disabled with zero. Pending action, notice, opened
/// stream, and byte limits must be positive; control actions are exempt so
/// aborts remain available. Stream writes are divided into chunks of at most
/// max_send_chunk_bytes.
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
}

///|
/// Shared default driver limits: 8 in-flight opens, 128 sends, 32 datagrams,
/// 1024 pending actions, 16 MiB pending bytes, 64 KiB send chunks, 1024
/// pending notices, 16 MiB pending notice payload bytes, and 1024 pending
/// opened streams.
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
  }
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
  accounted_count : Int64
  accounted_bytes : Int64
}

///|
priv struct PendingState {
  mut failed : Bool
}

///|
priv struct QueuedNotice {
  notice : @session.SessionNotice
  bytes : Int64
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
/// transport completions back into session events. Pending actions, notices,
/// opened streams, and payload bytes are bounded by the configured limits.
/// All calls, including transport completion callbacks, must be serialized on
/// one thread. Adapters only implement `SessionTransport`; they do not match
/// on `SessionAction`.
struct SessionDriver[T] {
  transport : T
  session : @session.Session
  config : SessionDriverConfig
  mut pending : @deque.Deque[PendingAction]
  mut pending_scratch : @deque.Deque[PendingAction]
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
fn action_pending_cache_info(
  action : @session.SessionAction,
) -> (UInt64?, Bool) {
  match action {
    SendObjectChunk(_, _, deadline) | SendObjectDatagram(_, _, deadline) =>
      (Some(deadline), false)
    AbortSend(_, _) => (None, true)
    _ => (None, false)
  }
}

///|
fn action_pending_metadata(
  action : @session.SessionAction,
) -> (Int64, Int64, UInt64?, Bool) {
  match action {
    SendChunk(_, data) | SendFin(_, data) | SendDatagram(_, data) =>
      (1L, data.length().to_int64(), None, false)
    SendObjectChunk(_, data, deadline) =>
      (1L, data.length().to_int64(), Some(deadline), false)
    SendObjectDatagram(_, data, deadline) =>
      (1L, data.length().to_int64(), Some(deadline), false)
    OpenStream(_, _) => (1L, 0L, None, false)
    AbortSend(_, _) => (0L, 0L, None, true)
    _ => (0L, 0L, None, false)
  }
}

///|
fn[T] SessionDriver::pending_advance_min_deadline(
  self : SessionDriver[T],
) -> Unit {
  if self.pending_deadline_counts.is_empty() {
    self.pending_min_deadline = None
    self.pending_min_deadline_count = 0
    return
  }
  let mut earliest : UInt64? = None
  for (deadline, count) in self.pending_deadline_counts {
    if count > 0 {
      earliest = match earliest {
        None => Some(deadline)
        Some(current) =>
          if deadline < current {
            Some(deadline)
          } else {
            Some(current)
          }
      }
    }
  }
  match earliest {
    Some(deadline) => {
      let count = self.pending_deadline_counts.get(deadline).unwrap_or(0)
      self.pending_deadline_counts.remove(deadline)
      self.pending_min_deadline = Some(deadline)
      self.pending_min_deadline_count = count
    }
    None => {
      self.pending_min_deadline = None
      self.pending_min_deadline_count = 0
    }
  }
}

///|
fn[T] SessionDriver::pending_note_add(
  self : SessionDriver[T],
  deadline : UInt64?,
  abort : Bool,
) -> Unit {
  if abort {
    self.pending_abort_count = self.pending_abort_count + 1
  }
  match deadline {
    Some(deadline) => {
      self.pending_timed_count = self.pending_timed_count + 1
      match self.pending_min_deadline {
        None => {
          self.pending_min_deadline = Some(deadline)
          self.pending_min_deadline_count = 1
        }
        Some(current) =>
          if deadline == current {
            self.pending_min_deadline_count = self.pending_min_deadline_count +
              1
          } else if deadline < current {
            let previous_count = self.pending_min_deadline_count
            self.pending_deadline_counts[current] = self.pending_deadline_counts
              .get(current)
              .unwrap_or(0) +
              previous_count
            self.pending_min_deadline = Some(deadline)
            self.pending_min_deadline_count = 1
          } else {
            self.pending_deadline_counts[deadline] = self.pending_deadline_counts
              .get(deadline)
              .unwrap_or(0) +
              1
          }
      }
    }
    None => ()
  }
}

///|
fn[T] SessionDriver::pending_note_remove(
  self : SessionDriver[T],
  deadline : UInt64?,
  abort : Bool,
) -> Unit {
  if abort && self.pending_abort_count > 0 {
    self.pending_abort_count = self.pending_abort_count - 1
  }
  match deadline {
    Some(deadline) => {
      if self.pending_timed_count > 0 {
        self.pending_timed_count = self.pending_timed_count - 1
      }
      match self.pending_min_deadline {
        Some(current) =>
          if deadline == current {
            self.pending_min_deadline_count = self.pending_min_deadline_count -
              1
            if self.pending_min_deadline_count <= 0 {
              self.pending_advance_min_deadline()
            }
          } else {
            match self.pending_deadline_counts.get(deadline) {
              Some(count) if count > 1 =>
                self.pending_deadline_counts[deadline] = count - 1
              Some(_) => self.pending_deadline_counts.remove(deadline)
              None => ()
            }
          }
        None => ()
      }
    }
    None => ()
  }
}

///|
fn[T] SessionDriver::pending_forget(
  self : SessionDriver[T],
  item : PendingAction,
) -> Unit {
  self.pending_accounted_count = self.pending_accounted_count -
    item.accounted_count
  self.pending_accounted_bytes = self.pending_accounted_bytes -
    item.accounted_bytes
  let (deadline, abort) = action_pending_cache_info(item.action)
  self.pending_note_remove(deadline, abort)
}

///|
fn[T] SessionDriver::clear_pending(self : SessionDriver[T]) -> Unit {
  self.pending.clear()
  self.pending_scratch.clear()
  self.pending_accounted_count = 0L
  self.pending_accounted_bytes = 0L
  self.pending_timed_count = 0
  self.pending_abort_count = 0
  self.pending_deadline_counts.clear()
  self.pending_min_deadline = None
  self.pending_min_deadline_count = 0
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
/// Update the monotonic time shared with the session and used to expire queued
/// object writes. An explicit value replaces any source installed with
/// `set_clock` until `set_clock` is called again. Call `tick` or `pump` to
/// apply it to session deadlines.
pub fn[T] SessionDriver::set_now_ms(
  self : SessionDriver[T],
  now_ms : UInt64,
) -> Unit {
  self.clock.now_ms = now_ms
  self.clock.source = None
  self.clock.configured = true
}

///|
/// Supply the monotonic clock shared by the driver and its session. Timed
/// session operations read it directly, and driver boundaries feed it as
/// `Clock` events before delivering events, dispatching actions, and pumping.
/// A later `set_now_ms` replaces this source with an explicit time.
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
  let previous_deadline = self.session.next_deadline_ms()
  match self.session.receive_with_notices(Clock(monotonic_now)) {
    Ok((actions, notices)) => {
      self.append_notices(notices)
      let had_actions = !actions.is_empty()
      if !self.failed {
        self.route_session_actions(actions)
      }
      if self.session.next_deadline_ms() != previous_deadline {
        self.mark_update()
      }
      had_actions
    }
    Err(error) => {
      self.drain_session_notices()
      if !self.failed {
        self.fail_session(error)
      }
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
/// Drain queued notices in FIFO order and clear the queue.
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
  notices
}

///|
/// Remove and return the oldest queued notice, if any.
pub fn[T : SessionTransport] SessionDriver::pop_notice(
  self : SessionDriver[T],
) -> @session.SessionNotice? {
  self.drain_session_notices()
  if self.failed {
    self.notify_update()
  }
  match self.notices.pop_front() {
    Some(item) => {
      self.notice_bytes = self.notice_bytes - item.bytes
      Some(item.notice)
    }
    None => None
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
/// Number of actions still waiting for transport acceptance. Exposed for
/// adapter diagnostics and tests.
pub fn[T] SessionDriver::pending_action_count(self : SessionDriver[T]) -> Int32 {
  self.pending.length()
}

///|
/// Earliest absolute deadline in the shared monotonic clock domain, or None
/// when the driver has failed or has no pending deadlines. Includes session
/// deadlines and deadlines embedded in queued object send actions; past
/// deadlines are returned unchanged.
pub fn[T] SessionDriver::next_deadline_ms(self : SessionDriver[T]) -> UInt64? {
  if self.failed {
    return None
  }
  let session_deadline = self.session.next_deadline_ms()
  match (session_deadline, self.pending_min_deadline) {
    (None, pending) => pending
    (session, None) => session
    (Some(session), Some(pending)) =>
      Some(if pending < session { pending } else { session })
  }
}

///|
fn track_name_size_bytes(track : @protocol.TrackName) -> Int64 {
  let mut bytes = track.name.length().to_int64()
  for field in track.namespace_fields {
    bytes = bytes + field.length().to_int64()
  }
  bytes
}

///|
fn track_namespace_size_bytes(
  track_namespace : @protocol.TrackNamespace,
) -> Int64 {
  let mut bytes = 0L
  for field in track_namespace.fields {
    bytes = bytes + field.length().to_int64()
  }
  bytes
}

///|
fn parameters_size_bytes(
  parameters : Array[@protocol.MessageParameter],
) -> Int64 {
  let mut bytes = 0L
  for parameter in parameters {
    bytes = bytes + parameter_value_bytes(parameter.value)
  }
  bytes
}

///|
fn request_error_size_bytes(error : @protocol.RequestErrorMessage) -> Int64 {
  error.reason.length().to_int64() + error.redirect.length().to_int64()
}

///|
fn request_ok_size_bytes(response : @protocol.RequestOkMessage) -> Int64 {
  parameters_size_bytes(response.parameters) +
  response.properties.length().to_int64()
}

///|
fn fetch_ok_size_bytes(response : @protocol.FetchOkMessage) -> Int64 {
  parameters_size_bytes(response.parameters) +
  response.track_properties.length().to_int64()
}

///|
fn publish_done_size_bytes(message : @protocol.PublishDoneMessage) -> Int64 {
  message.reason.length().to_int64()
}

///|
fn setup_size_bytes(setup : @protocol.Setup) -> Int64 {
  let mut bytes = 0L
  for option in setup.options {
    match option.value {
      Data(value) => bytes = bytes + value.length().to_int64()
      Integer(_) => ()
    }
  }
  bytes
}

///|
fn control_message_size_bytes(message : @protocol.ControlMessage) -> Int64 {
  match message {
    Subscribe(value) =>
      track_name_size_bytes(value.track) +
      parameters_size_bytes(value.parameters)
    TrackStatus(value) =>
      track_name_size_bytes(value.track) +
      parameters_size_bytes(value.parameters)
    Publish(value) =>
      track_name_size_bytes(value.track) +
      parameters_size_bytes(value.parameters) +
      value.properties.length().to_int64()
    SubscribeOk(value) =>
      parameters_size_bytes(value.parameters) +
      value.properties.length().to_int64()
    RequestOk(value) => request_ok_size_bytes(value)
    RequestUpdate(value) => parameters_size_bytes(value.parameters)
    Fetch(value) =>
      track_name_size_bytes(value.track) +
      parameters_size_bytes(value.parameters)
    FetchOk(value) => fetch_ok_size_bytes(value)
    GoAway(value) => value.uri.length().to_int64()
    RequestError(value) => request_error_size_bytes(value)
    PublishDone(value) => publish_done_size_bytes(value)
    PublishNamespace(value)
    | SubscribeNamespace(value)
    | SubscribeTracks(value) =>
      track_namespace_size_bytes(value.track_namespace) +
      parameters_size_bytes(value.parameters)
    Namespace(value) | NamespaceDone(value) =>
      track_namespace_size_bytes(value.track_namespace)
    PublishSkipped(value) =>
      track_namespace_size_bytes(value.track_namespace_suffix) +
      value.track_name.length().to_int64()
    PublishStateNotify(value) => parameters_size_bytes(value.parameters)
  }
}

///|
fn notice_size_bytes(notice : @session.SessionNotice) -> Int64 {
  match notice {
    Control(HandshakeCompleteNotice(setup)) => setup_size_bytes(setup)
    Control(ControlMessageReceivedNotice(message)) =>
      control_message_size_bytes(message)
    Publish(LocalPublishAcceptedNotice(_, track, _)) =>
      track_name_size_bytes(track)
    Publish(LocalPublishRejectedNotice(_, error))
    | Subscribe(LocalSubscribeRejectedNotice(_, error))
    | Fetch(PeerFetchRejectedNotice(_, error))
    | Fetch(LocalFetchFailedNotice(_, error))
    | Fetch(LocalFetchUpdateRejectedNotice(_, _, error))
    | Fetch(PeerFetchUpdateRejectedNotice(_, error))
    | Namespace(LocalNamespacePublicationRejectedNotice(_, _, error))
    | Namespace(PeerNamespacePublicationRejectedNotice(_, error))
    | Namespace(LocalNamespaceUpdateRejectedNotice(_, _, error))
    | Namespace(PeerNamespaceUpdateRejectedNotice(_, error))
    | Namespace(LocalNamespaceSubscriptionRejectedNotice(_, _, error))
    | Namespace(PeerNamespaceSubscriptionRejectedNotice(_, error))
    | Namespace(LocalNamespaceSubscriptionUpdateRejectedNotice(_, _, error))
    | Namespace(PeerNamespaceSubscriptionUpdateRejectedNotice(_, error))
    | TrackStatus(PeerTrackStatusRejectedNotice(_, error))
    | TrackStatus(LocalTrackStatusRejectedNotice(_, error))
    | SubscribeTracks(PeerSubscribeTracksRejectedNotice(_, error))
    | SubscribeTracks(LocalSubscribeTracksRejectedNotice(_, error))
    | SubscribeTracks(LocalSubscribeTracksUpdateRejectedNotice(_, _, error))
    | SubscribeTracks(PeerSubscribeTracksUpdateRejectedNotice(_, error))
    | Subscribe(LocalSubscriptionUpdateRejectedNotice(_, _, error))
    | Subscribe(PeerSubscriptionUpdateRejectedNotice(_, error))
    | Publish(PeerPublicationRejectedNotice(_, error)) =>
      request_error_size_bytes(error)
    Subscribe(PeerSubscriptionRequestedNotice(_, track, _))
    | Publish(LocalPublishSkippedReceivedNotice(_, track))
    | Subscribe(LocalSubscriptionEndedNotice(_, _, track))
    | Subscribe(PeerSubscriptionEndedNotice(_, track)) =>
      track_name_size_bytes(track)
    Fetch(PeerFetchRequestedNotice(_, track, _, _, parameters)) =>
      track_name_size_bytes(track) + parameters_size_bytes(parameters)
    Fetch(LocalFetchResponseAcceptedNotice(_, _, response)) =>
      fetch_ok_size_bytes(response)
    Fetch(FetchObjectReceivedNotice(_, object)) =>
      object.properties.length().to_int64() + object.payload.length().to_int64()
    Subscribe(PeerSubscriptionUpdateRequestedNotice(_, first, second)) =>
      parameters_size_bytes(first) + parameters_size_bytes(second)
    Subscribe(PeerSubscriptionUpdateAcceptedNotice(_, parameters))
    | Fetch(PeerFetchUpdateRequestedNotice(_, parameters))
    | Namespace(PeerNamespaceUpdateRequestedNotice(_, parameters)) =>
      parameters_size_bytes(parameters)
    Fetch(LocalFetchUpdateAcceptedNotice(_, _, response))
    | Namespace(LocalNamespaceUpdateAcceptedNotice(_, _, response))
    | Namespace(PeerNamespaceUpdateAcceptedNotice(_, response))
    | Namespace(LocalNamespaceSubscriptionUpdateAcceptedNotice(_, _, response))
    | Namespace(PeerNamespaceSubscriptionUpdateAcceptedNotice(_, response))
    | SubscribeTracks(LocalSubscribeTracksUpdateAcceptedNotice(_, _, response))
    | SubscribeTracks(PeerSubscribeTracksUpdateAcceptedNotice(_, response))
    | TrackStatus(LocalTrackStatusReceivedNotice(_, response))
    | Subscribe(LocalSubscriptionUpdateAcceptedNotice(_, _, response)) =>
      request_ok_size_bytes(response)
    Namespace(
      PeerNamespacePublicationRequestedNotice(_, track_namespace, parameters),
    ) =>
      track_namespace_size_bytes(track_namespace) +
      parameters_size_bytes(parameters)
    Namespace(PeerNamespaceSubscriptionRequestedNotice(_, track_namespace))
    | Namespace(
      PeerNamespaceSubscriptionUpdateRequestedNotice(_, track_namespace),
    )
    | SubscribeTracks(
      PeerSubscribeTracksUpdateRequestedNotice(_, track_namespace),
    )
    | Namespace(LocalNamespaceDiscoveredNotice(_, track_namespace))
    | Namespace(PeerNamespaceDiscoveredNotice(_, track_namespace))
    | Namespace(LocalNamespaceNoLongerAvailableNotice(_, track_namespace))
    | Namespace(PeerNamespaceNoLongerAvailableNotice(_, track_namespace)) =>
      track_namespace_size_bytes(track_namespace)
    SubscribeTracks(
      PeerSubscribeTracksRequestedNotice(_, track_namespace, parameters),
    ) =>
      track_namespace_size_bytes(track_namespace) +
      parameters_size_bytes(parameters)
    TrackStatus(PeerTrackStatusRequestedNotice(_, track, parameters)) =>
      track_name_size_bytes(track) + parameters_size_bytes(parameters)
    Publish(PeerPublicationRequestedNotice(_, track, parameters, properties)) =>
      track_name_size_bytes(track) +
      parameters_size_bytes(parameters) +
      properties.length().to_int64()
    Object(ObjectReceivedNotice(_, _, track, _, frames)) => {
      let mut bytes = track_name_size_bytes(track)
      for frame in frames {
        bytes = bytes +
          frame.properties.length().to_int64() +
          frame.payload.length().to_int64()
      }
      bytes
    }
    Datagram(ObjectDatagramReceivedNotice(_, track, datagram)) =>
      track_name_size_bytes(track) +
      datagram.properties.length().to_int64() +
      datagram.payload.length().to_int64()
    Publish(PublishDoneNotice(_, message)) => publish_done_size_bytes(message)
    Control(ControlGoAwayReceivedNotice(uri, _))
    | Lifecycle(RequestGoAwayReceivedNotice(_, _, uri, _)) =>
      uri.length().to_int64()
    Publish(PublishStateNotifyReceivedNotice(_, message)) =>
      parameters_size_bytes(message.parameters)
    Lifecycle(SessionEndedNotice(end)) =>
      match end {
        Local(_, reason) => reason.length().to_int64()
        _ => 0L
      }
    Subscribe(LocalSubscribeEstablishedNotice(_, _))
    | Fetch(LocalFetchAcceptedNotice(_, _))
    | Fetch(PeerFetchAcceptedNotice(_))
    | Fetch(FetchRangeEndedNotice(_, _))
    | Fetch(LocalFetchEndOfTrackNotice(_))
    | Fetch(LocalFetchFinishedNotice(_))
    | Fetch(PeerFetchFinishedNotice(_))
    | Fetch(LocalFetchCancelledNotice(_, _))
    | Fetch(LocalFetchResetNotice(_, _, _))
    | Fetch(PeerFetchResetNotice(_, _, _))
    | Fetch(PeerFetchCancelledNotice(_, _))
    | Namespace(LocalNamespacePublicationAcceptedNotice(_, _))
    | Namespace(PeerNamespacePublicationAcceptedNotice(_))
    | Namespace(LocalNamespaceWithdrawnNotice(_, _))
    | Namespace(LocalNamespaceAcceptanceRevokedNotice(_, _))
    | Namespace(PeerNamespaceWithdrawnNotice(_))
    | Namespace(PeerNamespaceAcceptanceRevokedNotice(_))
    | Namespace(LocalNamespaceSubscriptionEstablishedNotice(_, _))
    | Namespace(PeerNamespaceSubscriptionAcceptedNotice(_))
    | Namespace(LocalNamespaceSubscriptionEndedNotice(_, _))
    | Namespace(PeerNamespaceSubscriptionEndedNotice(_))
    | TrackStatus(PeerTrackStatusAcceptedNotice(_))
    | SubscribeTracks(PeerSubscribeTracksAcceptedNotice(_))
    | SubscribeTracks(PeerSubscribeTracksEndedNotice(_))
    | SubscribeTracks(LocalSubscribeTracksEstablishedNotice(_))
    | Publish(PeerPublicationAcceptedNotice(_))
    | Publish(PeerPublicationEndedNotice(_))
    | Subscribe(PeerSubscriptionAcceptedNotice(_, _))
    | Subscribe(PeerSubscriptionRejectedNotice(_))
    | Object(ObjectStreamFinishedNotice(_, _))
    | Object(ObjectStreamResetNotice(_, _))
    | Stream(StreamDroppedNotice(_, _))
    | Stream(ObjectStreamSendFinishedNotice(_))
    | Object(GroupFinishedNotice(_, _))
    | Stream(StreamSendFinishedNotice(_, _))
    | Datagram(DatagramQueuedNotice(_))
    | Datagram(DatagramLocalWriteFailedNotice(_, _)) => 0L
  }
}

///|
fn parameter_value_bytes(value : @protocol.ParameterValue) -> Int64 {
  match value {
    Data(bytes) => bytes.length().to_int64()
    NamespacePrefix(prefix) => track_namespace_size_bytes(prefix)
    FillParameters(parameters) => parameters_size_bytes(parameters)
    _ => 0L
  }
}

///|
fn[T : SessionTransport] SessionDriver::queue_notice(
  self : SessionDriver[T],
  notice : @session.SessionNotice,
) -> Bool {
  let bytes = notice_size_bytes(notice)
  let max_count = self.config.max_pending_notices.to_int64()
  let max_bytes = self.config.max_pending_notice_bytes
  let fits = if max_count < 0L || max_bytes < 0L {
    false
  } else {
    @moq_core.pending_totals_fit_limits(
      1L,
      bytes,
      self.notices.length().to_int64(),
      self.notice_bytes,
      max_count,
      max_bytes,
    )
  }
  if !fits {
    self.fail_pending_overflow()
    return false
  }
  self.notices.push_back({ notice, bytes, })
  self.notice_bytes = self.notice_bytes + bytes
  true
}

///|
fn[T : SessionTransport] SessionDriver::append_notices(
  self : SessionDriver[T],
  notices : Array[@session.SessionNotice],
) -> Unit {
  if notices.is_empty() {
    return
  }
  let mut added = false
  for notice in notices {
    if !self.queue_notice(notice) {
      break
    }
    added = true
  }
  if added {
    self.mark_update()
  }
}

///|
fn[T : SessionTransport] SessionDriver::drain_session_notices(
  self : SessionDriver[T],
) -> Unit {
  let drained = self.session.take_notices()
  if !drained.is_empty() {
    self.append_notices(drained)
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
  self.events.push_back(event)
  self.pump()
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
    self.pending.is_empty() {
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
fn[T : SessionTransport] SessionDriver::attempt_pending(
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
  while !self.pending.is_empty() && !self.failed {
    // Process synchronous completions before attempting another action. They
    // can terminate the session or cancel a stream.
    if !self.events.is_empty() {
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
fn[T : SessionTransport] SessionDriver::route_session_actions(
  self : SessionDriver[T],
  actions : Array[@session.SessionAction],
) -> Unit {
  if actions.is_empty() {
    return
  }
  match self.admit_and_append_actions(actions) {
    Accepted => self.mark_update()
    _ => self.fail_pending_overflow()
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
    let event = self.events.pop_front().unwrap()
    match event {
      TransportFailed(status) => self.fail(status)
      _ =>
        match self.session.receive_with_notices(event) {
          Ok((actions, notices)) => {
            self.append_notices(notices)
            if !self.failed {
              self.route_session_actions(actions)
            }
          }
          Err(error) => {
            self.drain_session_notices()
            if !self.failed {
              self.fail_session(error)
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
  match self.session.receive_with_notices(TransportFailed(status)) {
    Ok((actions, notices)) => {
      self.append_notices(notices)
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
