///|
/// Native QUIC `SessionTransport` backed by a `ConnectionOps` implementation
/// (production: `Connection`; tests: an in-memory fake).
///
/// Stream opens complete synchronously. Stream sends are tracked per stream and
/// datagram sends per transport-assigned `DatagramSendId` until the caller
/// forwards the matching completion event through `complete_send` or
/// `complete_datagram`.
struct QuicSessionTransport[T] {
  connection : T
  mut send_waiters : Map[
    @session.StreamId,
    Array[(@driver.TransportWriteOutcome) -> Unit],
  ]
  mut datagram_waiters : Map[
    DatagramSendId,
    (@driver.TransportWriteOutcome) -> Unit,
  ]
}

///|
/// Completion events for the wrapped connection must be forwarded through
/// `complete_send` / `complete_datagram` until they reach a final state.
pub fn[T] QuicSessionTransport::new(connection : T) -> QuicSessionTransport[T] {
  { connection, send_waiters: Map([]), datagram_waiters: Map([]), }
}

///|
fn transport_failure_from_error(
  error : TransportError,
) -> @session.TransportFailure {
  match error {
    ConnectionClosed | ServerClosed => Closed
    SendQueueFull | DatagramSendQueueFull | StreamLimitReached => Unavailable
    SendTooLarge(_, _) | DatagramTooLarge(_, _) => Internal
    DatagramSendUnavailable | DatagramSendAllocationFailed => Unavailable
    DatagramSendFailed(status) => Backend(status.to_int64())
    TransportError(_) => Unavailable
  }
}

///|
impl[T : ConnectionOps] @driver.SessionTransport for QuicSessionTransport[T] with fn open_stream(
  self,
  direction,
  _purpose,
  on_done,
) {
  // The local stream table and outgoing active-stream limit are bounded.
  // Exhaustion is a temporary backpressure condition until peer or local
  // streams close, not a fatal connection error.
  let has_capacity = self.connection.stream_capacity() catch {
    error => return Fatal(transport_failure_from_error(error))
  }
  if !has_capacity {
    return Retry
  }
  let opened = try {
    match direction {
      Unidirectional => self.connection.open_uni_stream()
      Bidirectional => self.connection.open_bidi_stream()
      @session.StreamDirection::.. => return Fatal(Internal)
    }
  } catch {
    StreamLimitReached => return Retry
    error => return Fatal(transport_failure_from_error(error))
  }
  // Native stream opens complete synchronously. The callback runs before
  // open_stream returns, so the driver releases its in-flight open slot here
  // rather than counting the open until a later pump.
  on_done(Opened(StreamId(opened)))
  Accepted
}

///|
impl[T : ConnectionOps] @driver.SessionTransport for QuicSessionTransport[T] with fn send(
  self,
  stream,
  bytes,
  fin,
  on_done,
) {
  self.connection.send_bytes(stream.to_int64(), bytes, fin) catch {
    SendQueueFull => return Retry
    error => return Fatal(transport_failure_from_error(error))
  }
  let waiters = self.send_waiters.get_or_init(stream, fn() { [] })
  waiters.push(on_done)
  Accepted
}

///|
impl[T : ConnectionOps] @driver.SessionTransport for QuicSessionTransport[T] with fn send_datagram(
  self,
  bytes,
  on_done,
) {
  // Completion events identify datagrams by the ID returned from send, and
  // QUIC may acknowledge or discard them out of send order. Key waiters by ID
  // rather than assuming FIFO completion.
  let id = self.connection.send_datagram_bytes(bytes) catch {
    DatagramSendQueueFull => return Retry
    error => return Fatal(transport_failure_from_error(error))
  }
  self.datagram_waiters[id] = on_done
  Accepted
}

///|
impl[T : ConnectionOps] @driver.SessionTransport for QuicSessionTransport[T] with fn abort_send(
  self,
  stream,
  code,
) -> Unit {
  // The session already closed this stream, so late SendComplete events are
  // ignored. Release the in-flight slots without producing session events.
  self.abandon_send(stream)
  ignore(
    self.connection.abort_send_stream(
      stream.to_int64(),
      code.reinterpret_as_int64(),
    ) catch {
      _ => ()
    },
  )
}

///|
impl[T : ConnectionOps] @driver.SessionTransport for QuicSessionTransport[T] with fn stop_receiving(
  self,
  stream,
  code,
) -> Unit {
  ignore(
    self.connection.stop_receiving_stream(
      stream.to_int64(),
      code.reinterpret_as_int64(),
    ) catch {
      _ => ()
    },
  )
}

///|
impl[T : ConnectionOps] @driver.SessionTransport for QuicSessionTransport[T] with fn close_connection(
  self,
  code,
  _reason,
) -> Unit {
  self.connection.close_connection(code.reinterpret_as_int64())
  // Shutdown stops MsQuic from delivering further completion events. Release
  // every pending callback after the native connection is closed.
  self.abandon_all_sends()
  self.abandon_datagrams()
}

///|
/// Complete the oldest pending stream send for `stream`.
pub fn[T] QuicSessionTransport::complete_send(
  self : QuicSessionTransport[T],
  stream : @session.StreamId,
  canceled : Bool,
) -> Unit {
  match self.send_waiters.get(stream) {
    Some(waiters) if !waiters.is_empty() => {
      let callback = waiters.remove(0)
      if waiters.is_empty() {
        self.send_waiters.remove(stream)
      }
      callback(if canceled { WriteCanceled } else { Written })
    }
    _ => ()
  }
}

///|
/// Map a transport-reported datagram send state to the completion outcome for
/// the pending write. Non-final states keep the waiter tracked; final states
/// release it exactly once. QUIC acknowledgement is not application delivery.
/// A discarded datagram is reported as `Unavailable` rather than a magic
/// backend code, and cancellation as `WriteCanceled`.
fn datagram_send_outcome(
  state : DatagramSendState,
) -> @driver.TransportWriteOutcome? {
  match state {
    Acknowledged | AcknowledgedSpurious => Some(Written)
    Canceled => Some(WriteCanceled)
    LostDiscarded => Some(WriteFailed(Unavailable))
    Unknown(_) | Sent | LostSuspect => None
  }
}

///|
/// Complete the pending datagram send `id` according to its transport state.
///
/// Non-final states leave the waiter in place, unknown IDs are ignored, and a
/// completed waiter is removed before its callback runs so duplicate final
/// state events cannot complete it twice.
pub fn[T] QuicSessionTransport::complete_datagram(
  self : QuicSessionTransport[T],
  id : DatagramSendId,
  state : DatagramSendState,
) -> Unit {
  match datagram_send_outcome(state) {
    Some(outcome) =>
      match self.datagram_waiters.get(id) {
        Some(callback) => {
          self.datagram_waiters.remove(id)
          callback(outcome)
        }
        None => ()
      }
    None => ()
  }
}

///|
/// Release every pending datagram waiter after the connection can no longer
/// report completion for it. `Abandoned` only releases the driver's in-flight
/// slots, matching stream-abort cleanup; connection termination itself is
/// reported separately by the peer-close or transport-failure event.
fn[T] QuicSessionTransport::abandon_datagrams(
  self : QuicSessionTransport[T],
) -> Unit {
  let waiters = self.datagram_waiters
  self.datagram_waiters = Map([])
  for _, waiter in waiters {
    waiter(Abandoned)
  }
}

///|
fn[T] QuicSessionTransport::abandon_send(
  self : QuicSessionTransport[T],
  stream : @session.StreamId,
) -> Unit {
  match self.send_waiters.get(stream) {
    Some(waiters) => {
      self.send_waiters.remove(stream)
      for waiter in waiters {
        waiter(Abandoned)
      }
    }
    None => ()
  }
}

///|
fn[T] QuicSessionTransport::abandon_all_sends(
  self : QuicSessionTransport[T],
) -> Unit {
  let waiters = self.send_waiters
  self.send_waiters = Map([])
  for _, stream_waiters in waiters {
    for waiter in stream_waiters {
      waiter(Abandoned)
    }
  }
}

///|
fn connection_stream_direction(
  direction : StreamDirection,
) -> @session.StreamDirection {
  match direction {
    Unidirectional => Unidirectional
    Bidirectional => Bidirectional
  }
}

///|
/// Translate a transport event that corresponds directly to one session event.
/// Completion events and timeouts return `None` because they drive the
/// transport or driver instead.
fn session_event_from_transport_event(event : Event) -> @session.SessionEvent? {
  match event {
    StreamStarted(stream, direction) =>
      Some(InboundStreamStarted(stream, connection_stream_direction(direction)))
    Data(stream, bytes) => Some(StreamData(stream, bytes))
    Datagram(bytes) => Some(DatagramReceived(bytes))
    DatagramStateChanged(capability) =>
      Some(
        DatagramSendCapabilityChanged(
          enabled=capability.enabled,
          max_length=capability.max_length,
        ),
      )
    StreamFinished(stream) => Some(InboundStreamFinished(stream))
    StreamDropped(stream, reason) => Some(StreamDropped(stream, reason))
    StreamReset(stream, code) =>
      Some(StreamReset(stream, code.reinterpret_as_uint64()))
    SendStopped(stream, code) =>
      Some(SendStopped(stream, code.reinterpret_as_uint64()))
    Closed(code) => Some(PeerClosed(code.reinterpret_as_uint64()))
    TransportClosed(status) => Some(TransportFailed(Backend(status.to_int64())))
    AllocationFailed => Some(TransportFailed(Internal))
    Connected
    | DatagramSendStateChanged(_, _)
    | StreamClosed(_)
    | SendComplete(_, _)
    | StreamDataCommitted(_)
    | Timeout => None
  }
}

///|
/// Low-level native transport pump: owns a `QuicSessionTransport` and the
/// portable `SessionDriver`, and exposes the plumbing operations adapters need
/// (`handle_transport_event`, `receive`, completion callbacks, `committed`).
///
/// Application code should prefer `QuicSessionDriver`, which wraps this type
/// and exposes only the application-facing API. Adapters such as the relay
/// server use the pump directly.
///
/// The facade configures stream delivery as committed with abort after FIN,
/// installs one monotonic clock shared with the session, and translates typed
/// `Event` values into session events and transport completion callbacks.
struct QuicSessionPump[T] {
  transport : QuicSessionTransport[T]
  driver : @driver.SessionDriver[QuicSessionTransport[T]]
}

///|
/// Create a pump with the given driver limits. `driver_config` defaults to
/// `SessionDriverConfig::default()`. `clock` defaults to the platform
/// monotonic clock (`monotonic_now_ms()`) and is shared with the session
/// through the driver's single monotonic clock.
pub fn[T] QuicSessionPump::new(
  connection : T,
  session : @session.Session,
  driver_config~ : @driver.SessionDriverConfig = @driver.SessionDriverConfig::default(),
  clock~ : () -> UInt64 = fn() { monotonic_now_ms() },
) -> QuicSessionPump[T] {
  session.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  let transport = QuicSessionTransport::new(connection)
  let driver = @driver.SessionDriver::new(transport, session, driver_config)
  driver.set_clock(clock)
  { transport, driver, }
}

///|
/// Return a driver-owned handle for running session operations. Operations
/// share the driver clock, drain session notices, and route emitted actions
/// through the driver's bounded pending queue and pump.
pub fn[T : ConnectionOps] QuicSessionPump::operations(
  self : QuicSessionPump[T],
) -> @driver.SessionOperations {
  self.driver.operations()
}

///|
/// Retry temporarily refused actions after transport progress.
pub fn[T : ConnectionOps] QuicSessionPump::pump(
  self : QuicSessionPump[T],
) -> Unit {
  self.driver.pump()
}

///|
/// Set the shared monotonic time explicitly for the next driver boundary.
pub fn[T] QuicSessionPump::set_now_ms(
  self : QuicSessionPump[T],
  now_ms : UInt64,
) -> Unit {
  self.driver.set_now_ms(now_ms)
}

///|
/// Advance the shared monotonic clock, expire timed session state, and pump
/// pending actions.
pub fn[T : ConnectionOps] QuicSessionPump::tick(
  self : QuicSessionPump[T],
) -> Unit {
  self.driver.tick()
}

///|
/// Earliest absolute deadline in the shared monotonic clock domain, or None
/// when the driver has failed or has no pending deadlines.
pub fn[T] QuicSessionPump::next_deadline_ms(
  self : QuicSessionPump[T],
) -> UInt64? {
  self.driver.next_deadline_ms()
}

///|
/// Drain session notices produced since the last call.
pub fn[T : ConnectionOps] QuicSessionPump::take_notices(
  self : QuicSessionPump[T],
) -> Array[@session.SessionNotice] {
  self.driver.take_notices()
}

///|
/// Drain streams opened since the last call.
pub fn[T] QuicSessionPump::take_opened_streams(
  self : QuicSessionPump[T],
) -> Array[(@session.StreamPurpose, @session.StreamId)] {
  self.driver.take_opened_streams()
}

///|
/// The reason the driver entered its terminal failure state, if any.
pub fn[T] QuicSessionPump::failure(
  self : QuicSessionPump[T],
) -> @driver.SessionDriverFailureReason? {
  self.driver.failure()
}

///|
/// Whether the driver has entered its terminal failure state.
pub fn[T] QuicSessionPump::failed(self : QuicSessionPump[T]) -> Bool {
  self.driver.failed()
}

///|
/// Begin a non-blocking close of the wrapped connection. The driver's
/// `CloseConnection` action also uses this path, so a terminal session event
/// never blocks the adapter event loop.
pub fn[T : ConnectionOps] QuicSessionPump::begin_close(
  self : QuicSessionPump[T],
  error_code~ : Int64 = 0,
) -> Unit {
  self.transport.connection.close_connection(error_code)
}

///|
/// Advance a begun close and report whether the connection is fully released.
/// `timeout_ms` bounds the shutdown wait before the connection is force-closed.
pub fn[T : ConnectionOps] QuicSessionPump::poll_close(
  self : QuicSessionPump[T],
  now_ms : UInt64,
  timeout_ms : UInt64,
) -> Bool {
  self.transport.connection.poll_close_connection(now_ms, timeout_ms)
}

///|
/// Whether a send accepted for this stream has not completed yet.
pub fn[T] QuicSessionPump::has_pending_sends(
  self : QuicSessionPump[T],
  stream : @session.StreamId,
) -> Bool {
  self.driver.has_pending_sends(stream)
}

///|
/// Feed a session-level event directly to the driver and return whether the
/// driver accepted it, needs notices drained, or has closed. Adapters that
/// receive session events from another layer use this plumbing entry point.
pub fn[T : ConnectionOps] QuicSessionPump::receive_result(
  self : QuicSessionPump[T],
  event : @session.SessionEvent,
) -> @driver.DriverReceiveResult {
  self.driver.receive(event)
}

///|
/// Feed a session-level event directly to the driver.
pub fn[T : ConnectionOps] QuicSessionPump::receive(
  self : QuicSessionPump[T],
  event : @session.SessionEvent,
) -> Unit {
  ignore(self.driver.receive(event))
}

///|
/// Whether the driver is holding session output that does not fit its bounded
/// queues. Stop producing new session operations until draining clears this;
/// transport events (including completion events) may still be fed unless
/// `input_backpressured` is true.
pub fn[T] QuicSessionPump::backpressured(self : QuicSessionPump[T]) -> Bool {
  self.driver.backpressured()
}

///|
/// Whether the driver needs the caller to drain session notices before it can
/// consume more transport events. Only this condition stops event delivery;
/// deferred output alone does not.
pub fn[T] QuicSessionPump::input_backpressured(
  self : QuicSessionPump[T],
) -> Bool {
  self.driver.input_backpressured()
}

///|
/// Whether the driver or its session has reached a terminal closed state.
pub fn[T] QuicSessionPump::is_closed(self : QuicSessionPump[T]) -> Bool {
  self.driver.is_closed()
}

///|
/// Complete the oldest pending stream send with a `SendComplete` event.
pub fn[T] QuicSessionPump::complete_send(
  self : QuicSessionPump[T],
  stream : @session.StreamId,
  canceled : Bool,
) -> Unit {
  self.transport.complete_send(stream, canceled)
}

///|
/// Complete the pending datagram send `id` from its transport state.
pub fn[T] QuicSessionPump::complete_datagram(
  self : QuicSessionPump[T],
  id : DatagramSendId,
  state : DatagramSendState,
) -> Unit {
  self.transport.complete_datagram(id, state)
}

///|
/// Report that the peer committed all data and FIN for `stream`.
pub fn[T : ConnectionOps] QuicSessionPump::committed(
  self : QuicSessionPump[T],
  stream : @session.StreamId,
) -> Unit {
  ignore(self.driver.receive(StreamDataCommitted(stream)))
}

///|
/// Result of a completion-only transport event: report the driver's current
/// state without feeding a session event. `Backpressure` reports input-side
/// backpressure (notices waiting for capacity), never deferred output alone.
fn[T] QuicSessionPump::completion_result(
  self : QuicSessionPump[T],
) -> @driver.DriverReceiveResult {
  if self.driver.failed() {
    DriverFailed
  } else if self.driver.is_closed() {
    Closed
  } else if self.driver.input_backpressured() {
    Backpressure
  } else {
    Accepted
  }
}

///|
/// Translate and deliver one raw transport event and report whether the caller
/// can continue feeding events.
///
/// `SendComplete` and final `DatagramSendStateChanged` events complete the
/// matching pending transport operation, `StreamClosed` releases any orphaned
/// stream waiters, `StreamDataCommitted` reports stream commitment, `Timeout`
/// ticks the driver clock, and terminal transport events become session events
/// after which remaining completion waiters are abandoned. A `Backpressure`
/// result means the event was consumed and retained; stop feeding transport
/// events, drain notices and opened streams, pump, and then resume. Output
/// backpressure (staged actions) does not itself return `Backpressure`: the
/// driver keeps consuming transport events, including completion events, so
/// in-flight sends can finish while output is staged.
pub fn[T : ConnectionOps] QuicSessionPump::handle_transport_event(
  self : QuicSessionPump[T],
  event : Event,
) -> @driver.DriverReceiveResult {
  match event {
    Connected => self.completion_result()
    StreamClosed(stream) => {
      self.transport.abandon_send(stream)
      self.completion_result()
    }
    DatagramSendStateChanged(id, state) => {
      self.transport.complete_datagram(id, state)
      self.completion_result()
    }
    SendComplete(stream, canceled) => {
      self.transport.complete_send(stream, canceled)
      self.completion_result()
    }
    StreamDataCommitted(stream) =>
      self.driver.receive(StreamDataCommitted(stream))
    Timeout => {
      self.driver.tick()
      self.completion_result()
    }
    Closed(_) | TransportClosed(_) | AllocationFailed => {
      // Terminal transport events stop further completion events. Deliver the
      // terminal session state first, then release remaining waiters so driver
      // in-flight slots are not stranded.
      let result = match session_event_from_transport_event(event) {
        Some(session_event) => self.driver.receive(session_event)
        None => self.completion_result()
      }
      self.transport.abandon_all_sends()
      self.transport.abandon_datagrams()
      result
    }
    _ =>
      match session_event_from_transport_event(event) {
        Some(session_event) => self.driver.receive(session_event)
        None => self.completion_result()
      }
  }
}

///|
/// Application-facing native QUIC session facade.
///
/// It owns a `QuicSessionPump` and exposes the same application API as the
/// browser facade (`operations`, notices, opened streams, clock/deadline, and
/// failure/backpressure state). Plumbing entry points (`receive`,
/// `complete_send`, `complete_datagram`, `committed`) stay on
/// `QuicSessionPump`; applications drive the event loop with typed `Event`
/// values and `handle_transport_event`.
struct QuicSessionDriver[T] {
  pump : QuicSessionPump[T]
}

///|
/// Create a facade with the given driver limits. `driver_config` defaults to
/// `SessionDriverConfig::default()`. `clock` defaults to the platform
/// monotonic clock (`monotonic_now_ms()`) and is shared with the session
/// through the driver's single monotonic clock.
pub fn[T] QuicSessionDriver::new(
  connection : T,
  session : @session.Session,
  driver_config~ : @driver.SessionDriverConfig = @driver.SessionDriverConfig::default(),
  clock~ : () -> UInt64 = fn() { monotonic_now_ms() },
) -> QuicSessionDriver[T] {
  { pump: QuicSessionPump::new(connection, session, driver_config~, clock~), }
}

///|
/// Return a driver-owned handle for running session operations.
pub fn[T : ConnectionOps] QuicSessionDriver::operations(
  self : QuicSessionDriver[T],
) -> @driver.SessionOperations {
  self.pump.operations()
}

///|
/// Retry temporarily refused actions after transport progress.
pub fn[T : ConnectionOps] QuicSessionDriver::pump(
  self : QuicSessionDriver[T],
) -> Unit {
  self.pump.pump()
}

///|
/// Set the shared monotonic time explicitly for the next driver boundary.
pub fn[T] QuicSessionDriver::set_now_ms(
  self : QuicSessionDriver[T],
  now_ms : UInt64,
) -> Unit {
  self.pump.set_now_ms(now_ms)
}

///|
/// Advance the shared monotonic clock, expire timed session state, and pump
/// pending actions.
pub fn[T : ConnectionOps] QuicSessionDriver::tick(
  self : QuicSessionDriver[T],
) -> Unit {
  self.pump.tick()
}

///|
/// Earliest absolute deadline in the shared monotonic clock domain, or None
/// when the driver has failed or has no pending deadlines.
pub fn[T] QuicSessionDriver::next_deadline_ms(
  self : QuicSessionDriver[T],
) -> UInt64? {
  self.pump.next_deadline_ms()
}

///|
/// Drain session notices produced since the last call.
pub fn[T : ConnectionOps] QuicSessionDriver::take_notices(
  self : QuicSessionDriver[T],
) -> Array[@session.SessionNotice] {
  self.pump.take_notices()
}

///|
/// Drain streams opened since the last call.
pub fn[T] QuicSessionDriver::take_opened_streams(
  self : QuicSessionDriver[T],
) -> Array[(@session.StreamPurpose, @session.StreamId)] {
  self.pump.take_opened_streams()
}

///|
/// The reason the driver entered its terminal failure state, if any.
pub fn[T] QuicSessionDriver::failure(
  self : QuicSessionDriver[T],
) -> @driver.SessionDriverFailureReason? {
  self.pump.failure()
}

///|
/// Whether the driver has entered its terminal failure state.
pub fn[T] QuicSessionDriver::failed(self : QuicSessionDriver[T]) -> Bool {
  self.pump.failed()
}

///|
/// Whether a send accepted for this stream has not completed yet.
pub fn[T] QuicSessionDriver::has_pending_sends(
  self : QuicSessionDriver[T],
  stream : @session.StreamId,
) -> Bool {
  self.pump.has_pending_sends(stream)
}

///|
/// Whether the driver is holding session output that does not fit its bounded
/// queues. Stop producing new session operations until draining clears this;
/// transport events may still be fed unless `input_backpressured` is true.
pub fn[T] QuicSessionDriver::backpressured(self : QuicSessionDriver[T]) -> Bool {
  self.pump.backpressured()
}

///|
/// Whether the driver needs the caller to drain session notices before it can
/// consume more transport events. Only this condition stops event delivery.
pub fn[T] QuicSessionDriver::input_backpressured(
  self : QuicSessionDriver[T],
) -> Bool {
  self.pump.input_backpressured()
}

///|
/// Whether the driver or its session has reached a terminal closed state.
pub fn[T] QuicSessionDriver::is_closed(self : QuicSessionDriver[T]) -> Bool {
  self.pump.is_closed()
}

///|
/// Translate and deliver one typed transport event. Returns `Backpressure` when
/// session notices need draining: stop feeding events, drain notices and
/// opened streams, pump, and then resume. Output-side backpressure alone does
/// not stop event delivery.
pub fn[T : ConnectionOps] QuicSessionDriver::handle_transport_event(
  self : QuicSessionDriver[T],
  event : Event,
) -> @driver.DriverReceiveResult {
  self.pump.handle_transport_event(event)
}

///|
/// Deliver one typed transport event and resolve input-side backpressure by
/// draining notices and opened streams through the supplied callbacks and
/// pumping until the driver can accept events again. This is the native counterpart of the
/// browser facade's event loop helper: applications that do not need the
/// low-level pump can keep their event loop to "next connection event ->
/// deliver".
pub fn[T : ConnectionOps] QuicSessionDriver::deliver_transport_event(
  self : QuicSessionDriver[T],
  event : Event,
  on_notice : (@session.SessionNotice) -> Unit,
  on_opened : (@session.StreamPurpose, @session.StreamId) -> Unit,
) -> @driver.DriverReceiveResult {
  match self.pump.handle_transport_event(event) {
    Backpressure => {
      let mut progress = true
      while progress && self.pump.input_backpressured() {
        progress = false
        let notices = self.pump.take_notices()
        if !notices.is_empty() {
          progress = true
        }
        for notice in notices {
          on_notice(notice)
        }
        let opened = self.pump.take_opened_streams()
        if !opened.is_empty() {
          progress = true
        }
        for entry in opened {
          on_opened(entry.0, entry.1)
        }
        self.pump.pump()
      }
      // Input backpressure clears as soon as the session's pending notices fit
      // in the driver queue. Drain what is already queued so the caller sees
      // every notice produced while the event was consumed.
      for notice in self.pump.take_notices() {
        on_notice(notice)
      }
      for entry in self.pump.take_opened_streams() {
        on_opened(entry.0, entry.1)
      }
      if self.pump.failed() {
        DriverFailed
      } else if self.pump.is_closed() {
        Closed
      } else if self.pump.input_backpressured() {
        Backpressure
      } else {
        Accepted
      }
    }
    result => result
  }
}
