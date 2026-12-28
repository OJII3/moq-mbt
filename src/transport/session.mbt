///|
/// Pending completion callbacks for one wrapped connection. The connection's
/// close observer shares this object so waiters are abandoned even when the
/// connection is closed directly instead of through the transport.
priv struct QuicSessionWaiters {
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
struct QuicSessionTransport[T] {
  connection : T
  waiters : QuicSessionWaiters
}

///|
/// Completion events for the wrapped connection must be forwarded through
/// `complete_send` / `complete_datagram` until they reach a final state.
/// Closing the connection through any path abandons the remaining waiters.
pub fn[T : ConnectionOps] QuicSessionTransport::new(
  connection : T,
) -> QuicSessionTransport[T] {
  let waiters = QuicSessionWaiters::{
    send_waiters: Map([]),
    datagram_waiters: Map([]),
  }
  connection.on_close(fn() {
    abandon_all_sends(waiters)
    abandon_datagrams(waiters)
  })
  { connection, waiters, }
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
    error if is_stream_send_side_closed(error) => {
      on_done(Abandoned)
      return Accepted
    }
    error => return Fatal(transport_failure_from_error(error))
  }
  let waiters = self.waiters.send_waiters.get_or_init(stream, fn() { [] })
  waiters.push(on_done)
  Accepted
}

///|
impl[T : ConnectionOps] @driver.SessionTransport for QuicSessionTransport[T] with fn send_datagram(
  self,
  bytes,
  on_done,
) {
  let id = self.connection.send_datagram_bytes(bytes) catch {
    DatagramSendQueueFull => return Retry
    error => return Fatal(transport_failure_from_error(error))
  }
  self.waiters.datagram_waiters[id] = on_done
  Accepted
}

///|
impl[T : ConnectionOps] @driver.SessionTransport for QuicSessionTransport[T] with fn abort_send(
  self,
  stream,
  code,
) -> Unit {
  abandon_send(self.waiters, stream)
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
  // Connection shutdown stops MsQuic from delivering further completion
  // events, so pending sends and datagrams are abandoned immediately:
  // https://microsoft.github.io/msquic/msquicdocs/docs/api/ConnectionShutdown.html
  // The close observer installed in `new` also covers direct closes.
  abandon_all_sends(self.waiters)
  abandon_datagrams(self.waiters)
}

///|
/// Complete the oldest pending stream send for `stream`.
pub fn[T] QuicSessionTransport::complete_send(
  self : QuicSessionTransport[T],
  stream : @session.StreamId,
  canceled : Bool,
) -> Unit {
  match self.waiters.send_waiters.get(stream) {
    Some(waiters) if !waiters.is_empty() => {
      let callback = waiters.remove(0)
      if waiters.is_empty() {
        self.waiters.send_waiters.remove(stream)
      }
      callback(if canceled { WriteCanceled } else { Written })
    }
    _ => ()
  }
}

///|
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
      match self.waiters.datagram_waiters.get(id) {
        Some(callback) => {
          self.waiters.datagram_waiters.remove(id)
          callback(outcome)
        }
        None => ()
      }
    None => ()
  }
}

///|
fn abandon_datagrams(waiters : QuicSessionWaiters) -> Unit {
  let pending = waiters.datagram_waiters
  waiters.datagram_waiters = Map([])
  for _, waiter in pending {
    waiter(Abandoned)
  }
}

///|
fn abandon_send(
  waiters : QuicSessionWaiters,
  stream : @session.StreamId,
) -> Unit {
  match waiters.send_waiters.get(stream) {
    Some(pending) => {
      waiters.send_waiters.remove(stream)
      for waiter in pending {
        waiter(Abandoned)
      }
    }
    None => ()
  }
}

///|
fn abandon_all_sends(waiters : QuicSessionWaiters) -> Unit {
  let pending = waiters.send_waiters
  waiters.send_waiters = Map([])
  for _, stream_waiters in pending {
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
    | ShutdownComplete
    | Timeout => None
  }
}

///|
struct QuicSessionPump[T] {
  transport : QuicSessionTransport[T]
  driver : @driver.SessionDriver[QuicSessionTransport[T]]
}

///|
/// The clock is shared with the session through the driver's single monotonic
/// clock.
pub fn[T : ConnectionOps] QuicSessionPump::new(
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
#warnings("-missing_doc")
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
#warnings("-missing_doc")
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
  // Go through the transport so pending send and datagram waiters are
  // abandoned exactly like a driver-issued CloseConnection action.
  @driver.SessionTransport::close_connection(
    self.transport,
    error_code.reinterpret_as_uint64(),
    b"",
  )
}

///|
/// Advance a begun close and report whether the connection is fully released.
/// `timeout_ms` bounds the shutdown wait before the connection is force-closed.
pub fn[T : ConnectionOps] QuicSessionPump::poll_close(
  self : QuicSessionPump[T],
  now_ms : UInt64,
  timeout_ms : UInt64,
) -> Bool {
  let released = self.transport.connection.poll_close_connection(
    now_ms, timeout_ms,
  )
  if released {
    abandon_all_sends(self.transport.waiters)
    abandon_datagrams(self.transport.waiters)
  }
  released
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
#warnings("-missing_doc")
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
#warnings("-missing_doc")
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
#warnings("-missing_doc")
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
      abandon_send(self.transport.waiters, stream)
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
    Closed(_) | TransportClosed(_) | AllocationFailed | ShutdownComplete => {
      let result = match session_event_from_transport_event(event) {
        Some(session_event) => self.driver.receive(session_event)
        None => self.completion_result()
      }
      abandon_all_sends(self.transport.waiters)
      abandon_datagrams(self.transport.waiters)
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
struct QuicSessionDriver[T] {
  pump : QuicSessionPump[T]
}

///|
/// The clock is shared with the session through the driver's single monotonic
/// clock.
pub fn[T : ConnectionOps] QuicSessionDriver::new(
  connection : T,
  session : @session.Session,
  driver_config~ : @driver.SessionDriverConfig = @driver.SessionDriverConfig::default(),
  clock~ : () -> UInt64 = fn() { monotonic_now_ms() },
) -> QuicSessionDriver[T] {
  { pump: QuicSessionPump::new(connection, session, driver_config~, clock~), }
}

///|
#warnings("-missing_doc")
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
#warnings("-missing_doc")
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
#warnings("-missing_doc")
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
/// pumping until the driver can accept events again.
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
