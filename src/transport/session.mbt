///|
/// Native QUIC `SessionTransport` backed by a MsQuic `Connection`.
///
/// Stream opens complete synchronously. Stream sends are tracked per stream and
/// datagram sends per transport-assigned datagram send ID until the caller
/// forwards the matching `Connection` completion event through `complete_send` or
/// `complete_datagram`.
struct QuicSessionTransport {
  connection : Connection
  send_waiters : Map[
    @session.StreamId,
    Array[(@driver.TransportWriteOutcome) -> Unit],
  ]
  mut datagram_waiters : Map[Int64, (@driver.TransportWriteOutcome) -> Unit]
}

///|
/// Completion events for the wrapped connection must be forwarded through
/// `complete_send` / `complete_datagram` until they reach a final state.
pub fn QuicSessionTransport::new(
  connection : Connection,
) -> QuicSessionTransport {
  { connection, send_waiters: Map([]), datagram_waiters: Map([]), }
}

///|
fn transport_failure_from_error(
  error : TransportError,
) -> @session.TransportFailure {
  match error {
    ConnectionClosed | ServerClosed => Closed
    SendQueueFull | DatagramSendQueueFull => Unavailable
    SendTooLarge(_, _) | DatagramTooLarge(_, _) => Internal
    DatagramSendUnavailable | DatagramSendAllocationFailed => Unavailable
    DatagramSendFailed(status) => Backend(status.to_int64())
    TransportError(_) => Unavailable
  }
}

///|
impl @driver.SessionTransport for QuicSessionTransport with fn open_stream(
  self,
  direction,
  _purpose,
  on_done,
) {
  // The local stream table is bounded. Exhaustion is a temporary backpressure
  // condition until peer or local streams close, not a fatal connection error.
  let has_capacity = self.connection.has_stream_capacity() catch {
    error => return Fatal(transport_failure_from_error(error))
  }
  if !has_capacity {
    return Retry
  }
  let opened = try {
    match direction {
      Unidirectional => self.connection.open_uni()
      Bidirectional => self.connection.open_bidi()
    }
  } catch {
    error => return Fatal(transport_failure_from_error(error))
  }
  // Native stream opens complete synchronously. The callback runs before
  // open_stream returns, so the driver releases its in-flight open slot here
  // rather than counting the open until a later pump.
  on_done(Opened(StreamId(opened)))
  Accepted
}

///|
impl @driver.SessionTransport for QuicSessionTransport with fn send(
  self,
  stream,
  bytes,
  fin,
  on_done,
) {
  let accepted = try {
    self.connection.send(stream.to_int64(), bytes, fin~)
    true
  } catch {
    SendQueueFull => false
    error => return Fatal(transport_failure_from_error(error))
  }
  if !accepted {
    return Retry
  }
  let waiters = self.send_waiters.get_or_init(stream, fn() { [] })
  waiters.push(on_done)
  Accepted
}

///|
impl @driver.SessionTransport for QuicSessionTransport with fn send_datagram(
  self,
  bytes,
  on_done,
) {
  // Completion events identify datagrams by the ID returned from send, and
  // QUIC may acknowledge or discard them out of send order. Key waiters by ID
  // rather than assuming FIFO completion.
  let id = self.connection.send_datagram(bytes) catch {
    DatagramSendQueueFull => return Retry
    error => return Fatal(transport_failure_from_error(error))
  }
  self.datagram_waiters[id] = on_done
  Accepted
}

///|
impl @driver.SessionTransport for QuicSessionTransport with fn abort_send(
  self,
  stream,
  code,
) -> Unit {
  // The session already closed this stream, so late SendComplete events are
  // ignored. Release the in-flight slots without producing session events.
  self.abandon_send(stream)
  self.connection.abort_send(stream.to_int64(), code.reinterpret_as_int64()) catch {
    _ => ()
  }
}

///|
impl @driver.SessionTransport for QuicSessionTransport with fn stop_receiving(
  self,
  stream,
  code,
) -> Unit {
  self.connection.stop_receiving(stream.to_int64(), code.reinterpret_as_int64()) catch {
    _ => ()
  }
}

///|
impl @driver.SessionTransport for QuicSessionTransport with fn close_connection(
  self,
  code,
  _reason,
) -> Unit {
  self.connection.close(error_code=code.reinterpret_as_int64())
  // Shutdown stops MsQuic from delivering further datagram state events.
  // Release any still-pending callbacks after the native connection is closed.
  self.abandon_datagrams()
}

///|
/// Complete the oldest pending stream send for `stream`.
pub fn QuicSessionTransport::complete_send(
  self : QuicSessionTransport,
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
pub fn QuicSessionTransport::complete_datagram(
  self : QuicSessionTransport,
  id : Int64,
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
fn QuicSessionTransport::abandon_datagrams(self : QuicSessionTransport) -> Unit {
  let waiters = self.datagram_waiters
  self.datagram_waiters = Map([])
  for _, waiter in waiters {
    waiter(Abandoned)
  }
}

///|
fn QuicSessionTransport::abandon_send(
  self : QuicSessionTransport,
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
      Some(
        InboundStreamStarted(
          StreamId(stream),
          connection_stream_direction(direction),
        ),
      )
    Data(stream, bytes) => Some(StreamData(StreamId(stream), bytes))
    Datagram(bytes) => Some(DatagramReceived(bytes))
    DatagramStateChanged(capability) =>
      Some(
        DatagramSendCapabilityChanged(
          enabled=capability.enabled,
          max_length=capability.max_length,
        ),
      )
    StreamFinished(stream) => Some(InboundStreamFinished(StreamId(stream)))
    StreamReset(stream, code) =>
      Some(StreamReset(StreamId(stream), code.reinterpret_as_uint64()))
    SendStopped(stream, code) =>
      Some(SendStopped(StreamId(stream), code.reinterpret_as_uint64()))
    Closed(code) => Some(PeerClosed(code.reinterpret_as_uint64()))
    TransportClosed(status) => Some(TransportFailed(Backend(status.to_int64())))
    QueueOverflow => Some(TransportFailed(QueueOverflow))
    Connected
    | DatagramSendStateChanged(_, _)
    | StreamClosed(_)
    | SendComplete(_, _)
    | StreamDataCommitted(_)
    | Timeout => None
  }
}

///|
/// Native QUIC session facade that owns a `SessionDriver` and its
/// `QuicSessionTransport`.
///
/// The facade configures stream delivery as committed with abort after FIN,
/// installs one monotonic clock shared with the session, and translates raw
/// `Connection` events into session events and transport completion callbacks.
struct QuicSessionDriver {
  transport : QuicSessionTransport
  driver : @driver.SessionDriver[QuicSessionTransport]
}

///|
/// The driver uses the shared `SessionDriverConfig::default()` limits. `clock`
/// defaults to the platform monotonic clock (`monotonic_now_ms()`) and is
/// shared with the session through the driver's single monotonic clock.
pub fn QuicSessionDriver::new(
  connection : Connection,
  session : @session.Session,
  clock~ : () -> UInt64 = fn() { monotonic_now_ms() },
) -> QuicSessionDriver {
  session.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  let transport = QuicSessionTransport::new(connection)
  let driver = @driver.SessionDriver::new(
    transport,
    session,
    @driver.SessionDriverConfig::default(),
  )
  driver.set_clock(clock)
  { transport, driver, }
}

///|
/// Return a driver-owned handle for running session operations. Operations
/// share the driver clock, drain session notices, and route emitted actions
/// through the driver's bounded pending queue and pump.
pub fn QuicSessionDriver::operations(
  self : QuicSessionDriver,
) -> @driver.SessionOperations {
  self.driver.operations()
}

///|
/// Retry temporarily refused actions after transport progress.
pub fn QuicSessionDriver::pump(self : QuicSessionDriver) -> Unit {
  self.driver.pump()
}

///|
/// Set the shared monotonic time explicitly for the next driver boundary.
pub fn QuicSessionDriver::set_now_ms(
  self : QuicSessionDriver,
  now_ms : UInt64,
) -> Unit {
  self.driver.set_now_ms(now_ms)
}

///|
/// Advance the shared monotonic clock, expire timed session state, and pump
/// pending actions.
pub fn QuicSessionDriver::tick(self : QuicSessionDriver) -> Unit {
  self.driver.tick()
}

///|
/// Earliest absolute deadline in the shared monotonic clock domain, or None
/// when the driver has failed or has no pending deadlines.
pub fn QuicSessionDriver::next_deadline_ms(self : QuicSessionDriver) -> UInt64? {
  self.driver.next_deadline_ms()
}

///|
/// Drain session notices produced since the last call.
pub fn QuicSessionDriver::take_notices(
  self : QuicSessionDriver,
) -> Array[@session.SessionNotice] {
  self.driver.take_notices()
}

///|
/// Drain streams opened since the last call.
pub fn QuicSessionDriver::take_opened_streams(
  self : QuicSessionDriver,
) -> Array[(@session.StreamPurpose, @session.StreamId)] {
  self.driver.take_opened_streams()
}

///|
/// The reason the driver entered its terminal failure state, if any.
pub fn QuicSessionDriver::failure(
  self : QuicSessionDriver,
) -> @driver.SessionDriverFailureReason? {
  self.driver.failure()
}

///|
/// Whether the driver has entered its terminal failure state.
pub fn QuicSessionDriver::failed(self : QuicSessionDriver) -> Bool {
  self.driver.failed()
}

///|
/// Whether a send accepted for this stream has not completed yet.
pub fn QuicSessionDriver::has_pending_sends(
  self : QuicSessionDriver,
  stream : @session.StreamId,
) -> Bool {
  self.driver.has_pending_sends(stream)
}

///|
/// Feed a session-level event directly to the driver.
pub fn QuicSessionDriver::receive(
  self : QuicSessionDriver,
  event : @session.SessionEvent,
) -> Unit {
  self.driver.receive(event)
}

///|
/// Complete the oldest pending stream send with a `SendComplete` event.
pub fn QuicSessionDriver::complete_send(
  self : QuicSessionDriver,
  stream : @session.StreamId,
  canceled : Bool,
) -> Unit {
  self.transport.complete_send(stream, canceled)
}

///|
/// Complete the pending datagram send `id` from its transport state.
pub fn QuicSessionDriver::complete_datagram(
  self : QuicSessionDriver,
  id : Int64,
  state : DatagramSendState,
) -> Unit {
  self.transport.complete_datagram(id, state)
}

///|
/// Report that the peer committed all data and FIN for `stream`.
pub fn QuicSessionDriver::committed(
  self : QuicSessionDriver,
  stream : @session.StreamId,
) -> Unit {
  self.driver.receive(StreamDataCommitted(stream))
}

///|
/// Translate and deliver one raw transport event.
///
/// `SendComplete` and final `DatagramSendStateChanged` events complete the
/// matching pending transport operation, `StreamDataCommitted` reports stream
/// commitment, `Timeout` ticks the driver clock, and terminal transport events
/// become session events.
pub fn QuicSessionDriver::handle_transport_event(
  self : QuicSessionDriver,
  event : Event,
) -> Unit {
  match event {
    Connected | StreamClosed(_) => ()
    DatagramSendStateChanged(id, state) =>
      self.transport.complete_datagram(id, state)
    SendComplete(stream, canceled) =>
      self.transport.complete_send(StreamId(stream), canceled)
    StreamDataCommitted(stream) =>
      self.driver.receive(StreamDataCommitted(StreamId(stream)))
    Timeout => self.driver.tick()
    Closed(_) | TransportClosed(_) | QueueOverflow => {
      // Terminal transport events stop further completion events. Deliver the
      // terminal session state first, then release remaining datagram waiters
      // so driver in-flight slots are not stranded.
      match session_event_from_transport_event(event) {
        Some(session_event) => self.driver.receive(session_event)
        None => ()
      }
      self.transport.abandon_datagrams()
    }
    _ =>
      match session_event_from_transport_event(event) {
        Some(session_event) => self.driver.receive(session_event)
        None => ()
      }
  }
}
