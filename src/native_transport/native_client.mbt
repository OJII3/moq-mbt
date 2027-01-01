///|
#warnings("-missing_doc")
pub(open) trait NativeConnectionOps: ConnectionOps {
  /// Block for the next transport event, or return `Timeout`.
  fn next_event(Self, Int32) -> Event raise TransportError
  /// The MoQ version offered before negotiation.
  fn offered_version(Self) -> @protocol.Version
  /// The ALPN selected by TLS, or `None` before the handshake completes.
  fn negotiated_alpn(Self) -> Bytes? raise TransportError
  /// The MoQ version selected by negotiation, or `None` before negotiation
  /// completes or when the negotiated protocol is unsupported. Raw QUIC derives
  /// it from the TLS ALPN; WebTransport derives it from `WT-Protocol`.
  fn negotiated_version(Self) -> @protocol.Version? raise TransportError
  fn datagram_send_capability(Self) -> DatagramSendCapability raise TransportError
  /// Close the connection, waiting at most two transport close timeouts
  /// (normal shutdown, then forced shutdown).
  fn close_connection_now(Self, Int64) -> Unit
}

///|
pub impl NativeConnectionOps for Connection with fn next_event(self, timeout_ms) {
  self.next_event(timeout_ms)
}

///|
pub impl NativeConnectionOps for Connection with fn offered_version(self) {
  self.offered_version()
}

///|
pub impl NativeConnectionOps for Connection with fn negotiated_alpn(self) {
  self.negotiated_alpn()
}

///|
pub impl NativeConnectionOps for Connection with fn negotiated_version(self) {
  self.negotiated_version()
}

///|
pub impl NativeConnectionOps for Connection with fn datagram_send_capability(
  self,
) {
  self.datagram_send_capability()
}

///|
pub impl NativeConnectionOps for Connection with fn close_connection_now(
  self,
  code,
) {
  self.close(error_code=code)
}

///|
/// Why `NativeClient::connect` or `NativeClient::from_connection` could not
/// produce a ready native client, or why pumping it failed.
#derive(Debug)
#non_exhaustive
pub(all) enum NativeClientError {
  /// The QUIC connection failed while connecting or pumping events.
  Connection(TransportError)
  /// The TLS handshake selected an ALPN this build does not implement.
  UnsupportedAlpn(String)
  /// The local SETUP options were rejected by the session.
  InvalidSetup(@session.SessionError)
  /// Starting the server-side session operations failed.
  Start(@driver.SessionOperationError)
  /// The driver entered its terminal failure state.
  DriverFailed(@driver.SessionDriverFailureReason)
  /// The session ended before the operation completed.
  SessionEnded(@session.SessionEnd)
  /// The peer closed the connection.
  PeerClosed(Int64)
  /// No handshake or notice arrived before the timeout.
  Timeout
}

///|
pub extend NativeClientError with @moonbitlang/core/debug.Debug::{to_repr}

///|
#warnings("-missing_doc")
pub fn NativeClientError::message(self : NativeClientError) -> String {
  match self {
    Connection(error) => "QUIC connection failed: \{(error.to_repr())}"
    UnsupportedAlpn(alpn) =>
      "transport negotiated an unsupported MoQ ALPN: \{alpn}"
    InvalidSetup(error) => "invalid client setup: \{error.message()}"
    Start(error) => "could not start the session: \{error.message()}"
    DriverFailed(reason) => "session driver failed: \{(reason.to_repr())}"
    SessionEnded(end) => "session ended: \{(end.to_repr())}"
    PeerClosed(code) => "connection closed by the peer (code \{code})"
    Timeout => "timed out waiting for the MoQ SETUP handshake"
  }
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum NativeClientWait[T] {
  /// The requested notice or opened stream is available.
  Value(T)
  /// The requested timeout expired, or input backpressure prevented progress
  /// until the caller drains notices and retries.
  Timeout
  /// The session ended and no further item will be produced.
  Ended
}

///|
struct NativeClient[C] {
  connection : C
  driver : QuicSessionDriver[C]
  version : @protocol.Version
  notices : @deque.Deque[@session.SessionNotice]
  opened : @deque.Deque[(@session.StreamPurpose, @session.StreamId)]
  clock : () -> UInt64
  mut close_code : Int64?
}

///|
/// Maximum blocking slice for one handshake wait, so a clock that advances
/// between calls can still observe the deadline without a busy loop.
let native_client_handshake_slice_ms : Int32 = 100

///|
/// Connect to a native MoQ endpoint, negotiate the version from the ALPN, and
/// wait until the peer's SETUP has been received. `setup` is the local client
/// SETUP.
///
/// `trust` selects how the server certificate is verified. `version` is the
/// MoQ version offered in TLS ALPN and passed to `Connection::connect_with_trust`.
/// `handshake_timeout_ms` defaults to `transport_config.handshake_timeout_ms`.
pub fn NativeClient::connect(
  host : String,
  port : Int32,
  setup : @protocol.Setup,
  trust~ : Trust = System,
  version~ : @protocol.Version = Draft22,
  transport_config~ : TransportConfig = TransportConfig::default(),
  session_config~ : @session.SessionConfig = @session.SessionConfig::default(),
  driver_config~ : @driver.SessionDriverConfig = @driver.SessionDriverConfig::default(),
  handshake_timeout_ms~ : UInt64? = None,
  clock~ : () -> UInt64 = fn() { monotonic_now_ms() },
) -> Result[NativeClient[Connection], NativeClientError] {
  let connection = Connection::connect_with_trust(
    host,
    port,
    trust~,
    config=transport_config,
    version~,
  ) catch {
    error => return Err(Connection(error))
  }
  let handshake_timeout = match handshake_timeout_ms {
    Some(value) => value
    None => transport_config.handshake_timeout_ms.to_uint64()
  }
  NativeClient::from_connection(
    connection,
    setup,
    session_config~,
    driver_config~,
    handshake_timeout_ms=handshake_timeout,
    clock~,
  )
}

///|
/// Build a facade around an already-created connection. The connection must
/// not have been accepted or connected into a session yet. The facade waits
/// for the TLS handshake, selects the session version from the negotiated
/// ALPN, starts the session, and waits for the peer SETUP.
pub fn[C : NativeConnectionOps] NativeClient::from_connection(
  connection : C,
  setup : @protocol.Setup,
  session_config~ : @session.SessionConfig = @session.SessionConfig::default(),
  driver_config~ : @driver.SessionDriverConfig = @driver.SessionDriverConfig::default(),
  handshake_timeout_ms~ : UInt64 = TransportConfig::default().handshake_timeout_ms.to_uint64(),
  clock~ : () -> UInt64 = fn() { monotonic_now_ms() },
) -> Result[NativeClient[C], NativeClientError] {
  let deadline = clock() + handshake_timeout_ms
  let mut connected = false
  while !connected {
    if clock() >= deadline {
      connection.close_connection_now(0)
      return Err(Timeout)
    }
    let event = connection.next_event(native_client_handshake_slice_ms) catch {
      error => {
        connection.close_connection_now(0)
        return Err(Connection(error))
      }
    }
    match event {
      Connected => connected = true
      PeerClosed(code) => {
        connection.close_connection_now(0)
        return Err(PeerClosed(code))
      }
      TransportClosed(status) => {
        connection.close_connection_now(0)
        return Err(
          Connection(TransportError("QUIC transport failed (status \{status})")),
        )
      }
      AllocationFailed => {
        connection.close_connection_now(0)
        return Err(Connection(TransportError("transport allocation failed")))
      }
      _ => ()
    }
  }
  let negotiated_version : @protocol.Version? = connection.negotiated_version() catch {
    error => {
      connection.close_connection_now(0)
      return Err(Connection(error))
    }
  }
  let version = match negotiated_version {
    Some(value) => value
    None => {
      let negotiated : Bytes? = connection.negotiated_alpn() catch {
        error => {
          connection.close_connection_now(0)
          return Err(Connection(error))
        }
      }
      connection.close_connection_now(0)
      return match negotiated {
        Some(alpn) => Err(UnsupportedAlpn(@utf8.decode_lossy(alpn)))
        None =>
          Err(
            Connection(
              TransportError("transport did not report a negotiated ALPN"),
            ),
          )
      }
    }
  }
  let session = match
    @session.Session::new(Client, version, setup, config=session_config) {
    Ok(value) => value
    Err(error) => {
      connection.close_connection_now(0)
      return Err(InvalidSetup(error))
    }
  }
  let driver = QuicSessionDriver::new(
    connection,
    session,
    driver_config~,
    clock~,
  )
  let capability = connection.datagram_send_capability() catch {
    error => {
      connection.close_connection_now(0)
      return Err(Connection(error))
    }
  }
  ignore(
    driver.handle_transport_event(
      DatagramSendCapabilityChanged({
        enabled: capability.enabled,
        max_length: capability.max_length,
      }),
    ),
  )
  let operations = driver.operations()
  match operations.start() {
    Ok(_) => ()
    Err(error) => {
      connection.close_connection_now(0)
      return Err(Start(error))
    }
  }
  let client = NativeClient::{
    connection,
    driver,
    version,
    notices: @deque.from_array([]),
    opened: @deque.from_array([]),
    clock,
    close_code: None,
  }
  client.drain_driver()
  let early : Array[@session.SessionNotice] = []
  let mut handshake_complete = false
  while !handshake_complete {
    let now = clock()
    if now >= deadline {
      client.close()
      return Err(Timeout)
    }
    let remaining = deadline - now
    let wait : Int32 = if remaining >
      native_client_handshake_slice_ms.to_uint64() {
      native_client_handshake_slice_ms
    } else {
      remaining.to_int()
    }
    match client.next_notice(timeout_ms=wait) {
      Ok(Value(notice)) =>
        match notice {
          Control(HandshakeCompleteNotice(_)) => handshake_complete = true
          Lifecycle(SessionEndedNotice(end)) => {
            client.close()
            return Err(SessionEnded(end))
          }
          _ => early.push(notice)
        }
      Ok(Timeout) => ()
      Ok(Ended) => {
        client.close()
        let code = match client.close_code {
          Some(value) => value
          None => 0L
        }
        return Err(PeerClosed(code))
      }
      Err(error) => {
        client.close()
        return Err(error)
      }
    }
  }
  for index in 0..<early.length() {
    client.notices.push_front(early[early.length() - 1 - index])
  }
  Ok(client)
}

///|
/// The MoQ version selected for this session from the transport negotiation.
pub fn[C] NativeClient::version(self : NativeClient[C]) -> @protocol.Version {
  self.version
}

///|
#warnings("-missing_doc")
pub fn[C : NativeConnectionOps] NativeClient::operations(
  self : NativeClient[C],
) -> @driver.SessionOperations {
  self.driver.operations()
}

///|
/// Earliest driver deadline in the shared monotonic clock, if any.
pub fn[C] NativeClient::next_deadline_ms(self : NativeClient[C]) -> UInt64? {
  self.driver.next_deadline_ms()
}

///|
/// Advance the shared clock and pump deadline-driven session work. New
/// notices and opened streams are queued for `next_notice` /
/// `next_opened_stream`.
pub fn[C : NativeConnectionOps] NativeClient::tick(
  self : NativeClient[C],
) -> Unit {
  self.driver.tick()
  self.drain_driver()
}

///|
/// Whether the driver is holding session output that does not fit its bounded
/// queues. Stop producing new session operations until it clears; blocking
/// `next_notice` / `next_opened_stream` calls drain it. Transport events are
/// still read while only output is staged.
pub fn[C] NativeClient::backpressured(self : NativeClient[C]) -> Bool {
  self.driver.backpressured()
}

///|
/// Whether the driver needs the caller to drain session notices before it can
/// consume more transport events. Only this condition stops event delivery;
/// output-side backpressure alone does not.
pub fn[C] NativeClient::input_backpressured(self : NativeClient[C]) -> Bool {
  self.driver.input_backpressured()
}

///|
#warnings("-missing_doc")
pub fn[C] NativeClient::is_closed(self : NativeClient[C]) -> Bool {
  self.driver.is_closed()
}

///|
#warnings("-missing_doc")
pub fn[C : NativeConnectionOps] NativeClient::close(
  self : NativeClient[C],
  error_code~ : Int64 = 0,
) -> Unit {
  self.driver.pump.begin_close(error_code~)
  self.connection.close_connection_now(error_code)
}

///|
/// Drain notices that are already available without waiting for transport
/// events.
pub fn[C : NativeConnectionOps] NativeClient::take_notices(
  self : NativeClient[C],
) -> Array[@session.SessionNotice] {
  self.drain_driver()
  let notices = self.notices.to_array()
  self.notices.clear()
  notices
}

///|
/// Drain opened streams that are already available without waiting for
/// transport events.
pub fn[C : NativeConnectionOps] NativeClient::take_opened_streams(
  self : NativeClient[C],
) -> Array[(@session.StreamPurpose, @session.StreamId)] {
  self.drain_driver()
  let opened = self.opened.to_array()
  self.opened.clear()
  opened
}

///|
/// Wait for the next session notice, pumping transport events and resolving
/// driver backpressure internally. `timeout_ms < 0` waits until an item
/// arrives or the session ends; `Timeout` means the deadline expired or input
/// backpressure prevented progress until the caller drains notices and
/// retries; `Ended` means the session ended.
/// While the driver needs notices drained the facade drains them and pumps but
/// does not read another transport event; with a non-negative timeout it
/// returns `Timeout` when no queued notice is available so the caller can
/// drain or call `tick` and retry. Output-side backpressure (staged actions)
/// does not stop event reading, so completion events can release in-flight
/// sends.
pub fn[C : NativeConnectionOps] NativeClient::next_notice(
  self : NativeClient[C],
  timeout_ms~ : Int32 = -1,
) -> Result[NativeClientWait[@session.SessionNotice], NativeClientError] {
  self.wait_for(timeout_ms, fn() { self.notices.pop_front() })
}

///|
/// Wait for the next stream opened by a session action; timeout and
/// backpressure semantics match `next_notice`.
pub fn[C : NativeConnectionOps] NativeClient::next_opened_stream(
  self : NativeClient[C],
  timeout_ms~ : Int32 = -1,
) -> Result[
  NativeClientWait[(@session.StreamPurpose, @session.StreamId)],
  NativeClientError,
] {
  self.wait_for(timeout_ms, fn() { self.opened.pop_front() })
}

///|
fn[C : NativeConnectionOps, T] NativeClient::wait_for(
  self : NativeClient[C],
  timeout_ms : Int32,
  pop : () -> T?,
) -> Result[NativeClientWait[T], NativeClientError] {
  let deadline : UInt64? = if timeout_ms < 0 {
    None
  } else {
    Some((self.clock)() + timeout_ms.to_uint64())
  }
  while true {
    self.drain_driver()
    match pop() {
      Some(value) => return Ok(Value(value))
      None => ()
    }
    if self.driver.failed() {
      return Err(DriverFailed(self.driver.failure().unwrap()))
    }
    if self.driver.is_closed() {
      return Ok(Ended)
    }
    let wait : Int32 = match deadline {
      None => -1
      Some(end) => {
        let now = (self.clock)()
        if now >= end {
          0
        } else {
          let remaining = end - now
          if remaining > 2147483647UL {
            2147483647
          } else {
            remaining.to_int()
          }
        }
      }
    }
    match self.pump_once(wait) {
      Ok(Progressed) => ()
      Ok(TimedOut | StillInputBackpressured) => return Ok(Timeout)
      Err(error) => return Err(error)
    }
  } nobreak {
    Err(Connection(TransportError("native client polling loop exited")))
  }
}

///|
fn[C : ConnectionOps] NativeClient::drain_driver(
  self : NativeClient[C],
) -> Unit {
  for notice in self.driver.take_notices() {
    self.notices.push_back(notice)
  }
  for opened in self.driver.take_opened_streams() {
    self.opened.push_back(opened)
  }
}

///|
priv enum PumpOnceOutcome {
  Progressed
  TimedOut
  StillInputBackpressured
}

///|
fn[C : NativeConnectionOps] NativeClient::pump_once(
  self : NativeClient[C],
  timeout_ms : Int32,
) -> Result[PumpOnceOutcome, NativeClientError] {
  if self.driver.input_backpressured() {
    self.driver.pump()
    self.drain_driver()
    if self.driver.failed() {
      return Err(DriverFailed(self.driver.failure().unwrap()))
    }
    if !self.notices.is_empty() || !self.opened.is_empty() {
      return Ok(Progressed)
    }
    if self.driver.input_backpressured() {
      return Ok(StillInputBackpressured)
    }
  }
  let event = self.connection.next_event(timeout_ms) catch {
    error => return Err(Connection(error))
  }
  match event {
    Timeout => Ok(TimedOut)
    PeerClosed(code) => {
      self.close_code = Some(code)
      let result = self.deliver_event(event)
      match result {
        Err(error) => Err(error)
        Ok(_) => Ok(Progressed)
      }
    }
    LocalClosed(code) => {
      self.close_code = Some(code)
      let result = self.deliver_event(event)
      match result {
        Err(error) => Err(error)
        Ok(_) => Ok(Progressed)
      }
    }
    _ => {
      let result = self.deliver_event(event)
      match result {
        Err(error) => Err(error)
        Ok(_) => Ok(Progressed)
      }
    }
  }
}

///|
fn[C : ConnectionOps] NativeClient::deliver_event(
  self : NativeClient[C],
  event : Event,
) -> Result[Bool, NativeClientError] {
  let result = self.driver.deliver_transport_event(
    event,
    fn(notice) { self.notices.push_back(notice) },
    fn(purpose, stream) { self.opened.push_back((purpose, stream)) },
  )
  self.drain_driver()
  match result {
    DriverFailed =>
      match self.driver.failure() {
        Some(reason) => Err(DriverFailed(reason))
        None => Err(Connection(TransportError("driver failed")))
      }
    Accepted | Backpressure | Closed => Ok(true)
    @driver.DriverReceiveResult::.. =>
      Err(Connection(TransportError("unexpected driver receive result")))
  }
}

///|
pub extend NativeClientWait with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend NativeClientWait with Eq::{equal, not_equal}

///|
pub impl Show for NativeClientError with fn output(self, logger) {
  logger.write_string(self.message())
}
