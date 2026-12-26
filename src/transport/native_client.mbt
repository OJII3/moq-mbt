///|
/// Connection surface the native client facade needs. `ConnectionOps` covers
/// the primitive I/O boundary; this trait adds the event source, ALPN
/// negotiation result, and blocking close that only a real or fake connection
/// can provide.
pub(open) trait NativeConnectionOps: ConnectionOps {
  /// Block for the next transport event, or return `Timeout`.
  fn next_event(Self, Int32) -> Event raise TransportError
  /// The MoQ version offered before negotiation.
  fn offered_version(Self) -> @protocol.Version
  /// The ALPN selected by TLS, or `None` before the handshake completes.
  fn negotiated_alpn(Self) -> Bytes? raise TransportError
  /// Current datagram-send capability.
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
/// Why `NativeClient::open` or `NativeClient::from_connection` could not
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
  Closed(Int64)
  /// No handshake or notice arrived before the timeout.
  Timeout
}

///|
pub extend NativeClientError with @moonbitlang/core/debug.Debug::{to_repr}

///|
/// Return a user-facing description of the failure.
pub fn NativeClientError::message(self : NativeClientError) -> String {
  match self {
    Connection(error) => "QUIC connection failed: \{(error.to_repr())}"
    UnsupportedAlpn(alpn) =>
      "transport negotiated an unsupported MoQ ALPN: \{alpn}"
    InvalidSetup(error) => "invalid client setup: \{error.message()}"
    Start(error) => "could not start the session: \{error.message()}"
    DriverFailed(reason) => "session driver failed: \{(reason.to_repr())}"
    SessionEnded(end) => "session ended: \{(end.to_repr())}"
    Closed(code) => "connection closed by the peer (code \{code})"
    Timeout => "timed out waiting for the MoQ SETUP handshake"
  }
}

///|
/// Minimal application-facing native client facade.
///
/// It owns one native `Connection` and its `QuicSessionDriver`, selects the
/// session version from the ALPN negotiated by the transport, completes the
/// MoQ SETUP handshake, and pumps transport events, backpressure, notices, and
/// opened streams behind blocking `next_notice` / `next_opened_stream` calls.
/// Applications using this facade do not write a transport-event loop; the
/// lower-level `QuicSessionDriver` remains available when custom event
/// scheduling is needed.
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
/// Connect to a native MoQ endpoint, negotiate the version from the ALPN, and
/// wait until the peer's SETUP has been received. `setup` is the local client
/// SETUP; `transport_config`, `session_config`, and `driver_config` configure
/// the connection, session, and driver limits.
pub fn NativeClient::open(
  host : String,
  port : Int32,
  setup : @protocol.Setup,
  insecure~ : Bool = false,
  transport_config~ : TransportConfig = TransportConfig::default(),
  session_config~ : @session.SessionConfig = @session.SessionConfig::default(),
  driver_config~ : @driver.SessionDriverConfig = @driver.SessionDriverConfig::default(),
  handshake_timeout_ms~ : UInt64 = 10000UL,
  clock~ : () -> UInt64 = fn() { monotonic_now_ms() },
) -> Result[NativeClient[Connection], NativeClientError] {
  let connection = Connection::connect(
    host,
    port,
    insecure~,
    config=transport_config,
  ) catch {
    error => return Err(Connection(error))
  }
  NativeClient::from_connection(
    connection,
    setup,
    session_config~,
    driver_config~,
    handshake_timeout_ms~,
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
  handshake_timeout_ms~ : UInt64 = 10000UL,
  clock~ : () -> UInt64 = fn() { monotonic_now_ms() },
) -> Result[NativeClient[C], NativeClientError] {
  let deadline = clock() + handshake_timeout_ms
  // Wait for Connected so the TLS handshake has selected an ALPN. The session
  // cannot be created before its version is known.
  let mut connected = false
  while !connected {
    if clock() >= deadline {
      connection.close_connection_now(0)
      return Err(Timeout)
    }
    let event = connection.next_event(100) catch {
      error => {
        connection.close_connection_now(0)
        return Err(Connection(error))
      }
    }
    match event {
      Connected => connected = true
      Closed(code) => {
        connection.close_connection_now(0)
        return Err(Closed(code))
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
  let negotiated : Bytes? = connection.negotiated_alpn() catch {
    error => {
      connection.close_connection_now(0)
      return Err(Connection(error))
    }
  }
  let version = match negotiated {
    Some(alpn) =>
      match @protocol.version_from_alpn_bytes(alpn) {
        Some(value) => value
        None => {
          connection.close_connection_now(0)
          return Err(UnsupportedAlpn(@utf8.decode_lossy(alpn)))
        }
      }
    None => connection.offered_version()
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
      DatagramStateChanged({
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
  // Wait for the peer SETUP. Notices that arrived before it are preserved in
  // order for the caller.
  let early : Array[@session.SessionNotice] = []
  let mut handshake_complete = false
  while !handshake_complete {
    let now = clock()
    if now >= deadline {
      client.close()
      return Err(Timeout)
    }
    let remaining = deadline - now
    let wait : Int32 = if remaining > 100UL { 100 } else { remaining.to_int() }
    match client.next_notice(timeout_ms=wait) {
      Ok(Some(notice)) =>
        match notice {
          Control(HandshakeCompleteNotice(_)) => handshake_complete = true
          Lifecycle(SessionEndedNotice(end)) => {
            client.close()
            return Err(SessionEnded(end))
          }
          _ => early.push(notice)
        }
      Ok(None) =>
        if client.driver.failed() {
          client.close()
          return Err(DriverFailed(client.driver.failure().unwrap()))
        } else if client.driver.is_closed() && client.notices.is_empty() {
          client.close()
          let code = match client.close_code {
            Some(value) => value
            None => 0L
          }
          return Err(Closed(code))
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
/// Return a driver-owned handle for publish, subscribe, and other operations.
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
/// Whether the session or driver has reached a terminal state.
pub fn[C] NativeClient::is_closed(self : NativeClient[C]) -> Bool {
  self.driver.is_closed()
}

///|
/// Close the connection and release its transport resources.
pub fn[C : NativeConnectionOps] NativeClient::close(
  self : NativeClient[C],
  error_code~ : Int64 = 0,
) -> Unit {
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
/// driver backpressure internally. `timeout_ms < 0` waits indefinitely;
/// `Ok(None)` means the timeout expired or the session ended.
/// While the driver needs notices drained the facade drains them and pumps but
/// does not read another transport event; with a non-negative timeout it
/// returns `Ok(None)` when no queued notice is available so the caller can
/// drain or call `tick` and retry, and without a timeout it keeps waiting.
/// Output-side backpressure (staged actions) does not stop event reading, so
/// completion events can release in-flight sends.
pub fn[C : NativeConnectionOps] NativeClient::next_notice(
  self : NativeClient[C],
  timeout_ms~ : Int32 = -1,
) -> Result[@session.SessionNotice?, NativeClientError] {
  let deadline : UInt64? = if timeout_ms < 0 {
    None
  } else {
    Some((self.clock)() + timeout_ms.to_uint64())
  }
  while true {
    self.drain_driver()
    match self.notices.pop_front() {
      Some(notice) => return Ok(Some(notice))
      None => ()
    }
    if self.driver.failed() {
      return Err(DriverFailed(self.driver.failure().unwrap()))
    }
    if self.driver.is_closed() {
      return Ok(None)
    }
    let wait : Int32 = match deadline {
      None => -1
      Some(end) => {
        let now = (self.clock)()
        if now >= end {
          return Ok(None)
        }
        let remaining = end - now
        if remaining > 2147483647UL {
          2147483647
        } else {
          remaining.to_int()
        }
      }
    }
    match self.pump_once(wait) {
      Ok(true) => ()
      Ok(false) =>
        if timeout_ms >= 0 {
          return Ok(None)
        } else {
          native_sleep_ms(1)
        }
      Err(error) => return Err(error)
    }
  } nobreak {
    Err(Connection(TransportError("native client polling loop exited")))
  }
}

///|
/// Wait for the next stream opened by a session action, pumping transport
/// events internally. `timeout_ms < 0` waits indefinitely; `Ok(None)` means
/// the timeout expired or the session ended.
/// Like `next_notice`, it does not read a transport event while the driver
/// needs notices drained, but keeps reading events while only output is
/// staged.
pub fn[C : NativeConnectionOps] NativeClient::next_opened_stream(
  self : NativeClient[C],
  timeout_ms~ : Int32 = -1,
) -> Result[(@session.StreamPurpose, @session.StreamId)?, NativeClientError] {
  let deadline : UInt64? = if timeout_ms < 0 {
    None
  } else {
    Some((self.clock)() + timeout_ms.to_uint64())
  }
  while true {
    self.drain_driver()
    match self.opened.pop_front() {
      Some(stream) => return Ok(Some(stream))
      None => ()
    }
    if self.driver.failed() {
      return Err(DriverFailed(self.driver.failure().unwrap()))
    }
    if self.driver.is_closed() {
      return Ok(None)
    }
    let wait : Int32 = match deadline {
      None => -1
      Some(end) => {
        let now = (self.clock)()
        if now >= end {
          return Ok(None)
        }
        let remaining = end - now
        if remaining > 2147483647UL {
          2147483647
        } else {
          remaining.to_int()
        }
      }
    }
    match self.pump_once(wait) {
      Ok(true) => ()
      Ok(false) =>
        if timeout_ms >= 0 {
          return Ok(None)
        } else {
          native_sleep_ms(1)
        }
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
/// Read and deliver one transport event. Returns `Ok(false)` only on
/// `Timeout`, or while the driver needs notices drained and no further output
/// is available. While input backpressured this function drains notices and
/// opened streams and pumps, but does not read another transport event; once
/// the drain clears input backpressure it continues reading events in the
/// same call. Output-side backpressure alone does not block event reading.
fn[C : NativeConnectionOps] NativeClient::pump_once(
  self : NativeClient[C],
  timeout_ms : Int32,
) -> Result[Bool, NativeClientError] {
  if self.driver.input_backpressured() {
    self.driver.pump()
    self.drain_driver()
    if self.driver.failed() {
      return Err(DriverFailed(self.driver.failure().unwrap()))
    }
    if !self.notices.is_empty() || !self.opened.is_empty() {
      return Ok(true)
    }
    if self.driver.input_backpressured() {
      return Ok(false)
    }
  }
  let event = self.connection.next_event(timeout_ms) catch {
    error => return Err(Connection(error))
  }
  match event {
    Timeout => Ok(false)
    Closed(code) => {
      self.close_code = Some(code)
      let result = self.deliver_event(event)
      match result {
        Err(error) => Err(error)
        Ok(_) => Ok(true)
      }
    }
    _ => {
      let result = self.deliver_event(event)
      match result {
        Err(error) => Err(error)
        Ok(_) => Ok(true)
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
    @driver.DriverReceiveResult::.. => Ok(true)
  }
}

///|
pub impl Show for NativeClientError with fn output(self, logger) {
  logger.write_string(self.message())
}
