///|
let closing_connection_poll_interval_ms : Int32 = 5

///|
priv trait RelayConnectionOps: @transport.ConnectionOps {
  /// Non-blocking: returns `Timeout` when no event is queued.
  fn next_event(Self) -> @transport.Event raise @transport.TransportError
  fn datagram_send_capability(Self) -> @transport.DatagramSendCapability raise @transport.TransportError
  /// The negotiated ALPN, or `None` until the connection is ready for MoQ
  /// (for `h3`, after the WebTransport session is established).
  fn negotiated_alpn(Self) -> Bytes? raise @transport.TransportError
  fn offered_version(Self) -> @protocol.Version
}

///|
priv struct RelayConnectionEntry[C] {
  connection : C
  driver : @transport.QuicSessionPump[C]
  version : @protocol.Version
}

///|
priv struct RelayPumpDriver[C] {
  pump : @transport.QuicSessionPump[C]
}

///|
impl[C : @transport.ConnectionOps] @relay_core.RelayConnectionDriver for RelayPumpDriver[
  C,
] with fn operations(self) {
  @transport.QuicSessionPump::operations(self.pump)
}

///|
impl[C : @transport.ConnectionOps] @relay_core.RelayConnectionDriver for RelayPumpDriver[
  C,
] with fn failed(self) {
  @transport.QuicSessionPump::failed(self.pump)
}

///|
impl[C : @transport.ConnectionOps] @relay_core.RelayConnectionDriver for RelayPumpDriver[
  C,
] with fn receive(self, event) {
  @transport.QuicSessionPump::receive(self.pump, event)
}

///|
impl[C : @transport.ConnectionOps] @relay_core.RelayConnectionDriver for RelayPumpDriver[
  C,
] with fn set_time(self, now_ms) {
  @transport.QuicSessionPump::set_now_ms(self.pump, now_ms)
}

///|
impl[C : @transport.ConnectionOps] @relay_core.RelayConnectionDriver for RelayPumpDriver[
  C,
] with fn tick(self) {
  @transport.QuicSessionPump::tick(self.pump)
}

///|
impl[C : @transport.ConnectionOps] @relay_core.RelayConnectionDriver for RelayPumpDriver[
  C,
] with fn next_deadline_ms(self) {
  @transport.QuicSessionPump::next_deadline_ms(self.pump)
}

///|
impl[C : @transport.ConnectionOps] @relay_core.RelayConnectionDriver for RelayPumpDriver[
  C,
] with fn take_notices(self) {
  @transport.QuicSessionPump::take_notices(self.pump)
}

///|
impl[C : @transport.ConnectionOps] @relay_core.RelayConnectionDriver for RelayPumpDriver[
  C,
] with fn take_opened_streams(self) {
  @transport.QuicSessionPump::take_opened_streams(self.pump)
}

///|
impl[C : @transport.ConnectionOps] @relay_core.RelayConnectionDriver for RelayPumpDriver[
  C,
] with fn close(self) {
  @transport.QuicSessionPump::begin_close(self.pump)
}

///|
priv struct RelayListener[C] {
  activity : () -> UInt64 raise @transport.TransportError
  accept : (Int32) -> C? raise @transport.TransportError
  wait : (UInt64, Int32) -> UInt64 raise @transport.TransportError
  close : () -> Unit
}

///|
/// Configuration for one native relay server: the transport-independent relay
/// limits and the native QUIC listener/connection limits. `relay` is passed to
/// `RelayCore`, `relay.session_config`/`relay.driver_config` to each
/// connection's session and driver, and `transport` to the listener and every
/// accepted connection.
#derive(Debug, Eq)
pub(all) struct RelayServerConfig {
  relay : @relay_core.RelayConfig
  transport : @transport.TransportConfig
}

///|
#warnings("-missing_doc")
pub fn RelayServerConfig::default() -> RelayServerConfig {
  {
    relay: @relay_core.RelayConfig::default(),
    transport: @transport.TransportConfig::default(),
  }
}

///|
priv struct RelayEngine[C] {
  listener : RelayListener[C]
  core : @relay_core.RelayCore
  config : RelayServerConfig
  connections : Map[Int64, RelayConnectionEntry[C]]
  mut closing_connections : Array[C]
  mut listener_closed : Bool
  clock : () -> UInt64
}

///|
fn[C] RelayEngine::new(
  listener : RelayListener[C],
  config : RelayServerConfig,
  clock : () -> UInt64,
) -> RelayEngine[C] {
  {
    listener,
    core: @relay_core.RelayCore::new(config.relay),
    config,
    connections: {},
    closing_connections: [],
    listener_closed: false,
    clock,
  }
}

///|
struct RelayServer {
  listener : @transport.Server
  engine : RelayEngine[NativeConnection]
}

///|
#warnings("-missing_doc")
pub type RelayConfig = @relay_core.RelayConfig

///|
/// Start a native Draft 22 MoQ relay listener from a TLS certificate source.
/// `clock` is the monotonic millisecond source shared by the core and every
/// connection driver. It defaults to the platform monotonic clock
/// (`@transport.monotonic_now_ms`). `config.transport` configures the listener
/// and every accepted connection, `config.relay.session_config` configures each
/// relay session, and `config.relay.driver_config` configures each session
/// driver.
pub fn RelayServer::listen_tls(
  tls : @transport.ServerTls,
  bind_host : String,
  port : Int32,
  config~ : RelayServerConfig = RelayServerConfig::default(),
  clock~ : () -> UInt64 = fn() { @transport.monotonic_now_ms() },
) -> RelayServer raise @transport.TransportError {
  let listener = @transport.Server::listen_tls(
    tls,
    bind_host,
    port,
    config=config.transport,
    webtransport=true,
  )
  let listener_ops = RelayListener::{
    activity: () => listener.activity(),
    accept: timeout_ms => accept_native_connection(listener, timeout_ms),
    wait: (activity, timeout_ms) => listener.wait(activity, timeout_ms),
    close: () => listener.close(),
  }
  let engine : RelayEngine[NativeConnection] = RelayEngine::new(
    listener_ops, config, clock,
  )
  { listener, engine, }
}

///|
fn accept_native_connection(
  listener : @transport.Server,
  timeout_ms : Int32,
) -> NativeConnection? raise @transport.TransportError {
  match listener.accept(timeout_ms) {
    Some(connection) => Some(NativeConnection::new(connection))
    None => None
  }
}

///|
/// Return the actual local UDP port bound by the relay listener.
pub fn RelayServer::port(
  self : RelayServer,
) -> Int32 raise @transport.TransportError {
  self.listener.port()
}

///|
/// SHA-256 digest of the DER-encoded leaf certificate served by this relay
/// listener. Encode as lowercase hex for `/certificate.sha256` and pins.
pub fn RelayServer::certificate_sha256(self : RelayServer) -> Bytes {
  self.listener.certificate_sha256()
}

///|
/// Drive one relay cycle. `timeout_ms >= 0` caps the wait for new activity;
/// `timeout_ms < 0` waits until server activity or the next relay deadline.
/// The wait is computed from the core's effective (clamped) time, so the
/// adapter samples its clock only once per cycle. After the core closes this
/// keeps polling pending connection shutdowns until they complete, then closes
/// the listener.
pub fn RelayServer::poll(
  self : RelayServer,
  timeout_ms : Int32,
) -> Unit raise @transport.TransportError {
  self.engine.poll(timeout_ms)
}

///|
/// Block until the relay core closes and every pending connection shutdown
/// completes, while driving acceptance, timers, and IO; listener failures are
/// raised. Per-connection transport failures are converted to
/// `transport_closed`/cleanup by the cycle instead of escaping. `on_failures`
/// receives the relay failures drained after each cycle (the same records as
/// `take_failures`), so a long-running server can log or export them without
/// letting the bounded failure queue overflow.
pub fn RelayServer::run(
  self : RelayServer,
  on_failures~ : (Array[@relay_core.RelayFailure]) -> Unit = fn(_) { () },
) -> Unit raise @transport.TransportError {
  self.engine.run(on_failures~)
}

///|
/// Current relay counters. The adapter can sample this every cycle without
/// draining state.
pub fn RelayServer::stats(self : RelayServer) -> @relay_core.RelayStats {
  self.engine.core.stats()
}

///|
/// Drain recorded unexpected failures in FIFO order. The core bounds the queue
/// by `RelayConfig::max_failures`; overflow increments
/// `RelayStats::failure_overflows`.
pub fn RelayServer::take_failures(
  self : RelayServer,
) -> Array[@relay_core.RelayFailure] {
  self.engine.core.take_failures()
}

///|
/// Begin a graceful drain: stop accepting new connections, send GOAWAY on
/// every active connection, and let existing requests finish until the drain
/// deadline. The server keeps driving cycles; `run` returns once the core
/// closes and pending connection shutdowns complete. Use `close` to close every
/// connection immediately instead.
pub fn RelayServer::drain(self : RelayServer) -> Unit {
  self.engine.drain()
}

///|
#warnings("-missing_doc")
pub fn RelayServer::draining(self : RelayServer) -> Bool {
  self.engine.draining()
}

///|
/// Close the listener and every active connection immediately. Connection
/// shutdown waits are bounded by two `config.transport.close_timeout_ms`
/// stages (normal and forced shutdown); they happen outside the event loop.
/// Idempotent.
pub fn RelayServer::close(self : RelayServer) -> Unit {
  self.engine.close(fn(connection) { connection.close_now() })
}

///|
fn[C : RelayConnectionOps] RelayEngine::cycle(
  self : RelayEngine[C],
) -> Unit raise @transport.TransportError {
  let now = self.core.advance_time((self.clock)())
  self.accept_pending(now)
  self.set_connection_times(now)
  self.drain_transport_events()
  self.core.cycle(now)
  self.sync_connections()
  self.poll_closing_connections(now)
}

///|
fn[C : RelayConnectionOps] RelayEngine::poll(
  self : RelayEngine[C],
  timeout_ms : Int32,
) -> Unit raise @transport.TransportError {
  if self.core.closed() {
    self.poll_closing_after_close(timeout_ms, true)
    return
  }
  let activity = (self.listener.activity)()
  self.cycle()
  if self.core.closed() {
    self.poll_closing_after_close(timeout_ms, false)
    return
  }
  if timeout_ms == 0 {
    return
  }
  let now = self.core.current_time_ms()
  let mut wait_ms : Int32 = if timeout_ms < 0 { -1 } else { timeout_ms }
  match self.core.next_deadline_ms() {
    Some(deadline) => {
      let delta = if deadline <= now { 0UL } else { deadline - now }
      let capped = if delta > 2147483647UL {
        2147483647
      } else {
        delta.to_int()
      }
      if wait_ms < 0 || capped < wait_ms {
        wait_ms = capped
      }
    }
    None => ()
  }
  if !self.closing_connections.is_empty() &&
    (wait_ms < 0 || wait_ms > closing_connection_poll_interval_ms) {
    wait_ms = closing_connection_poll_interval_ms
  }
  if wait_ms == 0 {
    return
  }
  ignore((self.listener.wait)(activity, wait_ms))
}

///|
fn[C : RelayConnectionOps] RelayEngine::poll_closing_after_close(
  self : RelayEngine[C],
  timeout_ms : Int32,
  poll_now : Bool,
) -> Unit raise @transport.TransportError {
  if poll_now {
    let sample = (self.clock)()
    let core_time = self.core.current_time_ms()
    let now = if sample < core_time { core_time } else { sample }
    self.poll_closing_connections(now)
  }
  if self.closing_connections.is_empty() {
    self.close_listener()
    return
  }
  if timeout_ms == 0 {
    return
  }
  let activity = (self.listener.activity)()
  let wait_ms : Int32 = if timeout_ms < 0 ||
    timeout_ms > closing_connection_poll_interval_ms {
    closing_connection_poll_interval_ms
  } else {
    timeout_ms
  }
  ignore((self.listener.wait)(activity, wait_ms))
}

///|
fn[C : RelayConnectionOps] RelayEngine::run(
  self : RelayEngine[C],
  on_failures~ : (Array[@relay_core.RelayFailure]) -> Unit,
) -> Unit raise @transport.TransportError {
  while !self.core.closed() {
    self.poll(-1)
    let failures = self.core.take_failures()
    if !failures.is_empty() {
      on_failures(failures)
    }
  }
  while !self.closing_connections.is_empty() {
    self.poll_closing_after_close(-1, true)
  }
  self.close_listener()
  let failures = self.core.take_failures()
  if !failures.is_empty() {
    on_failures(failures)
  }
}

///|
fn[C] RelayEngine::drain(self : RelayEngine[C]) -> Unit {
  if self.core.closed() {
    return
  }
  self.core.drain()
}

///|
fn[C] RelayEngine::draining(self : RelayEngine[C]) -> Bool {
  self.core.draining()
}

///|
fn[C] RelayEngine::close(
  self : RelayEngine[C],
  close_now : (C) -> Unit,
) -> Unit {
  if self.core.closed() &&
    self.listener_closed &&
    self.closing_connections.is_empty() {
    return
  }
  self.core.close()
  let ids = sorted_connection_ids(self.connections)
  for id in ids {
    match self.connections.remove_and_get(id) {
      Some(conn) => close_now(conn.connection)
      None => ()
    }
  }
  for connection in self.closing_connections {
    close_now(connection)
  }
  self.closing_connections = []
  self.close_listener()
}

///|
fn[C] RelayEngine::close_listener(self : RelayEngine[C]) -> Unit {
  if !self.listener_closed {
    self.listener_closed = true
    (self.listener.close)()
  }
}

///|
fn[C] sorted_connection_ids(
  connections : Map[Int64, RelayConnectionEntry[C]],
) -> Array[Int64] {
  let ids : Array[Int64] = []
  for (id, _) in connections {
    ids.push(id)
  }
  @moq_core.sorted_int64s(ids)
}

///|
fn[C] RelayEngine::set_connection_times(
  self : RelayEngine[C],
  now_ms : UInt64,
) -> Unit {
  for id in sorted_connection_ids(self.connections) {
    guard self.connections.get(id) is Some(conn) else { continue }
    conn.driver.set_now_ms(now_ms)
  }
}

///|
fn[C : RelayConnectionOps] RelayEngine::sync_connections(
  self : RelayEngine[C],
) -> Unit {
  let removed : Array[Int64] = []
  for id in sorted_connection_ids(self.connections) {
    if !self.core.connection_exists(id) {
      removed.push(id)
    }
  }
  for id in removed {
    match self.connections.remove_and_get(id) {
      Some(conn) => {
        conn.driver.begin_close()
        self.closing_connections.push(conn.connection)
      }
      None => ()
    }
  }
}

///|
fn[C : RelayConnectionOps] RelayEngine::poll_closing_connections(
  self : RelayEngine[C],
  now_ms : UInt64,
) -> Unit {
  if self.closing_connections.is_empty() {
    return
  }
  let timeout = self.config.transport.close_timeout_ms.to_uint64()
  let remaining : Array[C] = []
  for connection in self.closing_connections {
    if !@transport.ConnectionOps::poll_close_connection(
        connection, now_ms, timeout,
      ) {
      remaining.push(connection)
    }
  }
  self.closing_connections = remaining
}

///|
fn[C : RelayConnectionOps] RelayEngine::accept_pending(
  self : RelayEngine[C],
  now_ms : UInt64,
) -> Unit raise @transport.TransportError {
  while true {
    match (self.listener.accept)(0) {
      Some(connection) =>
        if self.core.draining() {
          @transport.ConnectionOps::close_connection(connection, 0)
          self.closing_connections.push(connection)
        } else {
          self.add_connection(connection, now_ms)
        }
      None => break
    }
  }
}

///|
fn[C : RelayConnectionOps] RelayEngine::add_connection(
  self : RelayEngine[C],
  connection : C,
  now_ms : UInt64,
) -> Unit {
  let negotiated : Bytes? = connection.negotiated_alpn() catch {
    _ => {
      @transport.ConnectionOps::close_connection(connection, 0)
      self.closing_connections.push(connection)
      return
    }
  }
  let version = match negotiated {
    Some(alpn) =>
      match @protocol.version_from_alpn_bytes(alpn) {
        Some(value) => value
        None => {
          @transport.ConnectionOps::close_connection(connection, 0)
          self.closing_connections.push(connection)
          return
        }
      }
    None => connection.offered_version()
  }
  let session = match
    @relay_core.relay_session(config=self.config.relay, version~) {
    Ok(value) => value
    Err(_) => {
      @transport.ConnectionOps::close_connection(connection, 0)
      self.closing_connections.push(connection)
      return
    }
  }
  let driver = @transport.QuicSessionPump::new(
    connection,
    session,
    driver_config=self.config.relay.driver_config,
  )
  driver.set_now_ms(now_ms)
  let port = @relay_core.RelayConnectionPort::from_driver(driver=RelayPumpDriver::{
    pump: driver,
  })
  match self.core.add_connection(port) {
    Some(id) => self.connections[id] = { connection, driver, version, }
    None => self.closing_connections.push(connection)
  }
}

///|
fn driver_event_closes_connection(
  result : @driver.DriverReceiveResult,
  terminal : Bool,
  driver_failed : Bool,
) -> Bool {
  if terminal || driver_failed {
    return true
  }
  match result {
    Closed | DriverFailed => true
    Accepted | Backpressure => false
    @driver.DriverReceiveResult::.. => true
  }
}

///|
priv enum RelayEventPull {
  Event(@transport.Event)
  Blocked
  Closed
}

///|
fn[C : RelayConnectionOps] RelayEngine::pull_connection_event(
  self : RelayEngine[C],
  conn : RelayConnectionEntry[C],
) -> RelayEventPull {
  ignore(self)
  if conn.driver.input_backpressured() {
    Blocked
  } else {
    let next = conn.connection.next_event() catch { _ => return Closed }
    Event(next)
  }
}

///|
fn[C : RelayConnectionOps] RelayEngine::handle_connected(
  self : RelayEngine[C],
  conn : RelayConnectionEntry[C],
  id : Int64,
) -> Bool {
  let negotiated : Bytes? = conn.connection.negotiated_alpn() catch {
    _ => {
      @transport.ConnectionOps::close_connection(conn.connection, 0)
      self.core.transport_closed(id)
      return false
    }
  }
  let version_matches = match negotiated {
    Some(alpn) =>
      match @protocol.version_from_alpn_bytes(alpn) {
        Some(value) => value == conn.version
        None => false
      }
    None => false
  }
  if !version_matches {
    @transport.ConnectionOps::close_connection(conn.connection, 0)
    self.core.transport_closed(id)
    return false
  }
  let raw : @transport.DatagramSendCapability? = Some(
    conn.connection.datagram_send_capability(),
  ) catch {
    _ => None
  }
  let capability : @relay_core.RelayDatagramCapability? = match raw {
    Some(cap) => Some({ enabled: cap.enabled, max_length: cap.max_length, })
    None => None
  }
  self.core.connected(id, capability)
  self.core.connection_active(id)
}

///|
fn[C : RelayConnectionOps] RelayEngine::drain_transport_events(
  self : RelayEngine[C],
) -> Unit {
  for id in sorted_connection_ids(self.connections) {
    guard self.connections.get(id) is Some(conn) else { continue }
    if !self.core.connection_active(id) {
      self.core.transport_closed(id)
      continue
    }
    let mut running = true
    while running {
      match self.pull_connection_event(conn) {
        Closed => {
          self.core.transport_closed(id)
          running = false
        }
        Blocked => running = false
        Event(Timeout) => running = false
        Event(Connected) =>
          if !self.handle_connected(conn, id) {
            running = false
          }
        Event(event) => {
          let terminal = match event {
            Closed(_) | TransportClosed(_) | AllocationFailed => true
            _ => false
          }
          let result = conn.driver.handle_transport_event(event)
          if driver_event_closes_connection(
              result,
              terminal,
              conn.driver.failed(),
            ) {
            self.core.transport_closed(id)
            running = false
          } else if result is Backpressure {
            running = false
          }
        }
      }
    }
  }
}
