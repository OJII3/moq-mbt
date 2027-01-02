///|
let closing_connection_poll_interval_ms : Int32 = 5

///|
priv trait RelayConnectionOps: @native_transport.ConnectionOps {
  /// Returns `Timeout` immediately when no event is queued.
  fn next_event(Self) -> @native_transport.Event raise @native_transport.TransportError
  fn datagram_send_capability(Self) -> @native_transport.DatagramSendCapability raise @native_transport.TransportError
  /// Returns `None` until the MoQ session is ready; a raw QUIC connection
  /// reports its negotiated ALPN, and a WebTransport connection reports the
  /// MoQ ALPN of the session version.
  fn negotiated_alpn(Self) -> Bytes? raise @native_transport.TransportError
  fn offered_version(Self) -> @protocol.Version
}

///|
priv struct RelayConnectionEntry[C] {
  connection : C
  port : @relay_core.RelayConnectionPort
}

///|
priv struct RelayPumpDriver[C] {
  pump : @native_transport.QuicSessionPump[C]
}

///|
impl[C : @native_transport.ConnectionOps] @relay_core.RelayConnectionDriver for RelayPumpDriver[
  C,
] with fn operations(self) {
  @native_transport.QuicSessionPump::operations(self.pump)
}

///|
impl[C : @native_transport.ConnectionOps] @relay_core.RelayConnectionDriver for RelayPumpDriver[
  C,
] with fn failed(self) {
  @native_transport.QuicSessionPump::failed(self.pump)
}

///|
impl[C : @native_transport.ConnectionOps] @relay_core.RelayConnectionDriver for RelayPumpDriver[
  C,
] with fn failure_reason(self) {
  @native_transport.QuicSessionPump::failure(self.pump)
}

///|
impl[C : @native_transport.ConnectionOps] @relay_core.RelayConnectionDriver for RelayPumpDriver[
  C,
] with fn receive(self, event) {
  @native_transport.QuicSessionPump::receive(self.pump, event)
}

///|
impl[C : @native_transport.ConnectionOps] @relay_core.RelayConnectionDriver for RelayPumpDriver[
  C,
] with fn set_time(self, now_ms) {
  @native_transport.QuicSessionPump::set_now_ms(self.pump, now_ms)
}

///|
impl[C : @native_transport.ConnectionOps] @relay_core.RelayConnectionDriver for RelayPumpDriver[
  C,
] with fn tick(self) {
  @native_transport.QuicSessionPump::tick(self.pump)
}

///|
impl[C : @native_transport.ConnectionOps] @relay_core.RelayConnectionDriver for RelayPumpDriver[
  C,
] with fn next_deadline_ms(self) {
  @native_transport.QuicSessionPump::next_deadline_ms(self.pump)
}

///|
impl[C : @native_transport.ConnectionOps] @relay_core.RelayConnectionDriver for RelayPumpDriver[
  C,
] with fn take_notices(self) {
  @native_transport.QuicSessionPump::take_notices(self.pump)
}

///|
impl[C : @native_transport.ConnectionOps] @relay_core.RelayConnectionDriver for RelayPumpDriver[
  C,
] with fn take_opened_streams(self) {
  @native_transport.QuicSessionPump::take_opened_streams(self.pump)
}

///|
impl[C : @native_transport.ConnectionOps] @relay_core.RelayConnectionDriver for RelayPumpDriver[
  C,
] with fn close(self) {
  @native_transport.QuicSessionPump::begin_close(self.pump)
}

///|
priv struct RelayListener[C] {
  activity : () -> UInt64 raise @native_transport.TransportError
  accept : (Int32) -> C? raise @native_transport.TransportError
  wait : (UInt64, Int32) -> UInt64 raise @native_transport.TransportError
  close : () -> Unit
}

///|
/// `relay` is passed to `RelayCore`, `relay.session_config` and
/// `relay.driver_config` to each connection's session and driver, and
/// `transport` to the listener and every accepted connection.
#derive(Debug, Eq)
pub(all) struct RelayServerConfig {
  relay : @relay_core.RelayConfig
  transport : @native_transport.TransportConfig
}

///|
#warnings("-missing_doc")
pub fn RelayServerConfig::default() -> RelayServerConfig {
  {
    relay: @relay_core.RelayConfig::default(),
    transport: @native_transport.TransportConfig::default(),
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
  listener : @native_transport.Server
  engine : RelayEngine[NativeConnection]
}

///|
#warnings("-missing_doc")
pub type RelayConfig = @relay_core.RelayConfig

///|
/// Start a native Draft 22 MoQ relay listener from a TLS certificate source.
/// `clock` is the monotonic millisecond source shared by the core and every
/// connection driver; it defaults to the platform monotonic clock.
pub fn RelayServer::listen_tls(
  tls : @native_transport.ServerTls,
  bind_host : String,
  port : Int32,
  config~ : RelayServerConfig = RelayServerConfig::default(),
  clock~ : () -> UInt64 = fn() { @native_transport.monotonic_now_ms() },
) -> RelayServer raise @native_transport.TransportError {
  let listener = @native_transport.Server::listen_tls(
    tls,
    bind_host,
    port,
    config=config.transport,
    webtransport=true,
  )
  let listener_ops = RelayListener::{
    activity: () => listener.activity(),
    accept: timeout_ms => {
      accept_native_connection(listener, timeout_ms, config.transport)
    },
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
  listener : @native_transport.Server,
  timeout_ms : Int32,
  transport_config : @native_transport.TransportConfig,
) -> NativeConnection? raise @native_transport.TransportError {
  match listener.accept(timeout_ms) {
    Some(connection) =>
      Some(NativeConnection::new(connection, transport_config))
    None => None
  }
}

///|
/// Return the actual local UDP port bound by the relay listener.
pub fn RelayServer::port(
  self : RelayServer,
) -> Int32 raise @native_transport.TransportError {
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
/// After the core closes this keeps polling pending connection shutdowns until
/// they complete, then closes the listener.
pub fn RelayServer::poll(
  self : RelayServer,
  timeout_ms : Int32,
) -> Unit raise @native_transport.TransportError {
  self.engine.poll(timeout_ms)
}

///|
/// Block until the relay core closes and every pending connection shutdown
/// completes, while driving acceptance, timers, and IO; listener failures are
/// raised. Per-connection transport failures are converted to cleanup by the
/// cycle instead of escaping. `on_failures` receives the failures drained
/// after each cycle (the same records as `take_failures`).
pub fn RelayServer::run(
  self : RelayServer,
  on_failures~ : (Array[@relay_core.RelayFailure]) -> Unit = fn(_) { () },
) -> Unit raise @native_transport.TransportError {
  self.engine.run(on_failures~)
}

///|
/// Current relay counters. The adapter can sample this every cycle without
/// draining state.
pub fn RelayServer::stats(self : RelayServer) -> @relay_core.RelayStats {
  self.engine.core.stats()
}

///|
/// Drain recorded unexpected failures in FIFO order.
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
/// stages (normal and forced shutdown). Idempotent.
pub fn RelayServer::close(self : RelayServer) -> Unit {
  let clock = self.engine.clock
  self.engine.close(fn(connection) { connection.close_now(clock) })
}

///|
fn[C : RelayConnectionOps] RelayEngine::cycle(
  self : RelayEngine[C],
) -> Unit raise @native_transport.TransportError {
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
) -> Unit raise @native_transport.TransportError {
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
) -> Unit raise @native_transport.TransportError {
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
) -> Unit raise @native_transport.TransportError {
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
  @primitives.sorted_int64s(ids)
}

///|
fn[C] RelayEngine::set_connection_times(
  self : RelayEngine[C],
  now_ms : UInt64,
) -> Unit {
  for id in sorted_connection_ids(self.connections) {
    guard self.connections.get(id) is Some(conn) else { continue }
    conn.port.set_time(now_ms)
  }
}

///|
fn[C] RelayEngine::sync_connections(self : RelayEngine[C]) -> Unit {
  let removed : Array[Int64] = []
  for id in sorted_connection_ids(self.connections) {
    if !self.core.connection_exists(id) {
      removed.push(id)
    }
  }
  for id in removed {
    match self.connections.remove_and_get(id) {
      Some(conn) => {
        conn.port.close()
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
    if !@native_transport.ConnectionOps::poll_close_connection(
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
) -> Unit raise @native_transport.TransportError {
  while true {
    match (self.listener.accept)(0) {
      Some(connection) =>
        if self.core.draining() {
          @native_transport.ConnectionOps::close_connection(connection, 0)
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
      @native_transport.ConnectionOps::close_connection(connection, 0)
      self.closing_connections.push(connection)
      return
    }
  }
  let version = match negotiated {
    Some(alpn) =>
      match @protocol.version_from_alpn_bytes(alpn) {
        Some(value) => value
        None => {
          @native_transport.ConnectionOps::close_connection(connection, 0)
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
      @native_transport.ConnectionOps::close_connection(connection, 0)
      self.closing_connections.push(connection)
      return
    }
  }
  let driver = @native_transport.QuicSessionPump::new(
    connection,
    session,
    driver_config=self.config.relay.driver_config,
    clock=self.clock,
  )
  driver.set_now_ms(now_ms)
  let poll_transport : () -> @relay_core.RelayTransportPoll = fn() {
    if driver.input_backpressured() {
      return Blocked
    }
    let event = connection.next_event() catch {
      error => {
        ignore(driver.handle_transport_event(TransportFailed(error)))
        return Closed
      }
    }
    match event {
      Timeout => Idle
      Connected => {
        let negotiated : Bytes? = connection.negotiated_alpn() catch {
          error => {
            ignore(driver.handle_transport_event(TransportFailed(error)))
            @native_transport.ConnectionOps::close_connection(connection, 0)
            return Closed
          }
        }
        let version_matches = match negotiated {
          Some(alpn) =>
            match @protocol.version_from_alpn_bytes(alpn) {
              Some(value) => value == version
              None => false
            }
          None => false
        }
        if !version_matches {
          @native_transport.ConnectionOps::close_connection(connection, 0)
          return Closed
        }
        let raw : @native_transport.DatagramSendCapability = connection.datagram_send_capability() catch {
          error => {
            ignore(driver.handle_transport_event(TransportFailed(error)))
            @native_transport.ConnectionOps::close_connection(connection, 0)
            return Closed
          }
        }
        let capability : @relay_core.RelayDatagramCapability? = Some({
          enabled: raw.enabled,
          max_length: raw.max_length,
        })
        Connected(capability)
      }
      PeerClosed(_) | LocalClosed(_) | TransportClosed(_) | AllocationFailed => {
        let result = driver.handle_transport_event(event)
        if driver_event_closes_connection(result, true, driver.failed()) {
          Closed
        } else {
          Progressed
        }
      }
      _ => {
        let result = driver.handle_transport_event(event)
        if driver_event_closes_connection(result, false, driver.failed()) {
          Closed
        } else if result is Backpressure {
          Blocked
        } else {
          Progressed
        }
      }
    }
  }
  let port = @relay_core.RelayConnectionPort::with_transport_poll(
    driver=RelayPumpDriver::{ pump: driver, },
    poll_transport~,
    input_backpressured=fn() { driver.input_backpressured() },
  )
  match self.core.add_connection(port) {
    Some(id) => self.connections[id] = { connection, port, }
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
fn[C] RelayEngine::drain_transport_events(self : RelayEngine[C]) -> Unit {
  for id in sorted_connection_ids(self.connections) {
    guard self.connections.get(id) is Some(conn) else { continue }
    if !self.core.connection_active(id) {
      self.core.transport_closed(id)
      continue
    }
    let mut running = true
    while running {
      match conn.port.poll_transport() {
        Progressed => ()
        Idle | Blocked => running = false
        Connected(capability) => {
          self.core.connected(id, capability)
          if !self.core.connection_active(id) {
            self.core.transport_closed(id)
            running = false
          }
        }
        Closed => {
          self.core.transport_closed(id)
          running = false
        }
      }
    }
  }
}
