///|
/// Native connection owned by the adapter: the core only sees the callbacks in
/// `RelayConnectionPort`.
priv struct NativeRelayConnection {
  connection : @transport.Connection
  driver : @transport.QuicSessionDriver
}

///|
/// Native Draft 22 MoQ relay listener. Protocol state lives in `RelayCore`;
/// this type owns the QUIC listener, connections, and the clock.
struct RelayServer {
  listener : @transport.Server
  core : @relay_core.RelayCore
  connections : Map[Int64, NativeRelayConnection]
  clock : () -> UInt64
}

///|
/// Re-export the relay limits configured on the native server.
pub type RelayConfig = @relay_core.RelayConfig

///|
/// Start a native Draft 22 MoQ relay listener. `clock` is the monotonic
/// millisecond source shared by the core and every connection driver. It
/// defaults to the platform monotonic clock (`@transport.monotonic_now_ms`).
pub fn RelayServer::listen(
  cert_path : String,
  key_path : String,
  bind_host : String,
  port : Int32,
  config~ : RelayConfig = RelayConfig::default(),
  clock~ : () -> UInt64 = fn() { @transport.monotonic_now_ms() },
) -> RelayServer raise @transport.TransportError {
  let listener = @transport.Server::listen(cert_path, key_path, bind_host, port)
  {
    listener,
    core: @relay_core.RelayCore::new(config),
    connections: {},
    clock,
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
/// Drive one relay cycle. `timeout_ms >= 0` caps the wait for new activity;
/// `timeout_ms < 0` waits until server activity or the next relay deadline.
/// The wait is computed from the core's effective (clamped) time, so the
/// adapter samples its clock only once per cycle.
pub fn RelayServer::poll(
  self : RelayServer,
  timeout_ms : Int32,
) -> Unit raise @transport.TransportError {
  if self.core.closed() {
    return
  }
  let activity = self.listener.activity()
  self.cycle()
  if self.core.closed() || timeout_ms == 0 {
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
  if wait_ms == 0 {
    return
  }
  ignore(self.listener.wait(activity, wait_ms))
}

///|
/// Block until `close` is called while driving acceptance, timers, and IO;
/// listener failures are raised. Per-connection transport failures are
/// converted to `transport_closed`/cleanup by the cycle instead of escaping.
pub fn RelayServer::run(
  self : RelayServer,
) -> Unit raise @transport.TransportError {
  while !self.core.closed() {
    self.poll(-1)
  }
}

///|
/// Close the listener and every active connection. Idempotent.
pub fn RelayServer::close(self : RelayServer) -> Unit {
  if self.core.closed() {
    return
  }
  self.core.close()
  self.connections.clear()
  self.listener.close()
}

///|
fn RelayServer::cycle(
  self : RelayServer,
) -> Unit raise @transport.TransportError {
  // The core owns the single monotonic clock and calls each port's set_time
  // before callbacks that observe time. Sample once, apply the clamped
  // effective time to the transport event path as well, then let the core
  // drive its connections with the same time.
  let now = self.core.advance_time((self.clock)())
  self.accept_pending(now)
  self.set_connection_times(now)
  self.drain_transport_events()
  self.core.cycle(now)
  self.sync_connections()
}

///|
fn sorted_connection_ids(
  connections : Map[Int64, NativeRelayConnection],
) -> Array[Int64] {
  let ids : Array[Int64] = []
  for (id, _) in connections {
    ids.push(id)
  }
  ids.sort_by(fn(a, b) { if a < b { -1 } else if a > b { 1 } else { 0 } })
  ids
}

///|
fn RelayServer::set_connection_times(
  self : RelayServer,
  now_ms : UInt64,
) -> Unit {
  for id in sorted_connection_ids(self.connections) {
    guard self.connections.get(id) is Some(conn) else { continue }
    conn.driver.set_now_ms(now_ms)
  }
}

///|
fn RelayServer::sync_connections(self : RelayServer) -> Unit {
  let removed : Array[Int64] = []
  for id in sorted_connection_ids(self.connections) {
    if !self.core.connection_exists(id) {
      removed.push(id)
    }
  }
  for id in removed {
    self.connections.remove(id)
  }
}

///|
fn RelayServer::accept_pending(
  self : RelayServer,
  now_ms : UInt64,
) -> Unit raise @transport.TransportError {
  while true {
    match self.listener.accept(0) {
      Some(connection) => self.add_connection(connection, now_ms)
      None => break
    }
  }
}

///|
fn RelayServer::add_connection(
  self : RelayServer,
  connection : @transport.Connection,
  now_ms : UInt64,
) -> Unit {
  let session = match @relay_core.relay_session() {
    Ok(value) => value
    Err(_) => {
      connection.close()
      return
    }
  }
  let driver = @transport.QuicSessionDriver::new(connection, session)
  driver.set_now_ms(now_ms)
  let operations = driver.operations()
  let port = @relay_core.RelayConnectionPort::new(
    operations~,
    failed=fn() { driver.failed() },
    receive=fn(event) { driver.receive(event) },
    set_time=fn(now_ms) { driver.set_now_ms(now_ms) },
    tick=fn() { driver.tick() },
    next_deadline_ms=fn() { driver.next_deadline_ms() },
    take_notices=fn() { driver.take_notices() },
    take_opened_streams=fn() { driver.take_opened_streams() },
    close=fn() { connection.close() },
  )
  match self.core.add_connection(port) {
    Some(id) => self.connections[id] = { connection, driver, }
    None => ()
  }
}

///|
fn RelayServer::drain_transport_events(self : RelayServer) -> Unit {
  for id in sorted_connection_ids(self.connections) {
    guard self.connections.get(id) is Some(conn) else { continue }
    if !self.core.connection_active(id) {
      self.core.transport_closed(id)
      continue
    }
    let mut running = true
    while running {
      let next : @transport.Event? = Some(conn.connection.next_event(0)) catch {
        _ => None
      }
      match next {
        None => {
          self.core.transport_closed(id)
          running = false
        }
        Some(Timeout) => running = false
        Some(Connected) => {
          let capability = Some(conn.connection.datagram_send_capability()) catch {
            _ => None
          }
          let capability = match capability {
            Some(value) => Some((value.enabled, value.max_length))
            None => None
          }
          self.core.connected(id, capability)
          if !self.core.connection_active(id) {
            running = false
          }
        }
        Some(event) => {
          let terminal = match event {
            Closed(_) | TransportClosed(_) | QueueOverflow => true
            _ => false
          }
          conn.driver.handle_transport_event(event)
          if terminal || conn.driver.failed() {
            self.core.transport_closed(id)
            running = false
          }
        }
      }
    }
  }
}
