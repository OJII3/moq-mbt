///|
priv struct FakeRelayConnection {
  events : Array[@native_transport.Event]
  sent : Array[(Int64, Bytes, Bool)]
  datagrams : Array[Bytes]
  aborts : Array[(Int64, Int64)]
  stops : Array[(Int64, Int64)]
  mut next_stream_id : Int64
  mut next_datagram_id : Int64
  open_capacity : Bool
  capability : @native_transport.DatagramSendCapability
  mut fail_capability : Bool
  mut fail_next_event : Bool
  mut closing : Bool
  mut close_calls : Int32
  mut close_ready : Bool
  close_polls : Array[(UInt64, UInt64)]
  mut negotiated_alpn : Bytes?
  mut fail_negotiated_alpn : Bool
  offered_version : @protocol.Version
}

///|
fn FakeRelayConnection::new() -> FakeRelayConnection {
  {
    events: [],
    sent: [],
    datagrams: [],
    aborts: [],
    stops: [],
    next_stream_id: 10L,
    next_datagram_id: 1L,
    open_capacity: true,
    capability: { enabled: true, max_length: 65535, },
    fail_capability: false,
    fail_next_event: false,
    closing: false,
    close_calls: 0,
    close_ready: false,
    close_polls: [],
    negotiated_alpn: Some(b"moqt-22"),
    fail_negotiated_alpn: false,
    offered_version: Draft22,
  }
}

///|
fn FakeRelayConnection::push_event(
  self : FakeRelayConnection,
  event : @native_transport.Event,
) -> Unit {
  self.events.push(event)
}

///|
impl @native_transport.ConnectionOps for FakeRelayConnection with fn stream_capacity(
  self,
) {
  self.open_capacity
}

///|
impl @native_transport.ConnectionOps for FakeRelayConnection with fn open_uni_stream(
  self,
) {
  let id = self.next_stream_id
  self.next_stream_id = id + 1L
  id
}

///|
impl @native_transport.ConnectionOps for FakeRelayConnection with fn open_bidi_stream(
  self,
) {
  let id = self.next_stream_id
  self.next_stream_id = id + 1L
  id
}

///|
impl @native_transport.ConnectionOps for FakeRelayConnection with fn send_bytes(
  self,
  stream,
  bytes,
  fin,
) {
  self.sent.push((stream, bytes, fin))
}

///|
impl @native_transport.ConnectionOps for FakeRelayConnection with fn send_datagram_bytes(
  self,
  bytes,
) {
  self.datagrams.push(bytes)
  let id = self.next_datagram_id
  self.next_datagram_id = id + 1L
  DatagramSendId(id)
}

///|
impl @native_transport.ConnectionOps for FakeRelayConnection with fn abort_send_stream(
  self,
  stream,
  code,
) {
  self.aborts.push((stream, code))
}

///|
impl @native_transport.ConnectionOps for FakeRelayConnection with fn stop_receiving_stream(
  self,
  stream,
  code,
) {
  self.stops.push((stream, code))
}

///|
impl @native_transport.ConnectionOps for FakeRelayConnection with fn close_connection(
  self,
  _code,
) {
  if !self.closing {
    self.closing = true
    self.close_calls = self.close_calls + 1
  }
}

///|
impl @native_transport.ConnectionOps for FakeRelayConnection with fn on_close(
  _self,
  _observer,
) {
  ()
}

///|
impl @native_transport.ConnectionOps for FakeRelayConnection with fn poll_close_connection(
  self,
  now_ms,
  timeout_ms,
) {
  self.close_polls.push((now_ms, timeout_ms))
  self.close_ready
}

///|
impl RelayConnectionOps for FakeRelayConnection with fn next_event(self) {
  if self.fail_next_event {
    raise ConnectionClosed
  }
  if self.events.is_empty() {
    Timeout
  } else {
    self.events.remove(0)
  }
}

///|
impl RelayConnectionOps for FakeRelayConnection with fn datagram_send_capability(
  self,
) {
  if self.fail_capability {
    raise ConnectionClosed
  }
  self.capability
}

///|
impl RelayConnectionOps for FakeRelayConnection with fn negotiated_alpn(self) {
  if self.fail_negotiated_alpn {
    raise ConnectionClosed
  }
  self.negotiated_alpn
}

///|
impl RelayConnectionOps for FakeRelayConnection with fn offered_version(self) {
  self.offered_version
}

///|
priv struct FakeRelayListener {
  accepted : Array[FakeRelayConnection]
  mut activity_counter : UInt64
  mut closed : Bool
  accepts : Array[Int32]
  waits : Array[(UInt64, Int32)]
}

///|
fn FakeRelayListener::new() -> FakeRelayListener {
  {
    accepted: [],
    activity_counter: 0UL,
    closed: false,
    accepts: [],
    waits: [],
  }
}

///|
fn FakeRelayListener::push(
  self : FakeRelayListener,
  connection : FakeRelayConnection,
) -> Unit {
  self.accepted.push(connection)
  self.activity_counter = self.activity_counter + 1UL
}

///|
fn FakeRelayListener::activity(self : FakeRelayListener) -> UInt64 {
  self.activity_counter
}

///|
fn FakeRelayListener::accept(
  self : FakeRelayListener,
  timeout_ms : Int32,
) -> FakeRelayConnection? {
  self.accepts.push(timeout_ms)
  if self.accepted.is_empty() {
    None
  } else {
    Some(self.accepted.remove(0))
  }
}

///|
fn FakeRelayListener::wait(
  self : FakeRelayListener,
  activity : UInt64,
  timeout_ms : Int32,
) -> UInt64 {
  self.waits.push((activity, timeout_ms))
  self.activity_counter
}

///|
fn FakeRelayListener::close(self : FakeRelayListener) -> Unit {
  self.closed = true
}

///|
fn fake_relay_engine(
  listener~ : FakeRelayListener,
  clock : () -> UInt64,
  config~ : RelayServerConfig = RelayServerConfig::default(),
) -> RelayEngine[FakeRelayConnection] {
  let ops = RelayListener::{
    activity: () => listener.activity(),
    accept: timeout_ms => listener.accept(timeout_ms),
    wait: (activity, timeout_ms) => listener.wait(activity, timeout_ms),
    close: () => listener.close(),
  }
  RelayEngine::new(ops, config, clock)
}

///|
fn fake_setup_bytes() -> Bytes {
  @protocol.encode_setup({ options: [], }).unwrap()
}

///|
test "relay engine samples the clock once per cycle and clamps backwards time" {
  let reads = Ref(0)
  let now = Ref(100UL)
  let source = fn() {
    reads.val = reads.val + 1
    now.val
  }
  let listener = FakeRelayListener::new()
  let engine = fake_relay_engine(listener~, source)
  engine.cycle()
  assert_eq(reads.val, 1)
  assert_eq(engine.core.current_time_ms(), 100UL)
  now.val = 50UL
  engine.cycle()
  assert_eq(reads.val, 2)
  assert_eq(engine.core.current_time_ms(), 100UL)
  assert_eq(listener.accepts.length(), 2)
  assert_eq(listener.accepts[0], 0)
}

///|
test "relay engine accepts a connection and drives transport events" {
  let listener = FakeRelayListener::new()
  let connection = FakeRelayConnection::new()
  connection.push_event(Connected)
  connection.push_event(SendCompleted(StreamId(10), false))
  connection.push_event(StreamStarted(StreamId(11), Unidirectional))
  connection.push_event(StreamData(StreamId(11), fake_setup_bytes()))
  listener.push(connection)
  let engine = fake_relay_engine(listener~, fn() { 0UL })
  engine.cycle()
  assert_eq(engine.connections.length(), 1)
  assert_true(engine.core.connection_exists(1L))
  assert_true(engine.core.connection_active(1L))
  assert_eq(connection.sent.length(), 1)
  assert_eq(connection.sent[0].0, 10L)
  assert_eq(engine.core.stats().unexpected_session_errors, 0UL)
}

///|
test "relay engine rejects an accepted connection with an unsupported negotiated ALPN" {
  let listener = FakeRelayListener::new()
  let connection = FakeRelayConnection::new()
  connection.negotiated_alpn = Some(b"moqt-21")
  listener.push(connection)
  let engine = fake_relay_engine(listener~, fn() { 0UL })
  engine.cycle()
  assert_eq(engine.connections.length(), 0)
  assert_eq(engine.closing_connections.length(), 1)
  assert_eq(connection.close_calls, 1)
}

///|
test "relay engine verifies a deferred ALPN negotiation when Connected arrives" {
  let listener = FakeRelayListener::new()
  let connection = FakeRelayConnection::new()
  connection.negotiated_alpn = None
  listener.push(connection)
  let engine = fake_relay_engine(listener~, fn() { 0UL })
  engine.cycle()
  assert_eq(engine.connections.length(), 1)
  connection.negotiated_alpn = Some(b"moqt-21")
  connection.push_event(Connected)
  engine.cycle()
  assert_eq(engine.connections.length(), 0)
  assert_eq(connection.close_calls, 1)
}

///|
test "relay engine closes when ALPN lookup fails at accept" {
  let listener = FakeRelayListener::new()
  let connection = FakeRelayConnection::new()
  connection.fail_negotiated_alpn = true
  listener.push(connection)
  let engine = fake_relay_engine(listener~, fn() { 0UL })
  engine.cycle()
  assert_eq(engine.connections.length(), 0)
  assert_eq(engine.closing_connections.length(), 1)
  assert_eq(connection.close_calls, 1)
}

///|
test "relay engine closes when ALPN lookup fails at Connected" {
  let listener = FakeRelayListener::new()
  let connection = FakeRelayConnection::new()
  connection.negotiated_alpn = None
  listener.push(connection)
  let engine = fake_relay_engine(listener~, fn() { 0UL })
  engine.cycle()
  assert_eq(engine.connections.length(), 1)
  connection.fail_negotiated_alpn = true
  connection.push_event(Connected)
  engine.cycle()
  assert_eq(engine.connections.length(), 0)
  assert_eq(connection.close_calls, 1)
  let failures = engine.core.take_failures()
  assert_eq(failures.length(), 1)
  assert_eq(failures[0], DriverFailed(1L, Some(Transport(Closed))))
}

///|
test "relay engine closes when Connected reports no negotiated ALPN" {
  let listener = FakeRelayListener::new()
  let connection = FakeRelayConnection::new()
  connection.negotiated_alpn = None
  listener.push(connection)
  let engine = fake_relay_engine(listener~, fn() { 0UL })
  engine.cycle()
  assert_eq(engine.connections.length(), 1)
  connection.push_event(Connected)
  engine.cycle()
  assert_eq(engine.connections.length(), 0)
  assert_eq(connection.close_calls, 1)
}

///|
fn fake_publish_bytes(request_id : UInt64, track_alias : UInt64) -> Bytes {
  @protocol.encode_publish({
    request_id,
    track: @protocol.TrackName::from_utf8_field("demo", "video"),
    track_alias,
    parameters: [],
    properties: b"",
  }).unwrap()
}

///|
fn backpressured_relay_engine() -> (
  RelayEngine[FakeRelayConnection],
  FakeRelayConnection,
  FakeRelayListener,
) raise {
  let base = RelayServerConfig::default()
  let config = {
    ..base,
    relay: {
      ..base.relay,
      driver_config: {
        ..base.relay.driver_config,
        max_in_flight_sends: 1,
        max_pending_actions: 1,
      },
    },
  }
  let listener = FakeRelayListener::new()
  let connection = FakeRelayConnection::new()
  connection.push_event(Connected)
  connection.push_event(StreamStarted(StreamId(11), Unidirectional))
  connection.push_event(StreamData(StreamId(11), fake_setup_bytes()))
  connection.push_event(StreamStarted(StreamId(20), Bidirectional))
  connection.push_event(StreamData(StreamId(20), fake_publish_bytes(0UL, 1UL)))
  connection.push_event(StreamStarted(StreamId(21), Bidirectional))
  connection.push_event(StreamData(StreamId(21), fake_publish_bytes(2UL, 2UL)))
  listener.push(connection)
  let engine = fake_relay_engine(listener~, fn() { 0UL }, config~)
  engine.cycle()
  (engine, connection, listener)
}

///|
test "relay engine keeps consuming events and completes sends while output is staged" {
  let (engine, connection, _listener) = backpressured_relay_engine()
  let port = engine.connections.get(1L).unwrap().port
  assert_true(port.backpressured())
  assert_false(port.input_backpressured())
  assert_true(connection.events.is_empty())
  let sent_before = connection.sent.length()
  for attempt = 0; attempt < 5; attempt = attempt + 1 {
    let stream : Int64 = 22L + attempt.to_int64()
    connection.push_event(StreamStarted(StreamId(stream), Bidirectional))
    connection.push_event(
      StreamData(
        StreamId(stream),
        fake_publish_bytes(
          4UL + 2UL * attempt.to_uint64(),
          3UL + attempt.to_uint64(),
        ),
      ),
    )
    engine.cycle()
    assert_true(connection.events.is_empty())
    assert_false(port.failed())
    assert_true(engine.core.connection_active(1L))
  }
  assert_eq(connection.sent.length(), sent_before)
  let completion_stream = connection.sent[0].0
  connection.push_event(StreamStarted(StreamId(28), Bidirectional))
  connection.push_event(StreamData(StreamId(28), fake_publish_bytes(14UL, 8UL)))
  connection.push_event(SendCompleted(StreamId(completion_stream), false))
  engine.cycle()
  assert_true(connection.events.is_empty())
  assert_true(connection.sent.length() > sent_before)
  assert_false(port.failed())
  assert_true(engine.core.connection_active(1L))
}

///|
test "terminal transport events close the relay connection even on backpressure" {
  assert_true(driver_event_closes_connection(Backpressure, true, false))
  assert_false(driver_event_closes_connection(Backpressure, false, false))
  assert_true(driver_event_closes_connection(Backpressure, false, true))
  assert_true(driver_event_closes_connection(Closed, false, false))
  assert_true(driver_event_closes_connection(DriverFailed, false, false))
  assert_false(driver_event_closes_connection(Accepted, false, false))
  assert_true(driver_event_closes_connection(Accepted, true, false))
}

///|
test "relay engine waits instead of spinning while the driver is backpressured" {
  let (engine, _connection, listener) = backpressured_relay_engine()
  assert_true(engine.core.next_deadline_ms() is None)
  engine.poll(100)
  assert_eq(listener.waits.length(), 1)
  assert_true(listener.waits[0].1 > 0)
  engine.poll(-1)
  assert_eq(listener.waits.length(), 2)
  assert_eq(listener.waits[1].1, -1)
}

///|
test "relay engine polls closing connections after the core closes" {
  let listener = FakeRelayListener::new()
  let connection = FakeRelayConnection::new()
  listener.push(connection)
  let engine = fake_relay_engine(listener~, fn() { 0UL })
  engine.cycle()
  assert_eq(engine.connections.length(), 1)
  engine.drain()
  engine.cycle()
  assert_true(engine.core.closed())
  assert_eq(engine.closing_connections.length(), 1)
  assert_false(listener.closed)
  engine.poll(0)
  assert_false(engine.closing_connections.is_empty())
  assert_false(listener.closed)
  let polls_before = connection.close_polls.length()
  connection.close_ready = true
  engine.poll(0)
  assert_true(connection.close_polls.length() > polls_before)
  assert_true(engine.closing_connections.is_empty())
  assert_true(listener.closed)
}

///|
test "relay engine run waits for closing connections before returning" {
  let now = Ref(0UL)
  let listener = FakeRelayListener::new()
  let connection = FakeRelayConnection::new()
  let clock = fn() {
    now.val = now.val + 1UL
    if now.val >= 5UL {
      connection.close_ready = true
    }
    now.val
  }
  listener.push(connection)
  let engine = fake_relay_engine(listener~, clock)
  engine.cycle()
  assert_eq(engine.connections.length(), 1)
  engine.drain()
  engine.run(on_failures=fn(_) { () })
  assert_true(engine.core.closed())
  assert_true(engine.closing_connections.is_empty())
  assert_true(listener.closed)
}

///|
test "relay engine polls closing connections without blocking" {
  let listener = FakeRelayListener::new()
  let connection = FakeRelayConnection::new()
  listener.push(connection)
  let now = Ref(0UL)
  let engine = fake_relay_engine(listener~, fn() { now.val })
  engine.cycle()
  assert_eq(engine.connections.length(), 1)
  engine.core.transport_closed(1L)
  now.val = 7UL
  engine.cycle()
  assert_eq(engine.connections.length(), 0)
  assert_eq(engine.closing_connections.length(), 1)
  assert_true(connection.closing)
  assert_eq(connection.close_calls, 1)
  let timeout = RelayServerConfig::default().transport.close_timeout_ms.to_uint64()
  assert_eq(connection.close_polls.length(), 1)
  assert_eq(connection.close_polls[0].0, 7UL)
  assert_eq(connection.close_polls[0].1, timeout)
  engine.poll(100)
  assert_eq(listener.waits.length(), 1)
  assert_eq(listener.waits[0].1, 5)
  assert_eq(engine.closing_connections.length(), 1)
  engine.poll(0)
  assert_eq(listener.waits.length(), 1)
  connection.close_ready = true
  now.val = 8UL
  engine.cycle()
  assert_true(engine.closing_connections.is_empty())
  assert_eq(connection.close_polls.length(), 4)
}

///|
test "relay engine treats repeated begin_close as one shutdown" {
  let listener = FakeRelayListener::new()
  let connection = FakeRelayConnection::new()
  listener.push(connection)
  let engine = fake_relay_engine(listener~, fn() { 0UL })
  engine.cycle()
  let entry = engine.connections.get(1L).unwrap()
  entry.port.close()
  entry.port.close()
  assert_true(connection.closing)
  assert_eq(connection.close_calls, 1)
  engine.core.transport_closed(1L)
  engine.cycle()
  assert_eq(engine.connections.length(), 0)
  assert_eq(engine.closing_connections.length(), 1)
  assert_eq(connection.close_calls, 1)
  assert_eq(connection.close_polls.length(), 1)
  connection.close_ready = true
  engine.cycle()
  assert_true(engine.closing_connections.is_empty())
  assert_eq(connection.close_calls, 1)
}

///|
test "relay engine does not block on connections rejected by max_connections" {
  let config = {
    ..RelayServerConfig::default(),
    relay: { ..@relay_core.RelayConfig::default(), max_connections: 1UL, },
  }
  let listener = FakeRelayListener::new()
  let first = FakeRelayConnection::new()
  let second = FakeRelayConnection::new()
  listener.push(first)
  listener.push(second)
  let engine = fake_relay_engine(listener~, fn() { 0UL }, config~)
  engine.cycle()
  assert_eq(engine.connections.length(), 1)
  assert_eq(engine.closing_connections.length(), 1)
  assert_true(engine.core.connection_exists(1L))
  assert_false(engine.core.connection_exists(2L))
  assert_true(second.closing)
  assert_eq(second.close_calls, 1)
  assert_eq(second.close_polls.length(), 1)
  engine.poll(100)
  assert_eq(listener.waits.length(), 1)
  assert_eq(listener.waits[0].1, 5)
}

///|
test "relay engine refuses new connections while draining" {
  let listener = FakeRelayListener::new()
  let first = FakeRelayConnection::new()
  first.push_event(Connected)
  first.push_event(StreamStarted(StreamId(11), Unidirectional))
  first.push_event(StreamData(StreamId(11), fake_setup_bytes()))
  listener.push(first)
  let engine = fake_relay_engine(listener~, fn() { 0UL })
  engine.cycle()
  assert_eq(engine.connections.length(), 1)
  engine.drain()
  assert_true(engine.draining())
  let connection = FakeRelayConnection::new()
  listener.push(connection)
  engine.cycle()
  assert_eq(engine.connections.length(), 1)
  assert_eq(engine.closing_connections.length(), 1)
  assert_true(connection.closing)
  assert_eq(connection.close_calls, 1)
  assert_eq(connection.close_polls.length(), 1)
}

///|
test "relay engine treats a connection without datagram capability as closed" {
  let listener = FakeRelayListener::new()
  let connection = FakeRelayConnection::new()
  connection.fail_capability = true
  connection.push_event(Connected)
  listener.push(connection)
  let engine = fake_relay_engine(listener~, fn() { 0UL })
  engine.cycle()
  assert_eq(engine.connections.length(), 0)
  assert_eq(engine.closing_connections.length(), 1)
  assert_true(connection.closing)
  assert_false(engine.core.connection_exists(1L))
}

///|
test "relay engine records driver failure when reading a transport event fails" {
  let listener = FakeRelayListener::new()
  let connection = FakeRelayConnection::new()
  connection.push_event(Connected)
  listener.push(connection)
  let engine = fake_relay_engine(listener~, fn() { 0UL })
  engine.cycle()
  assert_eq(engine.connections.length(), 1)
  connection.fail_next_event = true
  engine.cycle()
  assert_eq(engine.connections.length(), 0)
  assert_eq(engine.closing_connections.length(), 1)
  let failures = engine.core.take_failures()
  assert_eq(failures.length(), 1)
  assert_eq(failures[0], DriverFailed(1L, Some(Transport(Closed))))
}

///|
test "relay engine moves a transport-closed connection to the closing poll list" {
  let listener = FakeRelayListener::new()
  let connection = FakeRelayConnection::new()
  connection.push_event(Connected)
  connection.push_event(TransportClosed(0))
  listener.push(connection)
  let engine = fake_relay_engine(listener~, fn() { 0UL })
  engine.cycle()
  assert_eq(engine.connections.length(), 0)
  assert_eq(engine.closing_connections.length(), 1)
  assert_false(engine.core.connection_exists(1L))
  assert_true(connection.closing)
  assert_eq(connection.close_calls, 1)
  assert_eq(connection.close_polls.length(), 1)
}

///|
test "relay engine closes listener and connections on close" {
  let listener = FakeRelayListener::new()
  let connection = FakeRelayConnection::new()
  listener.push(connection)
  let engine = fake_relay_engine(listener~, fn() { 0UL })
  engine.cycle()
  assert_eq(engine.connections.length(), 1)
  let mut closed_immediately = 0
  engine.close(fn(c) {
    closed_immediately = closed_immediately + 1
    @native_transport.ConnectionOps::close_connection(c, 0)
  })
  assert_eq(closed_immediately, 1)
  assert_true(engine.core.closed())
  assert_true(engine.connections.is_empty())
  assert_true(listener.closed)
  let second_close = Ref(0)
  engine.close(fn(_c) { second_close.val = second_close.val + 1 })
  assert_eq(second_close.val, 0)
}
