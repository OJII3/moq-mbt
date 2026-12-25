///|
priv struct RelayHarness {
  core : RelayCore
  transport : @test_support.ScriptedTransport
  driver : @driver.SessionDriver[@test_support.ScriptedTransport]
  clock : Ref[UInt64]
  id : Int64
  closed : Ref[Bool]
}

///|
fn RelayHarness::new() -> RelayHarness {
  let clock : Ref[UInt64] = Ref(0UL)
  let closed : Ref[Bool] = Ref(false)
  let transport = @test_support.ScriptedTransport::new()
  let session = relay_session().unwrap()
  session.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  let driver = @driver.SessionDriver::new(
    transport,
    session,
    @driver.SessionDriverConfig::default(),
  )
  driver.set_clock(fn() { clock.val })
  let operations = driver.operations()
  let port = RelayConnectionPort::new(
    operations~,
    failed=fn() { driver.failed() },
    receive=fn(event) { driver.receive(event) },
    tick=fn() { driver.tick() },
    next_deadline_ms=fn() { driver.next_deadline_ms() },
    take_notices=fn() { driver.take_notices() },
    take_opened_streams=fn() { driver.take_opened_streams() },
    close=fn() { closed.val = true },
  )
  let core = RelayCore::new(RelayConfig::default())
  let id = core.add_connection(port).unwrap()
  { core, transport, driver, clock, id, closed, }
}

///|
fn RelayHarness::complete_control_open(self : RelayHarness) -> Unit raise {
  assert_true(self.transport.complete_open(Opened(StreamId(10))))
  ignore(self.transport.complete_send(StreamId(10), Written))
}

///|
fn RelayHarness::connect(self : RelayHarness) -> Unit raise {
  self.core.connected(self.id, Some((true, 65535)))
  self.complete_control_open()
  self.driver.receive(InboundStreamStarted(StreamId(11), Unidirectional))
  self.driver.receive(
    StreamData(StreamId(11), @protocol.encode_setup({ options: [], }).unwrap()),
  )
  self.core.cycle(self.clock.val)
  ignore(self.transport.take_calls())
}

///|
fn RelayHarness::peer_publish(
  self : RelayHarness,
  stream : Int64,
  request_id : UInt64,
  track : @protocol.TrackName,
) -> Unit {
  self.driver.receive(InboundStreamStarted(StreamId(stream), Bidirectional))
  self.driver.receive(
    StreamData(
      StreamId(stream),
      @protocol.encode_publish({
        request_id,
        track,
        track_alias: 1UL,
        parameters: [],
        properties: b"",
      }).unwrap(),
    ),
  )
}

///|
fn RelayHarness::peer_subscribe(
  self : RelayHarness,
  stream : Int64,
  request_id : UInt64,
  track : @protocol.TrackName,
  parameters~ : Array[@protocol.MessageParameter] = [],
) -> Unit {
  self.driver.receive(InboundStreamStarted(StreamId(stream), Bidirectional))
  self.driver.receive(
    StreamData(
      StreamId(stream),
      @protocol.encode_subscribe({ request_id, track, parameters, }).unwrap(),
    ),
  )
}

///|
fn RelayHarness::saw_send_on(self : RelayHarness, stream : Int64) -> Bool {
  let calls = self.transport.take_calls()
  for call in calls {
    match call {
      Send(StreamId(id), _, _) => if id == stream { return true }
      _ => ()
    }
  }
  false
}

///|
test "scripted relay accepts PUBLISH and SUBSCRIBE without network I/O" {
  let harness = RelayHarness::new()
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(harness.clock.val)
  assert_true(harness.core.tracks.contains(track_key(track)))
  assert_eq(harness.core.tracks[track_key(track)].publishers.length(), 1)
  harness.peer_subscribe(41, 2UL, track)
  harness.core.cycle(harness.clock.val)
  assert_eq(harness.core.tracks[track_key(track)].links.length(), 1)
  assert_true(harness.saw_send_on(41))
}

///|
test "scripted relay expires rendezvous subscription at injected deadline" {
  let harness = RelayHarness::new()
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_subscribe(40, 0UL, track, parameters=[
    { kind: 0x04UL, value: VarInt(100UL), },
  ])
  harness.core.cycle(1000UL)
  assert_eq(harness.core.pending_subscriptions.length(), 1)
  assert_eq(harness.core.next_deadline_ms(), Some(1100UL))
  harness.core.cycle(1099UL)
  assert_eq(harness.core.pending_subscriptions.length(), 1)
  harness.core.cycle(1100UL)
  assert_eq(harness.core.pending_subscriptions.length(), 0)
  assert_true(harness.saw_send_on(40))
}

///|
test "scripted relay closes the connection port during cleanup" {
  let harness = RelayHarness::new()
  harness.connect()
  harness.core.transport_closed(harness.id)
  harness.core.cycle(harness.clock.val)
  assert_false(harness.core.connection_exists(harness.id))
  assert_true(harness.closed.val)
}

///|
test "scripted relay cleans up a connection without datagram capability" {
  let harness = RelayHarness::new()
  harness.core.connected(harness.id, None)
  harness.core.cycle(harness.clock.val)
  assert_false(harness.core.connection_exists(harness.id))
  assert_true(harness.closed.val)
}

///|
test "scripted relay close is idempotent and releases deadlines" {
  let harness = RelayHarness::new()
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_subscribe(40, 0UL, track, parameters=[
    { kind: 0x04UL, value: VarInt(100UL), },
  ])
  harness.core.cycle(1000UL)
  assert_eq(harness.core.next_deadline_ms(), Some(1100UL))
  harness.core.close()
  harness.core.close()
  assert_true(harness.core.closed())
  assert_true(harness.closed.val)
  assert_false(harness.core.connection_exists(harness.id))
  assert_eq(harness.core.next_deadline_ms(), None)
}
