///|
fn relay_goaway_bytes(timeout_ms : UInt64) -> Bytes {
  @protocol.encode_goaway({ uri: b"", timeout_ms, }).unwrap()
}

///|
fn send_peer_goaway(
  driver : @driver.SessionDriver[@test_support.ScriptedTransport],
  timeout_ms : UInt64,
) -> Unit {
  ignore(
    driver.receive(StreamData(StreamId(11), relay_goaway_bytes(timeout_ms))),
  )
}

///|
fn transport_has_goaway(
  calls : Array[@test_support.TransportCall],
  stream : Int64,
) -> Bool {
  for call in calls {
    match call {
      Send(StreamId(id), bytes, _) =>
        if id == stream {
          match @protocol.decode_control(bytes) {
            Complete(GoAway(_), _) => return true
            _ => ()
          }
        }
      _ => ()
    }
  }
  false
}

///|
test "peer control GOAWAY still accepts a peer SUBSCRIBE" {
  let harness = RelayHarness::new()
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  send_peer_goaway(harness.driver, 0UL)
  harness.core.cycle(0UL)
  let conn = harness.core.connections.get(harness.id).unwrap()
  assert_true(conn.draining)
  assert_false(transport_has_goaway(harness.transport.take_calls(), 10))
  harness.peer_subscribe(41, 2UL, track)
  harness.core.cycle(0UL)
  assert_eq(harness.core.tracks[track_key(track)].links.length(), 1)
  assert_true(harness.saw_send_on(41))
}

///|
test "peer GOAWAY stops new SUBSCRIBE_TRACKS PUBLISH requests" {
  let core = RelayCore::new(RelayConfig::default())
  let subscriber = RelayPeer::new(core)
  let publisher = RelayPeer::new(core)
  subscriber.connect()
  publisher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  subscriber.publish(
    43,
    4UL,
    @protocol.TrackName::from_utf8_field("demo", "own"),
  )
  core.cycle(0UL)
  send_peer_goaway(subscriber.driver, 0UL)
  core.cycle(0UL)
  subscriber.subscribe_tracks(45, 2UL, { fields: [b"demo"], })
  core.cycle(0UL)
  let conn = core.connections.get(subscriber.id).unwrap()
  assert_true(conn.draining)
  assert_true(conn.outgoing_publishes.is_empty())
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "peer GOAWAY stops new relayed upstream FETCH requests" {
  let core = RelayCore::new(RelayConfig::default())
  let subscriber = RelayPeer::new(core)
  let publisher = RelayPeer::new(core)
  subscriber.connect()
  publisher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  send_peer_goaway(publisher.driver, 0UL)
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  subscriber.fetch(50, 2UL, track, { group: 0UL, object: 0UL, }, {
    group: 0UL,
    object: 5UL,
  })
  core.cycle(0UL)
  assert_eq(core.upstream_fetches.length(), 0)
  let calls = publisher.transport.take_calls()
  assert_eq(transport_open_count(calls), 0)
}

///|
test "request GOAWAY cancels an outgoing PUBLISH request" {
  let core = RelayCore::new(RelayConfig::default())
  let subscriber = RelayPeer::new(core)
  let publisher = RelayPeer::new(core)
  subscriber.connect()
  publisher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  subscriber.subscribe_tracks(45, 2UL, { fields: [b"demo"], })
  core.cycle(0UL)
  let conn = core.connections.get(subscriber.id).unwrap()
  assert_eq(conn.outgoing_publishes.length(), 1)
  let mut request_id = @session.RequestId(0UL)
  for (id, _) in conn.outgoing_publishes {
    request_id = id
  }
  assert_true(subscriber.transport.complete_open(Opened(StreamId(60))))
  core.cycle(0UL)
  ignore(
    subscriber.driver.receive(StreamData(StreamId(60), relay_goaway_bytes(0UL))),
  )
  core.cycle(0UL)
  assert_true(conn.outgoing_publishes.is_empty())
  ignore(request_id)
}

///|
test "relay drain sends GOAWAY and closes after the session drains" {
  let harness = RelayHarness::new()
  harness.connect()
  ignore(harness.transport.take_calls())
  harness.core.drain()
  assert_true(harness.core.draining())
  let conn = harness.core.connections.get(harness.id).unwrap()
  assert_true(conn.goaway_sent)
  let calls = harness.transport.take_calls()
  assert_true(transport_has_goaway(calls, 10))
  assert_true(harness.transport.complete_send(StreamId(10), Written))
  harness.core.cycle(0UL)
  assert_true(harness.core.closed())
  assert_true(harness.closed.val)
  assert_eq(harness.core.take_failures().length(), 0)
}

///|
test "relay drain closes a connection at the GOAWAY deadline" {
  let config = { ..RelayConfig::default(), goaway_timeout_ms: 50UL, }
  let harness = RelayHarness::new(config~)
  harness.connect()
  harness.core.drain()
  let conn = harness.core.connections.get(harness.id).unwrap()
  assert_eq(conn.drain_deadline_ms, Some(50UL))
  assert_eq(harness.core.next_deadline_ms(), Some(50UL))
  harness.core.cycle(49UL)
  assert_false(harness.core.closed())
  harness.core.cycle(50UL)
  assert_true(harness.core.closed())
  assert_true(harness.closed.val)
}

///|
test "relay drain cleans up a connection whose session has not started" {
  let harness = RelayHarness::new()
  assert_true(harness.core.connection_exists(harness.id))
  harness.core.drain()
  assert_true(harness.core.draining())
  let conn = harness.core.connections.get(harness.id).unwrap()
  assert_false(conn.started)
  assert_true(conn.closing)
  harness.core.cycle(0UL)
  assert_false(harness.core.connection_exists(harness.id))
  assert_true(harness.closed.val)
  assert_true(harness.core.closed())
  assert_eq(harness.core.take_failures().length(), 0)
}

///|
test "connected after drain cleans up instead of starting the session" {
  let harness = RelayHarness::new()
  harness.core.drain()
  harness.core.connected(
    harness.id,
    Some({ enabled: true, max_length: 65535, }),
  )
  let conn = harness.core.connections.get(harness.id).unwrap()
  assert_false(conn.started)
  assert_true(conn.closing)
  harness.core.cycle(0UL)
  assert_false(harness.core.connection_exists(harness.id))
  assert_true(harness.closed.val)
  assert_true(harness.core.closed())
}

///|
test "relay drain refuses new connections" {
  let harness = RelayHarness::new()
  harness.connect()
  harness.core.drain()
  let transport = @test_support.ScriptedTransport::new()
  let session = relay_session().unwrap()
  let driver = @driver.SessionDriver::new(
    transport,
    session,
    @driver.SessionDriverConfig::default(),
  )
  let closed : Ref[Bool] = Ref(false)
  let port = relay_test_port(driver, Ref([]), closed)
  assert_true(harness.core.add_connection(port) is None)
  assert_true(closed.val)
}
