///|
fn p5_goaway(timeout_ms : UInt64) -> Bytes {
  @protocol.encode_goaway({ uri: b"", timeout_ms, }).unwrap()
}

///|
fn p5_send_peer_goaway(
  driver : @driver.SessionDriver[@test_support.ScriptedTransport],
  timeout_ms : UInt64,
) -> Unit {
  ignore(driver.receive(StreamData(StreamId(11), p5_goaway(timeout_ms))))
}

///|
fn p5_transport_has_goaway(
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
fn p5_feed_frame(
  driver : @driver.SessionDriver[@test_support.ScriptedTransport],
  stream : Int64,
  header : @protocol.SubgroupHeader,
  previous : UInt64?,
  frame : @protocol.SubgroupFrame,
) -> Unit {
  ignore(
    driver.receive(
      StreamData(
        StreamId(stream),
        @protocol.encode_subgroup_frame(header, previous, frame).unwrap(),
      ),
    ),
  )
}

///|
test "peer control GOAWAY still accepts a peer SUBSCRIBE" {
  let harness = RelayHarness::new()
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  p5_send_peer_goaway(harness.driver, 0UL)
  harness.core.cycle(0UL)
  let conn = harness.core.connections.get(harness.id).unwrap()
  assert_true(conn.draining)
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
  // Keep the subscriber session draining with existing work while the peer
  // sends GOAWAY and then a new SUBSCRIBE_TRACKS request.
  subscriber.publish(
    43,
    4UL,
    @protocol.TrackName::from_utf8_field("demo", "own"),
  )
  core.cycle(0UL)
  p5_send_peer_goaway(subscriber.driver, 0UL)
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
  p5_send_peer_goaway(publisher.driver, 0UL)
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
  ignore(subscriber.driver.receive(StreamData(StreamId(60), p5_goaway(0UL))))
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
  assert_true(p5_transport_has_goaway(calls, 10))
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
  // Draining an unstarted connection schedules cleanup instead of waiting for
  // a GOAWAY it can never send.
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
  // A connection accepted before drain that becomes ready afterwards must not
  // start now; it is cleaned up with the rest of the drain.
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

///|
test "relay cache respects the aggregate cache byte budget" {
  let config = { ..RelayConfig::default(), max_cache_bytes_total: 200UL, }
  let harness = RelayHarness::new(config~)
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  harness.peer_subscribe(41, 2UL, track)
  harness.core.cycle(0UL)
  let header = test_object_header(1UL, 0UL)
  ignore(
    harness.driver.receive(InboundStreamStarted(StreamId(50), Unidirectional)),
  )
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(50),
        @protocol.encode_subgroup_stream(header, [
          test_object_frame(0UL, Bytes::make(100, b'a')),
          test_object_frame(1UL, Bytes::make(100, b'b')),
        ]).unwrap(),
      ),
    ),
  )
  harness.core.cycle(0UL)
  let stats = harness.core.stats()
  assert_true(stats.cache_bytes <= 200UL)
  assert_eq(stats.cache_rejected_objects, 1UL)
  let hub = harness.core.tracks[track_key(track)]
  assert_eq(harness.core.tracks[track_key(track)].cache.objects.length(), 1)
  // The rejected second Object still advances the Largest Published Location,
  // so status and subscribe responses do not report the stale cached Object.
  assert_eq(hub.cache.tail, Some((0UL, 1UL)))
  let response = track_status_response(hub, [])
  match response.parameters {
    [{ kind: 0x09UL, value: Location(group_id, object_id), }] => {
      assert_eq(group_id, 0UL)
      assert_eq(object_id, 1UL)
    }
    _ => fail("missing largest location parameter")
  }
}

///|
test "relay cache checks the aggregate budget on replacement growth" {
  let config = { ..RelayConfig::default(), max_cache_bytes_total: 200UL, }
  let harness = RelayHarness::new(config~)
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  harness.peer_subscribe(41, 2UL, track)
  harness.core.cycle(0UL)
  let key = cache_object_key(0UL, 0UL)
  // First Object fits: 64 bytes of overhead + 50 payload bytes.
  let header = test_object_header(1UL, 0UL)
  ignore(
    harness.driver.receive(InboundStreamStarted(StreamId(50), Unidirectional)),
  )
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(50),
        @protocol.encode_subgroup_stream(header, [
          test_object_frame(0UL, Bytes::make(50, b'a')),
        ]).unwrap(),
      ),
    ),
  )
  harness.core.cycle(0UL)
  assert_eq(harness.core.stats().cache_bytes, 114UL)
  // Replacing the same location with a larger payload would grow the
  // aggregate cache past 200 bytes, so the replacement is rejected and the
  // existing cached Object stays in place.
  let larger = { ..header, subgroup_id_mode: Explicit(1UL), }
  ignore(
    harness.driver.receive(InboundStreamStarted(StreamId(51), Unidirectional)),
  )
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(51),
        @protocol.encode_subgroup_stream(larger, [
          test_object_frame(0UL, Bytes::make(150, b'b')),
        ]).unwrap(),
      ),
    ),
  )
  harness.core.cycle(0UL)
  let hub = harness.core.tracks[track_key(track)]
  assert_eq(harness.core.stats().cache_rejected_objects, 1UL)
  assert_eq(harness.core.stats().cache_bytes, 114UL)
  assert_eq(hub.cache.objects.length(), 1)
  assert_eq(hub.cache.objects[key].payload.length(), 50)
  assert_eq(hub.cache.tail, Some((0UL, 0UL)))
  // A smaller replacement frees aggregate budget and is retained.
  let smaller = { ..header, subgroup_id_mode: Explicit(2UL), }
  ignore(
    harness.driver.receive(InboundStreamStarted(StreamId(52), Unidirectional)),
  )
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(52),
        @protocol.encode_subgroup_stream(smaller, [
          test_object_frame(0UL, Bytes::make(10, b'c')),
        ]).unwrap(),
      ),
    ),
  )
  harness.core.cycle(0UL)
  let hub = harness.core.tracks[track_key(track)]
  assert_eq(harness.core.stats().cache_rejected_objects, 1UL)
  assert_eq(harness.core.stats().cache_bytes, 74UL)
  assert_eq(hub.cache.objects[key].payload.length(), 10)
  assert_eq(hub.cache.tail, Some((0UL, 0UL)))
}

///|
test "relay aggregate buffer budget retires a target that would exceed it" {
  let config = {
    ..RelayConfig::default(),
    max_buffered_bytes_per_destination: 1000UL,
    max_buffered_bytes_total: 40UL,
  }
  let harness = RelayHarness::new(config~)
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  harness.peer_subscribe(41, 2UL, track)
  harness.core.cycle(0UL)
  let header = test_object_header(1UL, 0UL)
  ignore(
    harness.driver.receive(InboundStreamStarted(StreamId(50), Unidirectional)),
  )
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(50),
        @protocol.encode_subgroup_stream(header, [
          test_object_frame(0UL, Bytes::make(20, b'a')),
          test_object_frame(1UL, Bytes::make(20, b'b')),
        ]).unwrap(),
      ),
    ),
  )
  harness.core.cycle(0UL)
  let conn = harness.core.connections.get(harness.id).unwrap()
  assert_eq(conn.targets.length(), 0)
  let stats = harness.core.stats()
  assert_eq(stats.buffered_bytes, 0UL)
  assert_eq(stats.link_overflows, 1UL)
  assert_true(harness.core.connection_active(harness.id))
}

///|
test "slow subscriber backpressure queues frames and resumes without closing" {
  let config = {
    ..RelayConfig::default(),
    driver_config: {
      ..@driver.SessionDriverConfig::default(),
      max_pending_actions: 1,
    },
  }
  let harness = RelayHarness::new(config~)
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  harness.peer_subscribe(41, 2UL, track)
  harness.core.cycle(0UL)
  ignore(harness.transport.take_calls())
  let header = test_object_header(1UL, 0UL)
  ignore(
    harness.driver.receive(InboundStreamStarted(StreamId(50), Unidirectional)),
  )
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(50),
        @protocol.encode_subgroup_stream(header, [test_object_frame(0UL, b"a")]).unwrap(),
      ),
    ),
  )
  harness.core.cycle(0UL)
  assert_true(harness.transport.complete_open(Opened(StreamId(70))))
  harness.core.cycle(0UL)
  let target = harness.core.connections.get(harness.id).unwrap().targets
    .get(1L)
    .unwrap()
  // Feed later frames while the driver is still accepting so their notices
  // are queued, then refuse sends so the first forwarded frame fills the
  // pending action limit and the driver reports backpressure.
  for object_id = 1UL; object_id < 5UL; object_id = object_id + 1UL {
    p5_feed_frame(
      harness.driver,
      50,
      header,
      Some(object_id - 1UL),
      test_object_frame(object_id, b"x"),
    )
  }
  harness.transport.script_send(Retry)
  harness.transport.script_send(Retry)
  harness.transport.script_send(Retry)
  harness.transport.script_send(Retry)
  harness.core.cycle(0UL)
  assert_true(harness.driver.backpressured())
  assert_true(harness.core.connection_active(harness.id))
  assert_true(target.buffered.length() > 0)
  assert_eq(harness.core.stats().dropped_frames, 0UL)
  // Transport progress clears backpressure; the queued frames then drain.
  for attempt = 0; attempt < 10; attempt = attempt + 1 {
    ignore(attempt)
    harness.driver.pump()
  }
  assert_false(harness.driver.backpressured())
  harness.core.cycle(0UL)
  assert_true(target.buffered.is_empty())
  assert_true(harness.core.connection_active(harness.id))
  assert_eq(harness.core.stats().dropped_frames, 0UL)
}

///|
test "link overflow policy drops frames and keeps the subscriber connection" {
  let config = {
    ..RelayConfig::default(),
    max_link_queued_bytes: 1UL,
    link_overflow_policy: DropFrames,
  }
  let harness = RelayHarness::new(config~)
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  harness.peer_subscribe(41, 2UL, track)
  harness.core.cycle(0UL)
  let header = test_object_header(1UL, 0UL)
  ignore(
    harness.driver.receive(InboundStreamStarted(StreamId(50), Unidirectional)),
  )
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(50),
        @protocol.encode_subgroup_stream(header, [test_object_frame(0UL, b"a")]).unwrap(),
      ),
    ),
  )
  harness.core.cycle(0UL)
  assert_true(harness.transport.complete_open(Opened(StreamId(70))))
  harness.core.cycle(0UL)
  for object_id = 1UL; object_id < 4UL; object_id = object_id + 1UL {
    p5_feed_frame(
      harness.driver,
      50,
      header,
      Some(object_id - 1UL),
      test_object_frame(object_id, b"x"),
    )
  }
  harness.core.cycle(0UL)
  let conn = harness.core.connections.get(harness.id).unwrap()
  assert_eq(conn.targets.length(), 1)
  let stats = harness.core.stats()
  assert_eq(stats.dropped_frames, 3UL)
  assert_eq(stats.link_overflows, 3UL)
  assert_true(harness.core.connection_active(harness.id))
}

///|
test "datagram length overflow is recorded for the publisher side" {
  let harness = RelayHarness::new()
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  harness.peer_subscribe(41, 2UL, track)
  harness.core.cycle(0UL)
  ignore(
    harness.driver.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=0),
    ),
  )
  let datagram = @protocol.ObjectDatagram::{
    track_alias: 1UL,
    group_id: 0UL,
    object_id: 0UL,
    publisher_priority: None,
    end_of_group: false,
    properties: b"",
    status: Normal,
    payload: b"x",
  }
  ignore(
    harness.driver.receive(
      DatagramReceived(@protocol.encode_object_datagram(datagram).unwrap()),
    ),
  )
  harness.core.cycle(0UL)
  let stats = harness.core.stats()
  assert_eq(stats.dropped_datagrams, 1UL)
  let failures = harness.core.take_failures()
  assert_eq(failures.length(), 1)
  assert_true(failures[0] is DroppedDatagram(_, _, DatagramTooLarge(_, _)))
  assert_true(harness.core.connection_active(harness.id))
}

///|
test "session error classification separates stale and unexpected failures" {
  let harness = RelayHarness::new()
  harness.connect()
  harness.core.record_session_error(harness.id, SubscriptionNotAccepted)
  assert_eq(harness.core.stats().stale_session_errors, 1UL)
  assert_eq(harness.core.stats().unexpected_session_errors, 0UL)
  assert_true(harness.core.take_failures().is_empty())
  harness.core.record_session_error(harness.id, DatagramTooLarge(4, 2))
  assert_eq(harness.core.stats().unexpected_session_errors, 1UL)
  let failures = harness.core.take_failures()
  assert_eq(failures.length(), 1)
  assert_true(failures[0] is UnexpectedSessionError(_, DatagramTooLarge(_, _)))
}

///|
test "failed driver notices are discarded and counted as a driver failure" {
  let harness = RelayHarness::new()
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  // Queue a notice that would create the track, then fail the driver before
  // the core drains it.
  ignore(harness.driver.receive(TransportFailed(Unavailable)))
  harness.core.cycle(0UL)
  assert_false(harness.core.tracks.contains(track_key(track)))
  assert_false(harness.core.connection_exists(harness.id))
  assert_true(harness.closed.val)
  assert_true(harness.driver.take_notices().is_empty())
  let stats = harness.core.stats()
  assert_eq(stats.driver_failures, 1UL)
  let failures = harness.core.take_failures()
  assert_eq(failures.length(), 1)
  assert_true(failures[0] is DriverFailed(_))
}

///|
test "fatal transport send fails the driver and is reported by the relay" {
  let harness = RelayHarness::new()
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  harness.peer_subscribe(41, 2UL, track)
  harness.core.cycle(0UL)
  let header = test_object_header(1UL, 0UL)
  ignore(
    harness.driver.receive(InboundStreamStarted(StreamId(50), Unidirectional)),
  )
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(50),
        @protocol.encode_subgroup_stream(header, [test_object_frame(0UL, b"a")]).unwrap(),
      ),
    ),
  )
  harness.core.cycle(0UL)
  assert_true(harness.transport.complete_open(Opened(StreamId(70))))
  harness.transport.script_send(Fatal(Unavailable))
  harness.core.cycle(0UL)
  assert_true(harness.driver.failed())
  assert_false(harness.core.connection_exists(harness.id))
  assert_eq(harness.core.stats().driver_failures, 1UL)
  let failures = harness.core.take_failures()
  assert_true(failures[0] is DriverFailed(_))
}

///|
test "relay config carries component configs and filter range option" {
  let config = { ..RelayConfig::default(), max_filter_ranges: 128UL, }
  let setup = relay_setup(config)
  assert_eq(setup.options[0].kind, 6UL)
  assert_eq(setup.options[0].value, Integer(128UL))
  assert_eq(config.session_config, @session.SessionConfig::default())
  assert_eq(config.driver_config, @driver.SessionDriverConfig::default())
  assert_eq(config.transport_config, @transport.TransportConfig::default())
}
