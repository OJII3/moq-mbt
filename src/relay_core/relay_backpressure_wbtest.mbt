///|
fn feed_relay_frame(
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
  for object_id = 1UL; object_id < 5UL; object_id = object_id + 1UL {
    feed_relay_frame(
      harness.driver,
      50,
      header,
      Some(object_id - 1UL),
      test_object_frame(object_id, b"x"),
    )
  }
  harness.transport.set_send_acceptance(Retry)
  harness.core.cycle(0UL)
  assert_true(harness.driver.backpressured())
  assert_true(harness.core.connection_active(harness.id))
  assert_true(target.buffered_bytes > 0UL)
  assert_eq(harness.core.stats().dropped_frames, 0UL)
  harness.transport.set_send_acceptance(Accepted)
  harness.driver.pump()
  assert_false(harness.driver.backpressured())
  harness.core.cycle(0UL)
  assert_eq(target.buffered_bytes, 0UL)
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
    feed_relay_frame(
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
test "driver notice overflow in FailSession mode fails the relay connection" {
  let config = {
    ..RelayConfig::default(),
    driver_config: {
      ..@driver.SessionDriverConfig::default(),
      max_pending_notices: 1,
      pending_overflow: FailSession,
    },
  }
  let harness = RelayHarness::new(config~)
  harness.connect()
  let track_a = @protocol.TrackName::from_utf8_field("demo", "video")
  let track_b = @protocol.TrackName::from_utf8_field("demo", "audio")
  harness.peer_publish(40, 0UL, track_a)
  harness.peer_publish(42, 2UL, track_b, track_alias=2UL)
  harness.core.cycle(0UL)
  assert_false(harness.core.connection_exists(harness.id))
  assert_true(harness.closed.val)
  assert_eq(harness.core.stats().driver_failures, 1UL)
  let failures = harness.core.take_failures()
  assert_eq(failures.length(), 1)
  assert_true(failures[0] is DriverFailed(_, _))
}

///|
test "driver notice overflow in Backpressure mode preserves notices" {
  let config = {
    ..RelayConfig::default(),
    driver_config: {
      ..@driver.SessionDriverConfig::default(),
      max_pending_notices: 1,
      pending_overflow: Backpressure,
    },
  }
  let harness = RelayHarness::new(config~)
  harness.connect()
  let track_a = @protocol.TrackName::from_utf8_field("demo", "video")
  let track_b = @protocol.TrackName::from_utf8_field("demo", "audio")
  harness.peer_publish(40, 0UL, track_a)
  harness.peer_publish(42, 2UL, track_b, track_alias=2UL)
  harness.core.cycle(0UL)
  assert_true(harness.core.connection_exists(harness.id))
  assert_true(harness.core.connection_active(harness.id))
  assert_eq(harness.core.stats().driver_failures, 0UL)
  assert_true(harness.core.tracks.contains(track_key(track_a)))
  assert_true(harness.core.tracks.contains(track_key(track_b)))
  assert_true(harness.core.take_failures().is_empty())
}
