///|
fn p7_feed_object_stream(
  harness : RelayHarness,
  stream : Int64,
  frames : Array[@protocol.SubgroupFrame],
) -> Unit {
  let header = test_object_header(1UL, 0UL)
  ignore(
    harness.driver.receive(
      InboundStreamStarted(StreamId(stream), Unidirectional),
    ),
  )
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(stream),
        @protocol.encode_subgroup_stream(header, frames).unwrap(),
      ),
    ),
  )
}

///|
test "per-connection buffer budget retires a pending-open target" {
  let config = {
    ..RelayConfig::default(),
    max_buffered_bytes_per_destination: 1000UL,
    max_buffered_bytes_total: 1000UL,
    max_buffered_bytes_per_connection: 40UL,
  }
  let harness = RelayHarness::new(config~)
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  harness.peer_subscribe(41, 2UL, track)
  harness.core.cycle(0UL)
  p7_feed_object_stream(harness, 50, [
    test_object_frame(0UL, Bytes::make(20, b'a')),
    test_object_frame(1UL, Bytes::make(20, b'b')),
  ])
  harness.core.cycle(0UL)
  let conn = harness.core.connections.get(harness.id).unwrap()
  assert_eq(conn.targets.length(), 0)
  assert_eq(conn.buffered_bytes, 0UL)
  let stats = harness.core.stats()
  assert_eq(stats.buffered_bytes, 0UL)
  assert_eq(stats.link_overflows, 1UL)
  assert_eq(stats.dropped_frames, 0UL)
  assert_true(harness.core.connection_active(harness.id))
}

///|
test "per-connection buffer budget applies to opened link queues" {
  let config = {
    ..RelayConfig::default(),
    max_buffered_bytes_per_destination: 1000UL,
    max_buffered_bytes_total: 1000UL,
    max_buffered_bytes_per_connection: 40UL,
    max_link_queued_bytes: 1000UL,
    link_overflow_policy: DropFrames,
  }
  let harness = RelayHarness::new(config~)
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  harness.peer_subscribe(41, 2UL, track)
  harness.core.cycle(0UL)
  // One pending-open target frame holds 36 bytes on this connection.
  p7_feed_object_stream(harness, 50, [
    test_object_frame(0UL, Bytes::make(20, b'a')),
  ])
  harness.core.cycle(0UL)
  let conn = harness.core.connections.get(harness.id).unwrap()
  let target = conn.targets.get(1L).unwrap()
  assert_eq(target.buffered_bytes, 36UL)
  // The opened-stream send queue is charged to the same per-connection budget:
  // 36 + 17 bytes exceeds 40, so DropFrames discards the new frame.
  assert_false(
    harness.core.enqueue_target_frame(
      target,
      test_object_frame(1UL, b"x"),
      true,
    ),
  )
  assert_eq(conn.targets.length(), 1)
  assert_eq(target.buffered_bytes, 36UL)
  assert_eq(conn.buffered_bytes, 36UL)
  let stats = harness.core.stats()
  assert_eq(stats.dropped_frames, 1UL)
  assert_eq(stats.link_overflows, 1UL)
  assert_eq(stats.buffered_bytes, 36UL)
  assert_true(harness.core.connection_active(harness.id))
}

///|
test "per-connection buffer budget aborts a relayed upstream FETCH job" {
  let config = {
    ..RelayConfig::default(),
    max_buffered_bytes_per_destination: 1000UL,
    max_buffered_bytes_total: 1000UL,
    max_buffered_bytes_per_connection: 32UL,
  }
  let harness = RelayHarness::new(config~)
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  let conn = harness.core.connections.get(harness.id).unwrap()
  let hub = harness.core.tracks.get(track_key(track)).unwrap()
  let token = @session.InboundRequest::new(8UL, 51)
  assert_true(
    harness.core.start_upstream_fetch(
      conn,
      token,
      hub,
      track_key(track),
      { group: 0UL, object: 0UL, },
      { group: 0UL, object: 4UL, },
      [],
    ),
  )
  assert_true(harness.transport.complete_open(Opened(StreamId(60))))
  harness.core.cycle(0UL)
  let job_id = conn.downstream_fetch_jobs.get(RequestId(8UL)).unwrap()
  let job = harness.core.upstream_fetches.get(job_id).unwrap()
  let upstream_request = job.upstream_request_id
  job.downstream_accepted = true
  assert_false(job.downstream_stream_open)
  ignore(harness.transport.take_calls())
  let small = @protocol.FetchObject::{
    group_id: 0UL,
    subgroup_id: Some(0UL),
    object_id: 0UL,
    publisher_priority: 0,
    datagram_forwarding: false,
    properties: b"",
    payload: b"1234",
  }
  harness.core.handle_upstream_fetch_object(conn, upstream_request, small)
  assert_eq(job.buffered_bytes, 20UL)
  assert_eq(conn.buffered_bytes, 20UL)
  let big = @protocol.FetchObject::{
    ..small,
    object_id: 1UL,
    payload: b"12345678",
  }
  harness.core.handle_upstream_fetch_object(conn, upstream_request, big)
  assert_eq(harness.core.upstream_fetches.length(), 0)
  assert_true(job.closed)
  assert_eq(conn.buffered_bytes, 0UL)
  assert_eq(harness.core.stats().buffered_bytes, 0UL)
  assert_eq(harness.core.stats().link_overflows, 0UL)
  let calls = harness.transport.take_calls()
  assert_true(transport_has_abort_on(calls, 60))
}

///|
test "per-connection buffer budget aggregates target and FETCH job buffers" {
  let config = {
    ..RelayConfig::default(),
    max_buffered_bytes_per_destination: 1000UL,
    max_buffered_bytes_total: 1000UL,
    max_buffered_bytes_per_connection: 40UL,
  }
  let harness = RelayHarness::new(config~)
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  harness.peer_subscribe(41, 2UL, track)
  harness.core.cycle(0UL)
  // A relayed FETCH job on this downstream connection buffers 16 bytes.
  let token = @session.InboundRequest::new(8UL, 52)
  let (conn, job) = harness.start_test_upstream_fetch(track, token)
  let upstream_request = job.upstream_request_id
  job.downstream_accepted = true
  let small = @protocol.FetchObject::{
    group_id: 0UL,
    subgroup_id: Some(0UL),
    object_id: 0UL,
    publisher_priority: 0,
    datagram_forwarding: false,
    properties: b"",
    payload: b"",
  }
  harness.core.handle_upstream_fetch_object(conn, upstream_request, small)
  assert_eq(job.buffered_bytes, 16UL)
  assert_eq(conn.buffered_bytes, 16UL)
  // A 36-byte pending-open target frame on the same connection would exceed
  // the 40-byte budget, so the target is retired and the job's bytes remain.
  p7_feed_object_stream(harness, 50, [
    test_object_frame(0UL, Bytes::make(20, b'a')),
  ])
  harness.core.cycle(0UL)
  assert_eq(conn.targets.length(), 0)
  assert_false(job.closed)
  assert_eq(job.buffered_bytes, 16UL)
  assert_eq(conn.buffered_bytes, 16UL)
  assert_eq(harness.core.stats().buffered_bytes, 16UL)
  assert_eq(harness.core.stats().link_overflows, 1UL)
  assert_true(harness.core.connection_active(harness.id))
}

///|
test "pending-open overflow ignores DropFrames and retires the target" {
  let config = {
    ..RelayConfig::default(),
    max_buffered_bytes_per_destination: 1UL,
    link_overflow_policy: DropFrames,
  }
  let harness = RelayHarness::new(config~)
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  harness.peer_subscribe(41, 2UL, track)
  harness.core.cycle(0UL)
  p7_feed_object_stream(harness, 50, [test_object_frame(0UL, b"a")])
  harness.core.cycle(0UL)
  let conn = harness.core.connections.get(harness.id).unwrap()
  assert_eq(conn.targets.length(), 0)
  let stats = harness.core.stats()
  assert_eq(stats.link_overflows, 1UL)
  assert_eq(stats.dropped_frames, 0UL)
  assert_eq(stats.buffered_bytes, 0UL)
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
  assert_true(failures[0] is DriverFailed(_))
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
