///|
fn decode_fetch_data_frames(
  stream_bytes : Bytes,
) -> Array[@protocol.FetchDataFrame] {
  let frames : Array[@protocol.FetchDataFrame] = []
  match @protocol.decode_fetch_header(stream_bytes) {
    Complete(_, header_bytes) => {
      let decoder = @protocol.FetchDataDecoder::new(Ascending)
      let mut remaining = stream_bytes[header_bytes:].to_owned()
      while !remaining.is_empty() {
        match decoder.decode_next(remaining) {
          Complete(frame, frame_bytes) => {
            frames.push(frame)
            remaining = remaining[frame_bytes:].to_owned()
          }
          _ => break
        }
      }
    }
    _ => ()
  }
  frames
}

///|
test "FETCH FILL_TIMEOUT zero serves cache and reports timed-out gaps" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track, parameters=[LargestObject(0UL, 2UL)])
  core.cycle(0UL)
  ignore(
    publisher.driver.receive(InboundStreamStarted(StreamId(60), Unidirectional)),
  )
  ignore(
    publisher.driver.receive(
      StreamData(
        StreamId(60),
        @protocol.encode_subgroup_stream(test_object_header(1UL, 0UL), [
          test_object_frame(0UL, b"zero"),
          test_object_frame(1UL, b"one"),
        ]).unwrap(),
      ),
    ),
  )
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  sub.fetch_with_parameters(50, 4UL, track, [
    FillTimeout(0UL),
    LocationFilter(AbsoluteRange(0UL, 0UL, 0UL, 2UL)),
  ])
  core.cycle(0UL)
  assert_eq(transport_open_count(publisher.transport.take_calls()), 0)
  let calls = sub.transport.take_calls()
  match transport_fetch_ok(calls, 50) {
    Some(response) => {
      assert_eq(response.end_location, { group: 0UL, object: 2UL, })
      assert_eq(response.end_of_track, 0)
    }
    None => fail("expected FETCH_OK")
  }
  assert_true(sub.transport.complete_open(Opened(StreamId(70))))
  core.cycle(0UL)
  let data_calls = sub.transport.take_calls()
  let frames = decode_fetch_data_frames(transport_stream_bytes(data_calls, 70))
  assert_eq(frames.length(), 3)
  match frames[0] {
    FetchDataObject(object) => {
      assert_eq(object.group_id, 0UL)
      assert_eq(object.object_id, 0UL)
    }
    _ => fail("expected first cached object")
  }
  match frames[1] {
    FetchDataObject(object) => assert_eq(object.object_id, 1UL)
    _ => fail("expected second cached object")
  }
  match frames[2] {
    FetchDataRangeEnd(range_end) => {
      assert_eq(range_end.group_id, 0UL)
      assert_eq(range_end.object_id, 2UL)
      assert_eq(range_end.kind, EndOfTimedOutRange)
    }
    _ => fail("expected timed-out range marker")
  }
  assert_eq(transport_fin_count(data_calls, 70), 1)
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "FETCH FILL_TIMEOUT zero with known largest emits marker-only stream" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track, parameters=[LargestObject(0UL, 2UL)])
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  sub.fetch_with_parameters(50, 4UL, track, [
    FillTimeout(0UL),
    LocationFilter(AbsoluteRange(0UL, 0UL, 0UL, 2UL)),
  ])
  core.cycle(0UL)
  let calls = sub.transport.take_calls()
  match transport_fetch_ok(calls, 50) {
    Some(response) =>
      assert_eq(response.end_location, { group: 0UL, object: 2UL, })
    None => fail("expected FETCH_OK")
  }
  assert_true(sub.transport.complete_open(Opened(StreamId(70))))
  core.cycle(0UL)
  let data_calls = sub.transport.take_calls()
  let frames = decode_fetch_data_frames(transport_stream_bytes(data_calls, 70))
  assert_eq(frames.length(), 1)
  match frames[0] {
    FetchDataRangeEnd(range_end) => {
      assert_eq(range_end.group_id, 0UL)
      assert_eq(range_end.object_id, 2UL)
      assert_eq(range_end.kind, EndOfTimedOutRange)
    }
    _ => fail("expected timed-out range marker")
  }
  assert_eq(transport_fin_count(data_calls, 70), 1)
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "FETCH FILL_TIMEOUT zero without largest rejects INVALID_RANGE" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  sub.fetch_with_parameters(50, 4UL, track, [
    FillTimeout(0UL),
    LocationFilter(AbsoluteRange(0UL, 0UL, 0UL, 2UL)),
  ])
  core.cycle(0UL)
  let calls = sub.transport.take_calls()
  assert_true(
    transport_has_request_error(
      calls, 50, @protocol.request_error_invalid_range,
    ),
  )
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "fill fetch FILL_TIMEOUT zero reports timed-out gaps" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track, parameters=[LargestObject(0UL, 2UL)])
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  sub.subscribe(42, 2UL, track, parameters=[
    FillParameters([
      FillTimeout(0UL),
      LocationFilter(AbsoluteRange(0UL, 0UL, 0UL, 2UL)),
    ]),
  ])
  core.cycle(0UL)
  let calls = sub.transport.take_calls()
  assert_true(transport_subscribe_ok(calls, 42) is Some(_))
  assert_true(sub.transport.complete_open(Opened(StreamId(70))))
  core.cycle(0UL)
  let data_calls = sub.transport.take_calls()
  let frames = decode_fetch_data_frames(transport_stream_bytes(data_calls, 70))
  assert_eq(frames.length(), 1)
  match frames[0] {
    FetchDataRangeEnd(range_end) => {
      assert_eq(range_end.group_id, 0UL)
      assert_eq(range_end.object_id, 2UL)
      assert_eq(range_end.kind, EndOfTimedOutRange)
    }
    _ => fail("expected timed-out fill range marker")
  }
  assert_eq(transport_fin_count(data_calls, 70), 1)
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "fill fetch without FILL_TIMEOUT keeps unknown gaps" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track, parameters=[LargestObject(0UL, 2UL)])
  core.cycle(0UL)
  ignore(
    publisher.driver.receive(InboundStreamStarted(StreamId(60), Unidirectional)),
  )
  ignore(
    publisher.driver.receive(
      StreamData(
        StreamId(60),
        @protocol.encode_subgroup_stream(test_object_header(1UL, 0UL), [
          test_object_frame(0UL, b"zero"),
        ]).unwrap(),
      ),
    ),
  )
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  sub.subscribe(42, 2UL, track, parameters=[
    FillParameters([LocationFilter(AbsoluteRange(0UL, 0UL, 0UL, 2UL))]),
  ])
  core.cycle(0UL)
  let calls = sub.transport.take_calls()
  assert_true(transport_subscribe_ok(calls, 42) is Some(_))
  assert_true(sub.transport.complete_open(Opened(StreamId(70))))
  core.cycle(0UL)
  let data_calls = sub.transport.take_calls()
  let frames = decode_fetch_data_frames(transport_stream_bytes(data_calls, 70))
  assert_eq(frames.length(), 2)
  match frames[0] {
    FetchDataObject(object) => assert_eq(object.object_id, 0UL)
    _ => fail("expected cached fill object")
  }
  match frames[1] {
    FetchDataRangeEnd(range_end) => {
      assert_eq(range_end.group_id, 0UL)
      assert_eq(range_end.object_id, 2UL)
      assert_eq(range_end.kind, EndOfUnknownRange)
    }
    _ => fail("expected unknown fill range marker")
  }
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "relayed FETCH FILL_TIMEOUT expires after FETCH_OK with a timed-out gap" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  sub.fetch_with_parameters(50, 2UL, track, [
    FillTimeout(1000UL),
    LocationFilter(AbsoluteRange(0UL, 0UL, 0UL, 4UL)),
  ])
  core.cycle(0UL)
  assert_true(publisher.transport.complete_open(Opened(StreamId(60))))
  core.cycle(0UL)
  let sub_conn = core.connections.get(sub.id).unwrap()
  let publisher_conn = core.connections.get(publisher.id).unwrap()
  let job_id = sub_conn.downstream_fetch_jobs.get(RequestId(2UL)).unwrap()
  let job = core.upstream_fetches.get(job_id).unwrap()
  assert_eq(job.fill_timeout_deadline_ms, Some(1000UL))
  core.handle_upstream_fetch_response(publisher_conn, job.upstream_request_id, {
    end_of_track: 0,
    end_location: { group: 0UL, object: 4UL, },
    parameters: [],
    track_properties: b"",
  })
  core.cycle(0UL)
  assert_true(job.downstream_accepted)
  let calls = sub.transport.take_calls()
  match transport_fetch_ok(calls, 50) {
    Some(response) =>
      assert_eq(response.end_location, { group: 0UL, object: 4UL, })
    None => fail("expected FETCH_OK")
  }
  assert_true(sub.transport.complete_open(Opened(StreamId(70))))
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  core.handle_upstream_fetch_object(publisher_conn, job.upstream_request_id, {
    group_id: 0UL,
    subgroup_id: Some(0UL),
    object_id: 0UL,
    publisher_priority: 0,
    datagram_forwarding: false,
    properties: b"",
    payload: b"first",
  })
  core.cycle(0UL)
  let early_calls = sub.transport.take_calls()
  let mut stream_bytes = transport_stream_bytes(early_calls, 70)
  assert_eq(decode_fetch_data_frames(stream_bytes).length(), 1)
  core.cycle(1001UL)
  assert_eq(core.upstream_fetches.length(), 0)
  assert_true(job.closed)
  let publisher_calls = publisher.transport.take_calls()
  assert_true(transport_has_abort_on(publisher_calls, 60))
  let sub_calls = sub.transport.take_calls()
  stream_bytes = stream_bytes + transport_stream_bytes(sub_calls, 70)
  let frames = decode_fetch_data_frames(stream_bytes)
  assert_eq(frames.length(), 2)
  match frames[0] {
    FetchDataObject(object) => assert_eq(object.object_id, 0UL)
    _ => fail("expected first fetch object")
  }
  match frames[1] {
    FetchDataRangeEnd(range_end) => {
      assert_eq(range_end.group_id, 0UL)
      assert_eq(range_end.object_id, 4UL)
      assert_eq(range_end.kind, EndOfTimedOutRange)
    }
    _ => fail("expected timed-out range marker")
  }
  assert_eq(
    transport_fin_count(early_calls, 70) + transport_fin_count(sub_calls, 70),
    1,
  )
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "relayed FETCH FILL_TIMEOUT before acceptance serves cache with timed-out gaps" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track, parameters=[LargestObject(0UL, 4UL)])
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  sub.fetch_with_parameters(50, 2UL, track, [
    FillTimeout(1000UL),
    LocationFilter(AbsoluteRange(0UL, 0UL, 0UL, 4UL)),
  ])
  core.cycle(0UL)
  assert_true(publisher.transport.complete_open(Opened(StreamId(60))))
  core.cycle(0UL)
  ignore(sub.transport.take_calls())
  core.cycle(1001UL)
  assert_eq(core.upstream_fetches.length(), 0)
  let calls = sub.transport.take_calls()
  match transport_fetch_ok(calls, 50) {
    Some(response) =>
      assert_eq(response.end_location, { group: 0UL, object: 4UL, })
    None => fail("expected FETCH_OK from cache fallback")
  }
  assert_true(sub.transport.complete_open(Opened(StreamId(70))))
  core.cycle(0UL)
  let data_calls = sub.transport.take_calls()
  let frames = decode_fetch_data_frames(transport_stream_bytes(data_calls, 70))
  assert_eq(frames.length(), 1)
  match frames[0] {
    FetchDataRangeEnd(range_end) => {
      assert_eq(range_end.group_id, 0UL)
      assert_eq(range_end.object_id, 4UL)
      assert_eq(range_end.kind, EndOfTimedOutRange)
    }
    _ => fail("expected timed-out range marker")
  }
  assert_eq(transport_fin_count(data_calls, 70), 1)
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "explicit FILL_TIMEOUT is capped by max_request_wait_ms" {
  let config = { ..RelayConfig::default(), max_request_wait_ms: 500UL, }
  let core = RelayCore::new(config)
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  sub.fetch_with_parameters(50, 2UL, track, [
    FillTimeout(1000UL),
    LocationFilter(AbsoluteRange(0UL, 0UL, 0UL, 4UL)),
  ])
  core.cycle(0UL)
  assert_true(publisher.transport.complete_open(Opened(StreamId(60))))
  core.cycle(0UL)
  let sub_conn = core.connections.get(sub.id).unwrap()
  let job_id = sub_conn.downstream_fetch_jobs.get(RequestId(2UL)).unwrap()
  let job = core.upstream_fetches.get(job_id).unwrap()
  assert_eq(job.fill_timeout_deadline_ms, Some(500UL))
  assert_eq(core.next_deadline_ms(), Some(500UL))
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}
