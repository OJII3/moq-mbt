///|
test "malformed track terminates downstream subscription with MALFORMED_TRACK" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  ignore(sub.transport.take_calls())
  feed_test_object(publisher, 60, 0UL, 0UL, b"a")
  core.cycle(0UL)
  assert_true(sub.transport.complete_open(Opened(StreamId(70))))
  core.cycle(0UL)
  ignore(sub.transport.take_calls())
  let hub = core.tracks[track_key(track)]
  assert_eq(hub.cache.objects.length(), 1)
  let second_header = {
    ..test_object_header(1UL, 0UL),
    subgroup_id_mode: Explicit(1UL),
  }
  ignore(
    publisher.driver.receive(InboundStreamStarted(StreamId(61), Unidirectional)),
  )
  ignore(
    publisher.driver.receive(
      StreamData(
        StreamId(61),
        @protocol.encode_subgroup_stream(second_header, [
          test_object_frame(0UL, b"b"),
        ]).unwrap(),
      ),
    ),
  )
  core.cycle(0UL)
  assert_eq(hub.cache.objects.length(), 1)
  assert_eq(hub.cache.objects[cache_object_key(0UL, 0UL)].payload, b"a")
  assert_true(hub.publishers.is_empty())
  assert_true(hub.links.is_empty())
  let publisher_conn = core.connections.get(publisher.id).unwrap()
  assert_true(publisher_conn.publishers.is_empty())
  let sub_calls = sub.transport.take_calls()
  assert_eq(
    transport_publish_done_code(sub_calls, 42),
    Some(@protocol.publish_done_malformed_track),
  )
  assert_eq(
    transport_abort_code(sub_calls, 70),
    Some(@protocol.stream_reset_malformed_track),
  )
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "malformed track resets fill fetch streams with MALFORMED_TRACK" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = relay_peer_with_driver_config(core, {
    ..@driver.SessionDriverConfig::default(),
    max_in_flight_sends: 1,
    max_pending_actions: 1,
  })
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track, parameters=[LargestObject(0UL, 5UL)])
  core.cycle(0UL)
  let frames : Array[@protocol.SubgroupFrame] = []
  for index = 0; index < 6; index = index + 1 {
    frames.push(test_object_frame(index.to_uint64(), b"a"))
  }
  ignore(
    publisher.driver.receive(InboundStreamStarted(StreamId(60), Unidirectional)),
  )
  ignore(
    publisher.driver.receive(
      StreamData(
        StreamId(60),
        @protocol.encode_subgroup_stream(test_object_header(1UL, 0UL), frames).unwrap(),
      ),
    ),
  )
  core.cycle(0UL)
  assert_eq(core.tracks[track_key(track)].cache.objects.length(), 6)
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  sub.subscribe(42, 2UL, track, parameters=[
    FillParameters([LocationFilter(AbsoluteRange(0UL, 0UL, 0UL, 5UL))]),
  ])
  core.cycle(0UL)
  let sub_calls = sub.transport.take_calls()
  assert_true(transport_subscribe_ok(sub_calls, 42) is Some(_))
  assert_true(sub.transport.complete_send(StreamId(42), Written))
  sub.driver.pump()
  core.cycle(0UL)
  assert_true(sub.transport.complete_open(Opened(StreamId(70))))
  core.cycle(0UL)
  let sub_conn = core.connections.get(sub.id).unwrap()
  assert_true(sub_conn.fill_request_links.contains(RequestId(2UL)))
  ignore(sub.transport.take_calls())
  let second_header = {
    ..test_object_header(1UL, 0UL),
    subgroup_id_mode: Explicit(1UL),
  }
  ignore(
    publisher.driver.receive(InboundStreamStarted(StreamId(61), Unidirectional)),
  )
  ignore(
    publisher.driver.receive(
      StreamData(
        StreamId(61),
        @protocol.encode_subgroup_stream(second_header, [
          test_object_frame(0UL, b"b"),
        ]).unwrap(),
      ),
    ),
  )
  core.cycle(0UL)
  let mut calls = sub.transport.take_calls()
  let mut rounds = 0
  while rounds < 50 && transport_abort_code(calls, 70) is None {
    if sub.transport.complete_send(StreamId(70), Written) {
      sub.driver.pump()
    }
    core.cycle(0UL)
    calls = calls + sub.transport.take_calls()
    rounds = rounds + 1
  }
  assert_eq(
    transport_abort_code(calls, 70),
    Some(@protocol.stream_reset_malformed_track),
  )
  assert_true(sub_conn.fill_request_links.is_empty())
  assert_true(sub_conn.fill_stream_refs.is_empty())
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "malformed fetch track resets downstream FETCH and cancels upstream" {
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
    LocationFilter(AbsoluteRange(0UL, 0UL, 0UL, 4UL)),
  ])
  core.cycle(0UL)
  assert_true(publisher.transport.complete_open(Opened(StreamId(60))))
  core.cycle(0UL)
  let sub_conn = core.connections.get(sub.id).unwrap()
  let publisher_conn = core.connections.get(publisher.id).unwrap()
  let job_id = sub_conn.downstream_fetch_jobs.get(RequestId(2UL)).unwrap()
  let job = core.upstream_fetches.get(job_id).unwrap()
  core.handle_upstream_fetch_response(publisher_conn, job.upstream_request_id, {
    end_of_track: 0,
    end_location: { group: 0UL, object: 4UL, },
    parameters: [],
    track_properties: b"",
  })
  core.cycle(0UL)
  assert_true(sub.transport.complete_open(Opened(StreamId(70))))
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  feed_test_object(publisher, 61, 0UL, 0UL, b"a")
  core.cycle(0UL)
  let hub = core.tracks[track_key(track)]
  assert_eq(hub.cache.objects.length(), 1)
  assert_eq(hub.cache.objects[cache_object_key(0UL, 0UL)].payload, b"a")
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  let encoder = @protocol.FetchDataEncoder::new(Ascending)
  let header_bytes = @protocol.encode_fetch_header({
    request_id: job.upstream_request_id.to_uint64(),
  })
  let first = encoder
    .encode(
      FetchDataObject({
        group_id: 0UL,
        subgroup_id: Some(0UL),
        object_id: 0UL,
        publisher_priority: 0,
        datagram_forwarding: false,
        properties: b"",
        payload: b"b",
      }),
    )
    .unwrap()
  ignore(
    publisher.driver.receive(InboundStreamStarted(StreamId(62), Unidirectional)),
  )
  ignore(
    publisher.driver.receive(StreamData(StreamId(62), header_bytes + first)),
  )
  core.cycle(0UL)
  assert_eq(hub.cache.objects.length(), 1)
  assert_eq(hub.cache.objects[cache_object_key(0UL, 0UL)].payload, b"a")
  assert_eq(core.upstream_fetches.length(), 0)
  assert_true(job.closed)
  let sub_calls = sub.transport.take_calls()
  assert_eq(
    transport_abort_code(sub_calls, 70),
    Some(@protocol.stream_reset_malformed_track),
  )
  let publisher_calls = publisher.transport.take_calls()
  assert_true(transport_has_abort_on(publisher_calls, 60))
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "relay cache rejects duplicate object with different payload as malformed" {
  let core = RelayCore::new(RelayConfig::default())
  let first = RelayPeer::new(core)
  let second = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  first.connect()
  second.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  first.publish(41, 0UL, track)
  second.publish(41, 0UL, track)
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  ignore(sub.transport.take_calls())
  feed_test_object(first, 60, 0UL, 0UL, b"a")
  core.cycle(0UL)
  assert_true(sub.transport.complete_open(Opened(StreamId(70))))
  core.cycle(0UL)
  ignore(sub.transport.take_calls())
  let hub = core.tracks[track_key(track)]
  assert_eq(hub.cache.objects.length(), 1)
  feed_test_object(second, 60, 0UL, 0UL, b"b")
  core.cycle(0UL)
  assert_eq(hub.cache.objects.length(), 1)
  assert_eq(hub.cache.objects[cache_object_key(0UL, 0UL)].payload, b"a")
  assert_eq(hub.publishers.length(), 1)
  assert_eq(hub.publishers[0].connection_id, first.id)
  let second_conn = core.connections.get(second.id).unwrap()
  assert_true(second_conn.publishers.is_empty())
  let sub_calls = sub.transport.take_calls()
  assert_eq(
    transport_publish_done_code(sub_calls, 42),
    Some(@protocol.publish_done_malformed_track),
  )
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "malformed track leaves other tracks and publishers active" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let video = @protocol.TrackName::from_utf8_field("demo", "video")
  let audio = @protocol.TrackName::from_utf8_field("demo", "audio")
  publisher.publish(41, 0UL, video)
  publisher.publish(43, 2UL, audio, track_alias=2UL)
  core.cycle(0UL)
  sub.subscribe(42, 2UL, video)
  core.cycle(0UL)
  ignore(sub.transport.take_calls())
  feed_test_object(publisher, 60, 0UL, 0UL, b"a")
  core.cycle(0UL)
  let second_header = {
    ..test_object_header(1UL, 0UL),
    subgroup_id_mode: Explicit(1UL),
  }
  ignore(
    publisher.driver.receive(InboundStreamStarted(StreamId(61), Unidirectional)),
  )
  ignore(
    publisher.driver.receive(
      StreamData(
        StreamId(61),
        @protocol.encode_subgroup_stream(second_header, [
          test_object_frame(0UL, b"b"),
        ]).unwrap(),
      ),
    ),
  )
  core.cycle(0UL)
  assert_true(core.connection_active(publisher.id))
  let video_hub = core.tracks.get(track_key(video))
  match video_hub {
    Some(hub) => assert_true(hub.publishers.is_empty())
    None => ()
  }
  let audio_hub = core.tracks[track_key(audio)]
  assert_eq(audio_hub.publishers.length(), 1)
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}
