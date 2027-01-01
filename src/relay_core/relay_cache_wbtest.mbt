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
  assert_eq(hub.cache.tail, Some((0UL, 1UL)))
  let response = track_status_response(hub, [])
  match response.parameters {
    [LargestObject(group_id, object_id)] => {
      assert_eq(group_id, 0UL)
      assert_eq(object_id, 1UL)
    }
    _ => fail("missing largest location parameter")
  }
}

///|
test "relay cache checks the aggregate budget on object growth" {
  let config = { ..RelayConfig::default(), max_cache_bytes_total: 200UL, }
  let harness = RelayHarness::new(config~)
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  harness.peer_subscribe(41, 2UL, track)
  harness.core.cycle(0UL)
  let key = cache_object_key(0UL, 0UL)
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
  let larger_header = test_object_header(1UL, 1UL)
  ignore(
    harness.driver.receive(InboundStreamStarted(StreamId(51), Unidirectional)),
  )
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(51),
        @protocol.encode_subgroup_stream(larger_header, [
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
  assert_eq(hub.cache.tail, Some((1UL, 0UL)))
  assert_eq(hub.largest_object, Some((1UL, 0UL)))
  let smaller_header = test_object_header(1UL, 2UL)
  ignore(
    harness.driver.receive(InboundStreamStarted(StreamId(52), Unidirectional)),
  )
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(52),
        @protocol.encode_subgroup_stream(smaller_header, [
          test_object_frame(0UL, Bytes::make(10, b'c')),
        ]).unwrap(),
      ),
    ),
  )
  harness.core.cycle(0UL)
  let hub = harness.core.tracks[track_key(track)]
  assert_eq(harness.core.stats().cache_rejected_objects, 1UL)
  assert_eq(harness.core.stats().cache_bytes, 188UL)
  assert_eq(hub.cache.objects.length(), 2)
  assert_eq(hub.cache.objects[key].payload.length(), 50)
  assert_eq(hub.cache.objects[cache_object_key(2UL, 0UL)].payload.length(), 10)
  assert_eq(hub.cache.tail, Some((2UL, 0UL)))
  assert_eq(hub.largest_object, Some((2UL, 0UL)))
}
