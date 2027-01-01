///|
test "PUBLISH MAX_CACHE_DURATION caches until expiry" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(
    41,
    0UL,
    track,
    properties=track_properties_varint(0x04UL, 100UL),
  )
  core.cycle(0UL)
  let publisher_conn = core.connections.get(publisher.id).unwrap()
  assert_eq(
    publisher_conn.publishers.get(RequestId(0UL)).unwrap().cache_duration_ms,
    Some(100UL),
  )
  let hub = core.tracks[track_key(track)]
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  feed_test_object(publisher, 60, 0UL, 0UL, b"cached")
  core.cycle(0UL)
  assert_eq(hub.cache.objects.length(), 1)
  assert_true(core.stats().cache_bytes > 0UL)
  core.cycle(50UL)
  assert_eq(hub.cache.objects.length(), 1)
  core.cycle(101UL)
  assert_eq(hub.cache.objects.length(), 0)
  assert_eq(core.stats().cache_bytes, 0UL)
  assert_eq(hub.largest_object, Some((0UL, 0UL)))
  assert_eq(hub.cache.tail, Some((0UL, 0UL)))
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "MAX_CACHE_DURATION zero does not forward or cache" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(
    41,
    0UL,
    track,
    properties=track_properties_varint(0x04UL, 0UL),
  )
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  feed_test_object(publisher, 60, 0UL, 0UL, b"expired")
  core.cycle(0UL)
  let hub = core.tracks[track_key(track)]
  assert_eq(hub.cache.objects.length(), 0)
  assert_eq(core.stats().cache_bytes, 0UL)
  assert_eq(hub.largest_object, Some((0UL, 0UL)))
  let sub_conn = core.connections.get(sub.id).unwrap()
  assert_eq(sub_conn.targets.length(), 0)
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "expired cache frees aggregate budget for a new object" {
  let config = { ..RelayConfig::default(), max_cache_bytes_total: 200UL, }
  let core = RelayCore::new(config)
  let publisher = RelayPeer::new(core)
  publisher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(
    41,
    0UL,
    track,
    properties=track_properties_varint(0x04UL, 50UL),
  )
  core.cycle(0UL)
  feed_test_object(publisher, 60, 0UL, 0UL, Bytes::make(100, b'a'))
  core.cycle(0UL)
  assert_eq(core.stats().cache_bytes, 164UL)
  assert_eq(core.stats().cache_rejected_objects, 0UL)
  core.cycle(51UL)
  assert_eq(core.stats().cache_bytes, 0UL)
  feed_test_object(publisher, 61, 1UL, 0UL, Bytes::make(100, b'b'))
  core.cycle(51UL)
  assert_eq(core.stats().cache_rejected_objects, 0UL)
  assert_eq(core.stats().cache_bytes, 164UL)
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "expired object triggers upstream fetch again" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let fetcher = RelayPeer::new(core)
  publisher.connect()
  fetcher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(
    41,
    0UL,
    track,
    properties=track_properties_varint(0x04UL, 10UL),
  )
  core.cycle(0UL)
  feed_test_object(publisher, 60, 0UL, 0UL, b"cached")
  core.cycle(0UL)
  assert_eq(core.tracks[track_key(track)].cache.objects.length(), 1)
  core.cycle(11UL)
  assert_eq(core.tracks[track_key(track)].cache.objects.length(), 0)
  ignore(publisher.transport.take_calls())
  fetcher.fetch(50, 2UL, track, { group: 0UL, object: 0UL, }, {
    group: 0UL,
    object: 1UL,
  })
  core.cycle(11UL)
  assert_true(transport_open_count(publisher.transport.take_calls()) >= 1)
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "upstream SUBSCRIBE_OK track properties set cache duration" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish_namespace(40, 0UL, prefix)
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  assert_true(publisher.transport.complete_open(Opened(StreamId(60))))
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  publisher.subscribe_ok(
    60,
    1UL,
    properties=track_properties_varint(0x04UL, 10UL),
  )
  core.cycle(0UL)
  let hub = core.tracks[track_key(track)]
  let publisher_conn = core.connections.get(publisher.id).unwrap()
  let subscription_id = sorted_request_id_keys(
      publisher_conn.upstream_subscriptions,
    )[0]
  assert_eq(
    publisher_conn.upstream_subscriptions.get(subscription_id).unwrap().cache_duration_ms,
    Some(10UL),
  )
  feed_test_object(publisher, 61, 0UL, 0UL, b"cached")
  core.cycle(0UL)
  assert_eq(hub.cache.objects.length(), 1)
  core.cycle(11UL)
  assert_eq(hub.cache.objects.length(), 0)
  assert_eq(hub.largest_object, Some((0UL, 0UL)))
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}
