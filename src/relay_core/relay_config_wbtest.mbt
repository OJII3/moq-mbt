///|
test "relay config carries component configs and filter range option" {
  let config = { ..RelayConfig::default(), max_filter_ranges: 128UL, }
  let setup = relay_setup(config)
  assert_eq(setup.options[0].kind, 4UL)
  assert_eq(setup.options[0].value, Integer(0UL))
  assert_eq(setup.options[1].kind, 6UL)
  assert_eq(setup.options[1].value, Integer(128UL))
  assert_eq(setup.options[2].kind, 7UL)
  assert_eq(setup.options[3].kind, 8UL)
  assert_eq(setup.options[3].value, Integer(16UL))
  assert_eq(config.session_config, @session.SessionConfig::default())
  assert_eq(config.driver_config, @driver.SessionDriverConfig::default())
}

///|
test "relay setup advertises the relay options in ascending order" {
  let setup = relay_setup(RelayConfig::default())
  assert_eq(setup.options.length(), 4)
  assert_eq(setup.options[0].kind, 4UL)
  assert_eq(setup.options[0].value, Integer(0UL))
  assert_eq(setup.options[1].kind, 6UL)
  assert_eq(setup.options[1].value, Integer(64UL))
  assert_eq(setup.options[2].kind, 7UL)
  assert_eq(
    setup.options[2].value,
    Data(@protocol.implementation_name_bytes(@protocol.relay_product_name)),
  )
  assert_eq(setup.options[3].kind, 8UL)
  assert_eq(setup.options[3].value, Integer(16UL))
}

///|
test "relay setup advertises MAX_REQUEST_UPDATES from session_config when nonzero" {
  let unlimited = relay_setup({
    ..RelayConfig::default(),
    session_config: {
      ..@session.SessionConfig::default(),
      max_request_updates: 0UL,
    },
  })
  assert_eq(unlimited.options.length(), 3)
  let custom = relay_setup({
    ..RelayConfig::default(),
    session_config: {
      ..@session.SessionConfig::default(),
      max_request_updates: 5UL,
    },
  })
  assert_eq(custom.options.length(), 4)
  assert_eq(custom.options[3].kind, 8UL)
  assert_eq(custom.options[3].value, Integer(5UL))
}

///|
test "relay setup advertises MAX_AUTH_TOKEN_CACHE_SIZE in ascending order" {
  let setup = relay_setup({
    ..RelayConfig::default(),
    max_auth_token_cache_size: 128UL,
    session_config: {
      ..@session.SessionConfig::default(),
      max_request_updates: 0UL,
    },
  })
  assert_eq(setup.options.length(), 3)
  assert_eq(setup.options[0].kind, 4UL)
  assert_eq(setup.options[0].value, Integer(128UL))
  assert_eq(setup.options[1].kind, 6UL)
  assert_eq(setup.options[2].kind, 7UL)
}

///|
test "relay config defaults and bounded cache limits" {
  let config = RelayConfig::default()
  assert_eq(config.max_cache_bytes_per_track, 67108864UL)
  assert_eq(config.max_cached_objects_per_track, 65536UL)
  assert_eq(config.max_tracks, 1024UL)
  assert_eq(config.max_pending_subscriptions, 256UL)
  assert_eq(config.max_rendezvous_timeout_ms, 60000UL)
  assert_eq(config.max_buffered_bytes_per_destination, 16777216UL)
  assert_eq(config.max_connections, 1024UL)
  assert_eq(config.max_namespaces, 1024UL)
  assert_eq(config.max_upstream_fetch_jobs, 256UL)
  assert_eq(config.max_request_wait_ms, 60000UL)
  assert_eq(config.goaway_uri, b"")
  assert_true(config.priority_scheduling)

  let count_bounded = TrackCache::with_limits(1024UL, 2UL)
  count_bounded.put(cached_test_object(0UL, 0UL, b"a"))
  count_bounded.put(cached_test_object(0UL, 1UL, b"b"))
  count_bounded.put(cached_test_object(0UL, 2UL, b"c"))
  assert_eq(count_bounded.objects.length(), 2)
  assert_true(count_bounded.objects.get(cache_object_key(0UL, 0UL)) is None)
  assert_true(count_bounded.objects.get(cache_object_key(0UL, 1UL)) is Some(_))
  assert_true(count_bounded.objects.get(cache_object_key(0UL, 2UL)) is Some(_))
  assert_eq(count_bounded.tail, Some((0UL, 2UL)))
  count_bounded.put(cached_test_object(0UL, 1UL, b"updated"))
  assert_eq(count_bounded.objects.length(), 2)
  assert_eq(
    count_bounded.objects.get(cache_object_key(0UL, 1UL)).unwrap().payload,
    b"updated",
  )
  count_bounded.clear()
  assert_true(count_bounded.objects.is_empty())
  assert_eq(count_bounded.bytes, 0UL)
  assert_eq(count_bounded.tail, None)

  let byte_bounded = TrackCache::with_limits(140UL, 100UL)
  byte_bounded.put(cached_test_object(0UL, 0UL, b"1234"))
  byte_bounded.put(cached_test_object(0UL, 1UL, b"1234"))
  assert_eq(byte_bounded.objects.length(), 2)
  assert_true(byte_bounded.bytes <= 140UL)
  byte_bounded.put(cached_test_object(0UL, 2UL, b"1234"))
  assert_eq(byte_bounded.objects.length(), 2)
  assert_true(byte_bounded.bytes <= 140UL)
  assert_true(byte_bounded.objects.get(cache_object_key(0UL, 0UL)) is None)
  assert_true(byte_bounded.objects.get(cache_object_key(0UL, 1UL)) is Some(_))
  assert_true(byte_bounded.objects.get(cache_object_key(0UL, 2UL)) is Some(_))

  let oversized = TrackCache::with_limits(100UL, 10UL)
  oversized.put(cached_test_object(0UL, 0UL, b"1234"))
  assert_eq(oversized.objects.length(), 1)
  oversized.put(cached_test_object(0UL, 1UL, Bytes::make(100, b'x')))
  assert_eq(oversized.objects.length(), 1)
  assert_true(oversized.objects.get(cache_object_key(0UL, 0UL)) is Some(_))
  assert_true(oversized.objects.get(cache_object_key(0UL, 1UL)) is None)
  assert_eq(oversized.tail, Some((0UL, 1UL)))
}
