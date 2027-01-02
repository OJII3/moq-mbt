///|
test "track cache purge_expired frees bytes and keeps order consistent" {
  let cache = TrackCache::with_limits(1024UL, 100UL)
  cache.put(cached_test_object(0UL, 0UL, b"aaaa"))
  cache.put({
    ..cached_test_object(0UL, 1UL, b"bb"),
    expires_at_ms: Some(100UL),
  })
  cache.put({
    ..cached_test_object(0UL, 2UL, b"cccc"),
    expires_at_ms: Some(200UL),
  })
  assert_eq(cache.expiring_count, 2)
  assert_eq(cache.bytes, 202UL)
  assert_eq(cache.purge_expired(100UL), 66UL)
  assert_eq(cache.bytes, 136UL)
  assert_eq(cache.expiring_count, 1)
  assert_eq(cache.objects.length(), 2)
  assert_true(cache.objects.get(cache_object_key(0UL, 1UL)) is None)
  assert_eq(cache.order.length(), 3)
  assert_eq(cache.latest_order_seq.length(), 2)
  assert_true(cache.latest_order_seq.contains(cache_object_key(0UL, 0UL)))
  assert_true(cache.latest_order_seq.contains(cache_object_key(0UL, 2UL)))
  assert_false(cache.latest_order_seq.contains(cache_object_key(0UL, 1UL)))
  assert_eq(cache.purge_expired(150UL), 0UL)
  assert_eq(cache.bytes, 136UL)
  assert_eq(cache.purge_expired(200UL), 68UL)
  assert_eq(cache.bytes, 68UL)
  assert_eq(cache.expiring_count, 0)
  assert_eq(cache.order.length(), 3)
  assert_eq(cache.latest_order_seq.length(), 1)
  assert_true(cache.latest_order_seq.contains(cache_object_key(0UL, 0UL)))
  assert_eq(cache.purge_expired(300UL), 0UL)
  assert_eq(cache.bytes, 68UL)
  assert_eq(cache.tail, Some((0UL, 2UL)))
}

///|
test "track cache expiry count tracks eviction and clear" {
  let cache = TrackCache::with_limits(140UL, 10UL)
  cache.put({ ..cached_test_object(0UL, 0UL, b"aa"), expires_at_ms: Some(1UL), })
  cache.put({ ..cached_test_object(0UL, 1UL, b"bb"), expires_at_ms: Some(2UL), })
  assert_eq(cache.expiring_count, 2)
  assert_eq(cache.bytes, 132UL)
  cache.put(cached_test_object(0UL, 2UL, b"cc"))
  assert_eq(cache.expiring_count, 1)
  assert_eq(cache.bytes, 132UL)
  assert_true(cache.objects.get(cache_object_key(0UL, 0UL)) is None)
  assert_eq(cache.order.length(), 2)
  assert_eq(cache.purge_expired(100UL), 66UL)
  assert_eq(cache.expiring_count, 0)
  assert_eq(cache.bytes, 66UL)
  assert_true(cache.objects.get(cache_object_key(0UL, 1UL)) is None)
  cache.put({ ..cached_test_object(0UL, 3UL, b"z"), expires_at_ms: Some(5UL), })
  assert_eq(cache.expiring_count, 1)
  cache.clear()
  assert_eq(cache.expiring_count, 0)
  assert_eq(cache.bytes, 0UL)
  assert_true(cache.objects.is_empty())
  assert_true(cache.latest_order_seq.is_empty())
  assert_true(cache.order.is_empty())
  assert_eq(cache.next_order_seq, 0UL)
}

///|
test "track cache expiry count tracks replacement" {
  let cache = TrackCache::with_limits(200UL, 2UL)
  cache.put(cached_test_object(0UL, 0UL, b"a"))
  cache.put({
    ..cached_test_object(0UL, 1UL, b"bb"),
    expires_at_ms: Some(10UL),
  })
  cache.put({
    ..cached_test_object(0UL, 2UL, b"ccc"),
    expires_at_ms: Some(20UL),
  })
  assert_eq(cache.expiring_count, 2)
  assert_eq(cache.bytes, 133UL)
  cache.replace_cached_object(
    cache_object_key(0UL, 1UL),
    cached_test_object(0UL, 1UL, b"bb"),
  )
  assert_eq(cache.expiring_count, 1)
  assert_eq(cache.bytes, 133UL)
  cache.replace_cached_object(
    cache_object_key(0UL, 2UL),
    cached_test_object(0UL, 2UL, Bytes::make(150, b'x')),
  )
  assert_eq(cache.expiring_count, 0)
  assert_eq(cache.bytes, 66UL)
  assert_true(cache.objects.get(cache_object_key(0UL, 2UL)) is None)
  assert_true(cache.objects.get(cache_object_key(0UL, 1UL)) is Some(_))
}

///|
test "track cache skips stale order entries without extra eviction" {
  let cache = TrackCache::with_limits(1000UL, 2UL)
  cache.put(cached_test_object(0UL, 0UL, b"a"))
  cache.put(cached_test_object(0UL, 1UL, b"bb"))
  cache.put(cached_test_object(0UL, 0UL, b"cc"))
  assert_eq(cache.order.length(), 3)
  assert_eq(cache.latest_order_seq.length(), 2)
  assert_eq(cache.bytes, 132UL)
  cache.put(cached_test_object(0UL, 2UL, b"ddd"))
  assert_eq(cache.objects.length(), 2)
  assert_eq(cache.bytes, 133UL)
  assert_true(cache.objects.get(cache_object_key(0UL, 0UL)) is Some(_))
  assert_true(cache.objects.get(cache_object_key(0UL, 1UL)) is None)
  assert_true(cache.objects.get(cache_object_key(0UL, 2UL)) is Some(_))
  assert_eq(
    cache.objects.get(cache_object_key(0UL, 0UL)).unwrap().payload,
    b"cc",
  )
  assert_eq(cache.latest_order_seq.length(), 2)
  assert_false(cache.latest_order_seq.contains(cache_object_key(0UL, 1UL)))
}

///|
test "track cache eviction skips stale entries left by purge and overwrite" {
  let cache = TrackCache::with_limits(1000UL, 2UL)
  cache.put({ ..cached_test_object(0UL, 0UL, b"a"), expires_at_ms: Some(1UL), })
  cache.put(cached_test_object(0UL, 1UL, b"bb"))
  assert_eq(cache.purge_expired(1UL), 65UL)
  assert_eq(cache.order.length(), 2)
  assert_eq(cache.objects.length(), 1)
  cache.put(cached_test_object(0UL, 2UL, b"ccc"))
  assert_eq(cache.objects.length(), 2)
  assert_eq(cache.order.length(), 3)
  cache.put(cached_test_object(0UL, 3UL, b"dddd"))
  assert_eq(cache.objects.length(), 2)
  assert_eq(cache.bytes, 135UL)
  assert_true(cache.objects.get(cache_object_key(0UL, 1UL)) is None)
  assert_true(cache.objects.get(cache_object_key(0UL, 2UL)) is Some(_))
  assert_true(cache.objects.get(cache_object_key(0UL, 3UL)) is Some(_))
  assert_true(cache.objects.get(cache_object_key(0UL, 0UL)) is None)
  assert_eq(cache.latest_order_seq.length(), 2)
  assert_true(cache.latest_order_seq.contains(cache_object_key(0UL, 2UL)))
  assert_true(cache.latest_order_seq.contains(cache_object_key(0UL, 3UL)))
}

///|
test "track cache non-cacheable put removes existing object and order entry" {
  let cache = TrackCache::with_limits(140UL, 2UL)
  cache.put(cached_test_object(0UL, 0UL, b"a"))
  cache.put(cached_test_object(0UL, 1UL, b"b"))
  assert_eq(cache.bytes, 130UL)
  cache.put(cached_test_object(0UL, 0UL, Bytes::make(100, b'x')))
  assert_eq(cache.bytes, 65UL)
  assert_eq(cache.objects.length(), 1)
  assert_true(cache.objects.get(cache_object_key(0UL, 0UL)) is None)
  assert_true(cache.objects.get(cache_object_key(0UL, 1UL)) is Some(_))
  assert_eq(cache.latest_order_seq.length(), 1)
  assert_true(cache.latest_order_seq.contains(cache_object_key(0UL, 1UL)))
  assert_false(cache.latest_order_seq.contains(cache_object_key(0UL, 0UL)))
  assert_eq(cache.order.length(), 2)
}

///|
test "track cache compacts stale order entries without changing fifo order" {
  let cache = TrackCache::with_limits(100000UL, 2UL)
  for i = 0; i < 70; i = i + 1 {
    cache.put(cached_test_object(0UL, 0UL, b"a"))
  }
  assert_true(cache.order.length() < 10)
  cache.put(cached_test_object(0UL, 1UL, b"b"))
  cache.put(cached_test_object(0UL, 2UL, b"c"))
  assert_eq(cache.objects.length(), 2)
  assert_true(cache.objects.get(cache_object_key(0UL, 0UL)) is None)
  assert_true(cache.objects.get(cache_object_key(0UL, 1UL)) is Some(_))
  assert_true(cache.objects.get(cache_object_key(0UL, 2UL)) is Some(_))
}

///|
test "track cache replacement keeps fifo position" {
  let cache = TrackCache::with_limits(100000UL, 2UL)
  cache.put(cached_test_object(0UL, 0UL, b"a"))
  cache.put(cached_test_object(0UL, 1UL, b"b"))
  cache.replace_cached_object(
    cache_object_key(0UL, 0UL),
    cached_test_object(0UL, 0UL, b"aa"),
  )
  cache.put(cached_test_object(0UL, 2UL, b"c"))
  assert_true(cache.objects.get(cache_object_key(0UL, 0UL)) is None)
  assert_true(cache.objects.get(cache_object_key(0UL, 1UL)) is Some(_))
  assert_true(cache.objects.get(cache_object_key(0UL, 2UL)) is Some(_))
}
