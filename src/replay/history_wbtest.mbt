///|
fn history_test_track(name : Bytes) -> @protocol.TrackName {
  { namespace_fields: [b"demo"], name, }
}

///|
fn history_test_object(
  group_id : UInt64,
  object_id : UInt64,
  payload : Bytes,
) -> @protocol.FetchObject {
  {
    group_id,
    subgroup_id: Some(0UL),
    object_id,
    publisher_priority: 0,
    datagram_forwarding: false,
    properties: b"",
    payload,
  }
}

///|
fn history_locations(
  objects : Array[@protocol.FetchObject],
) -> Array[(UInt64, UInt64)] {
  objects.map(fn(object) { (object.group_id, object.object_id) })
}

///|
fn history_seed(track : @protocol.TrackName) -> TrackHistory raise {
  let history = TrackHistory::new()
  assert_true(history.append(track, history_test_object(0UL, 0UL, b"a")))
  assert_true(history.append(track, history_test_object(0UL, 1UL, b"bb")))
  assert_true(history.append(track, history_test_object(0UL, 2UL, b"ccc")))
  assert_true(history.append(track, history_test_object(1UL, 0UL, b"dddd")))
  assert_true(history.append(track, history_test_object(1UL, 1UL, b"eeeee")))
  assert_true(history.append(track, history_test_object(2UL, 5UL, b"ffffff")))
  history
}

///|
test "TrackHistory range is start-inclusive and end-exclusive" {
  let track = history_test_track(b"video")
  let history = history_seed(track)
  let all = history.range(track, { group: 0UL, object: 0UL, }, {
    group: 3UL,
    object: 0UL,
  })
  assert_eq(history_locations(all), [
    (0UL, 0UL),
    (0UL, 1UL),
    (0UL, 2UL),
    (1UL, 0UL),
    (1UL, 1UL),
    (2UL, 5UL),
  ])
  assert_eq(
    history_locations(
      history.range(track, { group: 0UL, object: 1UL, }, {
        group: 1UL,
        object: 1UL,
      }),
    ),
    [(0UL, 1UL), (0UL, 2UL), (1UL, 0UL)],
  )
  // An end object of zero ends after the whole end group.
  assert_eq(
    history_locations(
      history.range(track, { group: 0UL, object: 1UL, }, {
        group: 1UL,
        object: 0UL,
      }),
    ),
    [(0UL, 1UL), (0UL, 2UL), (1UL, 0UL), (1UL, 1UL)],
  )
  assert_eq(
    history_locations(
      history.range(track, { group: 2UL, object: 0UL, }, {
        group: 2UL,
        object: 5UL,
      }),
    ),
    [],
  )
  assert_eq(
    history_locations(
      history.range(track, { group: 2UL, object: 5UL, }, {
        group: 2UL,
        object: 0UL,
      }),
    ),
    [(2UL, 5UL)],
  )
  assert_eq(
    history_locations(
      history.range(
        track,
        { group: 0UL, object: 0UL, },
        { group: 3UL, object: 0UL, },
        descending=true,
      ),
    ),
    [(2UL, 5UL), (1UL, 0UL), (1UL, 1UL), (0UL, 0UL), (0UL, 1UL), (0UL, 2UL)],
  )
}

///|
test "TrackHistory tracks latest, containment, counts, and removal" {
  let track = history_test_track(b"video")
  let history = history_seed(track)
  assert_true(history.contains(track))
  assert_eq(history.latest(track), Some((2UL, 5UL)))
  assert_eq(history.object_count(), 6)
  let expected_bytes = 1L + 2L + 3L + 4L + 5L + 6L
  assert_eq(history.total_bytes(), expected_bytes)
  history.remove(track)
  assert_false(history.contains(track))
  assert_eq(history.latest(track), None)
  assert_eq(history.object_count(), 0)
  assert_eq(history.total_bytes(), 0L)
  assert_eq(
    history.range(track, { group: 0UL, object: 0UL, }, {
      group: 3UL,
      object: 0UL,
    }),
    [],
  )
}

///|
test "TrackHistory append replaces the same location and keeps size accounting" {
  let track = history_test_track(b"video")
  let history = TrackHistory::new(config={
    ..TrackHistoryConfig::default(),
    max_bytes_per_track: 6L,
  })
  assert_true(history.append(track, history_test_object(0UL, 0UL, b"123456")))
  assert_eq(history.total_bytes(), 6L)
  assert_eq(history.object_count(), 1)
  // Replacing with a smaller object frees the delta.
  assert_true(history.append(track, history_test_object(0UL, 0UL, b"")))
  assert_eq(history.total_bytes(), 0L)
  assert_eq(history.object_count(), 1)
  // Replacing with a larger object that exceeds the per-track limit is rejected
  // and keeps the previous object.
  assert_false(history.append(track, history_test_object(0UL, 0UL, b"1234567")))
  assert_eq(history.total_bytes(), 0L)
  assert_eq(history.object_count(), 1)
  let objects = history.range(track, { group: 0UL, object: 0UL, }, {
    group: 0UL,
    object: 1UL,
  })
  assert_eq(objects.length(), 1)
  assert_eq(objects[0].payload, b"")
}

///|
test "TrackHistory enforces object and track limits without mutation" {
  let track_a = history_test_track(b"a")
  let track_b = history_test_track(b"b")
  let track_c = history_test_track(b"c")
  let limited = TrackHistory::new(config={
    max_objects_per_track: 2,
    max_tracks: 2,
    max_bytes_per_track: 100L,
    max_bytes_total: 1000L,
  })
  assert_true(limited.append(track_a, history_test_object(0UL, 0UL, b"x")))
  assert_true(limited.append(track_a, history_test_object(0UL, 1UL, b"y")))
  assert_false(limited.append(track_a, history_test_object(0UL, 2UL, b"z")))
  assert_eq(limited.object_count(), 2)
  assert_eq(limited.latest(track_a), Some((0UL, 1UL)))
  // Replacing an existing object stays within the count limit.
  assert_true(limited.append(track_a, history_test_object(0UL, 1UL, b"yy")))
  assert_eq(limited.object_count(), 2)
  assert_true(limited.append(track_b, history_test_object(0UL, 0UL, b"q")))
  assert_eq(limited.object_count(), 3)
  assert_true(limited.append(track_b, history_test_object(0UL, 1UL, b"r")))
  assert_false(limited.append(track_b, history_test_object(0UL, 2UL, b"s")))
  // A third track is refused while the existing tracks remain.
  assert_false(limited.append(track_c, history_test_object(0UL, 0UL, b"s")))
  assert_false(limited.contains(track_c))
  assert_true(limited.contains(track_a))
  assert_true(limited.contains(track_b))
  assert_eq(limited.object_count(), 4)
}

///|
test "TrackHistory enforces per-track and total byte limits with replacement deltas" {
  let track_a = history_test_track(b"a")
  let track_b = history_test_track(b"b")
  let per_track = TrackHistory::new(config={
    ..TrackHistoryConfig::default(),
    max_bytes_per_track: 10L,
    max_bytes_total: 100L,
  })
  assert_true(
    per_track.append(track_a, history_test_object(0UL, 0UL, b"123456")),
  )
  assert_eq(per_track.total_bytes(), 6L)
  assert_false(
    per_track.append(track_a, history_test_object(0UL, 1UL, b"12345")),
  )
  assert_true(
    per_track.append(track_a, history_test_object(0UL, 0UL, b"1234567890")),
  )
  assert_eq(per_track.total_bytes(), 10L)
  assert_false(
    per_track.append(track_a, history_test_object(0UL, 0UL, b"12345678901")),
  )
  assert_eq(per_track.total_bytes(), 10L)
  assert_true(per_track.append(track_a, history_test_object(0UL, 0UL, b"")))
  assert_eq(per_track.total_bytes(), 0L)
  assert_eq(per_track.object_count(), 1)

  let total_limited = TrackHistory::new(config={
    ..TrackHistoryConfig::default(),
    max_bytes_per_track: 100L,
    max_bytes_total: 10L,
  })
  assert_true(
    total_limited.append(track_a, history_test_object(0UL, 0UL, b"123456")),
  )
  assert_false(
    total_limited.append(track_b, history_test_object(0UL, 0UL, b"12345")),
  )
  assert_false(total_limited.contains(track_b))
  assert_true(
    total_limited.append(track_a, history_test_object(0UL, 1UL, b"1234")),
  )
  assert_eq(total_limited.total_bytes(), 10L)
  assert_false(
    total_limited.append(track_a, history_test_object(0UL, 2UL, b"1")),
  )
  assert_true(
    total_limited.append(track_a, history_test_object(0UL, 0UL, b"1")),
  )
  assert_eq(total_limited.total_bytes(), 5L)
  assert_eq(total_limited.object_count(), 2)
}

///|
test "TrackHistory treats zero count limits as unlimited and zero byte limits as no capacity" {
  let track_a = history_test_track(b"a")
  let track_b = history_test_track(b"b")
  let track_c = history_test_track(b"c")
  let unlimited = TrackHistory::new(config={
    max_objects_per_track: 0,
    max_bytes_per_track: 1024L,
    max_tracks: 0,
    max_bytes_total: 4096L,
  })
  assert_true(unlimited.append(track_a, history_test_object(0UL, 0UL, b"1")))
  assert_true(unlimited.append(track_a, history_test_object(0UL, 1UL, b"2")))
  assert_true(unlimited.append(track_a, history_test_object(0UL, 2UL, b"3")))
  assert_true(unlimited.append(track_b, history_test_object(0UL, 0UL, b"4")))
  assert_true(unlimited.append(track_c, history_test_object(0UL, 0UL, b"5")))
  assert_eq(unlimited.object_count(), 5)

  let zero_track_bytes = TrackHistory::new(config={
    ..TrackHistoryConfig::default(),
    max_bytes_per_track: 0L,
  })
  assert_false(
    zero_track_bytes.append(track_a, history_test_object(0UL, 0UL, b"")),
  )
  assert_false(zero_track_bytes.contains(track_a))

  let zero_total_bytes = TrackHistory::new(config={
    ..TrackHistoryConfig::default(),
    max_bytes_total: 0L,
  })
  assert_false(
    zero_total_bytes.append(track_a, history_test_object(0UL, 0UL, b"")),
  )
  assert_eq(zero_total_bytes.object_count(), 0)

  let limited_existing = TrackHistory::new(config={
    ..TrackHistoryConfig::default(),
    max_bytes_per_track: 5L,
  })
  assert_true(
    limited_existing.append(track_a, history_test_object(0UL, 0UL, b"12345")),
  )
  assert_false(
    limited_existing.append(track_a, history_test_object(0UL, 1UL, b"1")),
  )
  assert_eq(limited_existing.object_count(), 1)
}
