///|
fn history_test_track() -> @protocol.TrackName {
  { namespace_fields: [b"moq-test"], name: b"track", }
}

///|
fn history_test_header(group_id : UInt64) -> @protocol.SubgroupHeader {
  {
    track_alias: 1UL,
    group_id,
    subgroup_id_mode: Zero,
    publisher_priority: Some(128),
    end_of_group: false,
    first_object: false,
    has_properties: false,
  }
}

///|
fn history_test_frame(
  object_id : UInt64,
  status : @protocol.ObjectStatus,
  payload : Bytes,
  properties : Bytes,
) -> @protocol.SubgroupFrame {
  { object_id, status, properties, payload, }
}

///|
fn history_object_notice(
  subscription : UInt64,
  header : @protocol.SubgroupHeader,
  frames : Array[@protocol.SubgroupFrame],
) -> @session.SessionNotice {
  Object(
    ObjectReceivedNotice(
      RequestId(subscription),
      StreamId(10),
      history_test_track(),
      header,
      frames,
    ),
  )
}

///|
fn history_observe_accepts(
  reader : HistoryJoinReader,
  notices : Array[@session.SessionNotice],
) -> Bool {
  try {
    reader.observe(notices)
    true
  } catch {
    _ => false
  }
}

///|
test "accepts an END_OF_TRACK-only live stream after the final expected location" {
  let fixture = InteropFixture::history()
  let reader = HistoryJoinReader::new(fixture, 1UL)
  assert_true(
    history_observe_accepts(reader, [
      history_object_notice(1UL, history_test_header(6UL), [
        history_test_frame(0UL, EndOfTrack, b"", b""),
      ]),
    ]),
  )
  assert_eq(reader.live_objects, 0)
  assert_true(reader.live_seen.is_empty())
  assert_eq(reader.fill_objects, 0)

  let after_object = HistoryJoinReader::new(fixture, 1UL)
  assert_true(
    history_observe_accepts(after_object, [
      history_object_notice(1UL, history_test_header(5UL), [
        history_test_frame(5UL, EndOfTrack, b"", b""),
      ]),
    ]),
  )
  assert_eq(after_object.live_objects, 0)
  assert_true(after_object.live_seen.is_empty())
}

///|
test "accepts live data followed by a trailing END_OF_TRACK" {
  let fixture = InteropFixture::history()
  let reader = HistoryJoinReader::new(fixture, 1UL)
  assert_true(
    history_observe_accepts(reader, [
      history_object_notice(1UL, history_test_header(5UL), [
        history_test_frame(0UL, Normal, fixture.payload(0UL), b""),
        history_test_frame(5UL, EndOfTrack, b"", b""),
      ]),
    ]),
  )
  assert_eq(reader.live_objects, 1)
  assert_eq(reader.live_seen.length(), 1)
}

///|
test "rejects malformed END_OF_TRACK in live streams" {
  let fixture = InteropFixture::history()
  let reader = HistoryJoinReader::new(fixture, 1UL)
  let cases : Array[(@protocol.SubgroupHeader, Array[@protocol.SubgroupFrame])] = [
    (
      history_test_header(5UL),
      [
        history_test_frame(5UL, EndOfTrack, b"", b""),
        history_test_frame(0UL, Normal, fixture.payload(0UL), b""),
      ],
    ),
    (history_test_header(5UL), [history_test_frame(4UL, EndOfTrack, b"", b"")]),
    (
      history_test_header(4UL),
      [history_test_frame(100UL, EndOfTrack, b"", b"")],
    ),
    (history_test_header(6UL), [history_test_frame(0UL, EndOfTrack, b"x", b"")]),
    (history_test_header(6UL), [history_test_frame(0UL, EndOfTrack, b"", b"p")]),
  ]
  for (header, frames) in cases {
    assert_false(
      history_observe_accepts(reader, [
        history_object_notice(1UL, header, frames),
      ]),
    )
  }
  assert_eq(reader.live_objects, 0)
  assert_true(reader.live_seen.is_empty())
}

///|
test "rejects additional normal live objects outside the live range" {
  let fixture = InteropFixture::history()
  let reader = HistoryJoinReader::new(fixture, 1UL)
  assert_false(
    history_observe_accepts(reader, [
      history_object_notice(1UL, history_test_header(6UL), [
        history_test_frame(0UL, Normal, fixture.payload(0UL), b""),
      ]),
    ]),
  )
  assert_false(
    history_observe_accepts(reader, [
      history_object_notice(1UL, history_test_header(1UL), [
        history_test_frame(0UL, Normal, fixture.payload(0UL), b""),
      ]),
    ]),
  )
  assert_eq(reader.live_objects, 0)
  assert_true(reader.live_seen.is_empty())
}

///|
fn history_fetch_response_notice(request_id : UInt64) -> @session.SessionNotice {
  Fetch(
    LocalFetchResponseAcceptedNotice(RequestId(request_id), StreamId(20), {
      end_of_track: 0,
      end_location: { group: 1UL, object: 4UL, },
      parameters: [],
      track_properties: b"",
    }),
  )
}

///|
fn history_fetch_object_notice(
  fixture : InteropFixture,
  request_id : UInt64,
  group_id : UInt64,
  object_id : UInt64,
) -> @session.SessionNotice {
  Fetch(
    FetchObjectReceivedNotice(RequestId(request_id), {
      group_id,
      subgroup_id: Some(0UL),
      object_id,
      publisher_priority: 128,
      datagram_forwarding: false,
      properties: b"",
      payload: fixture.payload(object_id),
    }),
  )
}

///|
fn history_range_end_notice(
  request_id : UInt64,
  group_id : UInt64,
  object_id : UInt64,
  kind : @protocol.FetchRangeKind,
) -> @session.SessionNotice {
  Fetch(
    FetchRangeEndedNotice(RequestId(request_id), { group_id, object_id, kind, }),
  )
}

///|
fn history_fetch_observe_accepts(
  reader : HistoryFetchReader,
  notices : Array[@session.SessionNotice],
) -> Bool {
  try {
    reader.observe(notices)
    true
  } catch {
    _ => false
  }
}

///|
test "publisher resolves group-end bounds and fetch traversal order" {
  let fixture = InteropFixture::history()
  let max = 0xffffffffffffffffUL
  assert_eq(
    history_fetch_end_location(fixture, 11, (0UL, 0UL), (0UL, 0UL)),
    Some((0UL, max)),
  )
  assert_eq(
    history_fetch_end_location(fixture, 11, (1UL, 0UL), (1UL, 0UL)),
    Some((1UL, max)),
  )
  assert_eq(
    history_fetch_end_location(fixture, 11, (0UL, 0UL), (1UL, 5UL)),
    Some((1UL, 4UL)),
  )
  assert_eq(
    history_fetch_end_location(fixture, 11, (2UL, 1UL), (2UL, 0UL)),
    None,
  )
  assert_eq(
    history_fetch_end_location(fixture, 0, (0UL, 0UL), (0UL, 0UL)),
    None,
  )
  assert_eq(history_fetch_locations(fixture, (0UL, 0UL), (1UL, 4UL), true), [
    (1UL, 0UL),
    (1UL, 1UL),
    (1UL, 2UL),
    (1UL, 3UL),
    (1UL, 4UL),
    (0UL, 0UL),
    (0UL, 1UL),
    (0UL, 2UL),
    (0UL, 3UL),
    (0UL, 4UL),
  ])
  assert_eq(history_fetch_locations(fixture, (0UL, 0UL), (0UL, max), true), [
    (0UL, 0UL),
    (0UL, 1UL),
    (0UL, 2UL),
    (0UL, 3UL),
    (0UL, 4UL),
  ])
  assert_eq(history_fetch_locations(fixture, (0UL, 5UL), (0UL, max), false), [])
  assert_eq(history_fetch_locations(fixture, (1UL, 0UL), (1UL, max), false), [
    (1UL, 0UL),
    (1UL, 1UL),
    (1UL, 2UL),
    (1UL, 3UL),
    (1UL, 4UL),
  ])
}

///|
test "fetch reader accepts a trailing descending range end" {
  let fixture = InteropFixture::history()
  let reader = HistoryFetchReader::new(
    fixture,
    "fetch-descending",
    history_test_track(),
  )
  reader.active_request = 1UL
  assert_true(
    history_fetch_observe_accepts(reader, [history_fetch_response_notice(1UL)]),
  )
  let objects : Array[@session.SessionNotice] = []
  for object_id in 0..<5 {
    objects.push(
      history_fetch_object_notice(fixture, 1UL, 1UL, object_id.to_uint64()),
    )
  }
  for object_id in 0..<5 {
    objects.push(
      history_fetch_object_notice(fixture, 1UL, 0UL, object_id.to_uint64()),
    )
  }
  assert_true(history_fetch_observe_accepts(reader, objects))
  assert_eq(reader.expected_position, 10)
  assert_true(
    history_fetch_observe_accepts(reader, [
      history_range_end_notice(
        1UL,
        0UL,
        0xffffffffffffffffUL,
        EndOfUnknownRange,
      ),
    ]),
  )
  assert_eq(reader.range_ends, 1)
  assert_true(
    history_fetch_observe_accepts(reader, [
      Fetch(LocalFetchFinishedNotice(RequestId(1UL))),
    ]),
  )
  assert_true(reader.finished)
}

///|
test "fetch reader rejects range ends that cover expected or out-of-range Objects" {
  let fixture = InteropFixture::history()
  let max = 0xffffffffffffffffUL
  let descending = HistoryFetchReader::new(
    fixture,
    "fetch-descending",
    history_test_track(),
  )
  descending.active_request = 1UL
  assert_true(
    history_fetch_observe_accepts(descending, [
      history_fetch_response_notice(1UL),
    ]),
  )
  let first_group : Array[@session.SessionNotice] = []
  for object_id in 0..<5 {
    first_group.push(
      history_fetch_object_notice(fixture, 1UL, 1UL, object_id.to_uint64()),
    )
  }
  assert_true(history_fetch_observe_accepts(descending, first_group))
  assert_false(
    history_fetch_observe_accepts(descending, [
      history_range_end_notice(1UL, 0UL, max, EndOfUnknownRange),
    ]),
  )
  assert_false(
    history_fetch_observe_accepts(descending, [
      history_range_end_notice(1UL, 1UL, max, EndOfUnknownRange),
    ]),
  )
  assert_eq(descending.range_ends, 0)

  let ascending = HistoryFetchReader::new(
    fixture,
    "fetch",
    history_test_track(),
  )
  ascending.active_request = 1UL
  assert_true(
    history_fetch_observe_accepts(ascending, [
      history_fetch_response_notice(1UL),
    ]),
  )
  assert_false(
    history_fetch_observe_accepts(ascending, [
      history_range_end_notice(1UL, 1UL, 0UL, EndOfUnknownRange),
    ]),
  )
  assert_false(
    history_fetch_observe_accepts(ascending, [
      history_range_end_notice(1UL, 1UL, 5UL, EndOfUnknownRange),
    ]),
  )
  assert_eq(ascending.range_ends, 0)
}

///|
test "join reader accepts a fill range end before the next fill Object" {
  let fixture = InteropFixture::history()
  let reader = HistoryJoinReader::new(fixture, 1UL)
  let fill : Array[@session.SessionNotice] = []
  for object_id in 0..<5 {
    fill.push(
      history_fetch_object_notice(fixture, 1UL, 1UL, object_id.to_uint64()),
    )
  }
  assert_true(history_observe_accepts(reader, fill))
  assert_eq(reader.fill_position, 5)
  assert_true(
    history_observe_accepts(reader, [
      history_range_end_notice(
        1UL,
        1UL,
        0xffffffffffffffffUL,
        EndOfUnknownRange,
      ),
    ]),
  )
  assert_eq(reader.fill_range_ends, 1)
  assert_true(
    history_observe_accepts(reader, [
      history_fetch_object_notice(fixture, 1UL, 2UL, 0UL),
    ]),
  )
  assert_eq(reader.fill_objects, 6)
  assert_eq(reader.fill_position, 6)
}

///|
test "join reader rejects range ends that cover expected or out-of-range Objects" {
  let fixture = InteropFixture::history()
  let max = 0xffffffffffffffffUL
  let reader = HistoryJoinReader::new(fixture, 1UL)
  assert_false(
    history_observe_accepts(reader, [
      history_range_end_notice(1UL, 1UL, 0UL, EndOfUnknownRange),
    ]),
  )
  assert_false(
    history_observe_accepts(reader, [
      history_range_end_notice(1UL, 2UL, 1UL, EndOfUnknownRange),
    ]),
  )
  let fill : Array[@session.SessionNotice] = []
  for object_id in 0..<5 {
    fill.push(
      history_fetch_object_notice(fixture, 1UL, 1UL, object_id.to_uint64()),
    )
  }
  assert_true(history_observe_accepts(reader, fill))
  assert_false(
    history_observe_accepts(reader, [
      history_range_end_notice(1UL, 2UL, 0UL, EndOfUnknownRange),
    ]),
  )
  assert_true(
    history_observe_accepts(reader, [
      history_fetch_object_notice(fixture, 1UL, 2UL, 0UL),
    ]),
  )
  assert_false(
    history_observe_accepts(reader, [
      history_range_end_notice(1UL, 1UL, max, EndOfUnknownRange),
    ]),
  )
  assert_eq(reader.fill_range_ends, 0)
}
