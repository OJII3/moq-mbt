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
