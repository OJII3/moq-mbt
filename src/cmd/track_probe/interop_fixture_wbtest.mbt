///|
fn fixture_test_track() -> @protocol.TrackName {
  { namespace_fields: [b"moq-test"], name: b"track", }
}

///|
fn fixture_stream_header(
  group_id : UInt64,
  priority : Byte?,
  mode : @protocol.SubgroupIdMode,
) -> @protocol.SubgroupHeader {
  {
    track_alias: 1UL,
    group_id,
    subgroup_id_mode: mode,
    publisher_priority: priority,
    end_of_group: false,
    first_object: false,
    has_properties: false,
  }
}

///|
fn fixture_frame(
  object_id : UInt64,
  status : @protocol.ObjectStatus,
  payload : Bytes,
  properties : Bytes,
) -> @protocol.SubgroupFrame {
  { object_id, status, properties, payload, }
}

///|
fn fixture_datagram(
  group_id : UInt64,
  object_id : UInt64,
  status : @protocol.ObjectStatus,
  end_of_group : Bool,
  payload : Bytes,
  properties : Bytes,
) -> @protocol.ObjectDatagram {
  {
    track_alias: 1UL,
    group_id,
    object_id,
    publisher_priority: Some(128),
    end_of_group,
    properties,
    status,
    payload,
  }
}

///|
fn fixture_object_notice(
  subscription : UInt64,
  header : @protocol.SubgroupHeader,
  frames : Array[@protocol.SubgroupFrame],
) -> @session.SessionNotice {
  Object(
    ObjectReceivedNotice(
      RequestId(subscription),
      StreamId(10),
      fixture_test_track(),
      header,
      frames,
    ),
  )
}

///|
fn fixture_datagram_notice(
  subscription : UInt64,
  datagram : @protocol.ObjectDatagram,
) -> @session.SessionNotice {
  Datagram(
    ObjectDatagramReceivedNotice(
      RequestId(subscription),
      fixture_test_track(),
      datagram,
    ),
  )
}

///|
fn fixture_done_notice(subscription : UInt64) -> @session.SessionNotice {
  Publish(
    PublishDoneNotice(RequestId(subscription), {
      code: 2UL,
      stream_count: 0UL,
      reason: b"",
    }),
  )
}

///|
fn fixture_observe_accepts(
  observer : InteropObserver,
  notices : Array[@session.SessionNotice],
) -> Bool {
  try {
    observer.observe_notices(notices)
    true
  } catch {
    _ => false
  }
}

///|
fn fixture_data_frames(
  fixture : InteropFixture,
  last_normal : UInt64,
) -> Array[@protocol.SubgroupFrame] {
  let frames : Array[@protocol.SubgroupFrame] = []
  for object_id in 0..<last_normal.to_int() {
    let object_id = object_id.to_uint64()
    frames.push(
      fixture_frame(
        object_id,
        Normal,
        fixture.payload(object_id),
        fixture.properties(),
      ),
    )
  }
  frames
}

///|
test "accepts an END_OF_TRACK-only stream after the final expected location" {
  let fixture = InteropFixture::baseline()
  let observer = InteropObserver::new(fixture, 1UL, false)
  observer.track_alias = Some(1UL)
  let header = fixture_stream_header(3UL, Some(7), Explicit(9UL))
  assert_true(
    fixture_observe_accepts(observer, [
      fixture_object_notice(1UL, header, [
        fixture_frame(0UL, EndOfTrack, b"", b""),
      ]),
    ]),
  )
  assert_eq(observer.objects, 0)
  assert_eq(observer.markers, 0)

  let after_object = InteropObserver::new(fixture, 1UL, false)
  after_object.track_alias = Some(1UL)
  assert_true(
    fixture_observe_accepts(after_object, [
      fixture_object_notice(
        1UL,
        fixture_stream_header(2UL, Some(7), Explicit(9UL)),
        [fixture_frame(5UL, EndOfTrack, b"", b"")],
      ),
    ]),
  )
  assert_eq(after_object.objects, 0)
  assert_eq(after_object.markers, 0)

  let wrong_alias = InteropObserver::new(fixture, 1UL, false)
  wrong_alias.track_alias = Some(2UL)
  assert_false(
    fixture_observe_accepts(wrong_alias, [
      fixture_object_notice(1UL, header, [
        fixture_frame(0UL, EndOfTrack, b"", b""),
      ]),
    ]),
  )
}

///|
test "accepts normal data with a trailing END_OF_TRACK without counting it" {
  let fixture = InteropFixture::baseline()
  let observer = InteropObserver::new(fixture, 1UL, false)
  observer.track_alias = Some(1UL)
  let frames = fixture_data_frames(fixture, 5UL)
  frames.push(fixture_frame(5UL, EndOfTrack, b"", b""))
  assert_true(
    fixture_observe_accepts(observer, [
      fixture_object_notice(
        1UL,
        fixture_stream_header(2UL, Some(128), Zero),
        frames,
      ),
    ]),
  )
  assert_eq(observer.objects, 5)
  assert_eq(observer.markers, 0)
}

///|
test "rejects malformed END_OF_TRACK on a stream" {
  let fixture = InteropFixture::baseline()
  let observer = InteropObserver::new(fixture, 1UL, false)
  observer.track_alias = Some(1UL)

  let non_final : Array[@protocol.SubgroupFrame] = [
    fixture_frame(5UL, EndOfTrack, b"", b""),
    fixture_frame(0UL, Normal, fixture.payload(0UL), fixture.properties()),
  ]
  assert_false(
    fixture_observe_accepts(observer, [
      fixture_object_notice(
        1UL,
        fixture_stream_header(2UL, Some(128), Zero),
        non_final,
      ),
    ]),
  )

  let cases : Array[(@protocol.SubgroupHeader, Array[@protocol.SubgroupFrame])] = [
    (
      fixture_stream_header(2UL, Some(128), Zero),
      [fixture_frame(4UL, EndOfTrack, b"", b"")],
    ),
    (
      fixture_stream_header(2UL, Some(128), Zero),
      [fixture_frame(0UL, EndOfTrack, b"", b"")],
    ),
    (
      fixture_stream_header(1UL, Some(128), Zero),
      [fixture_frame(100UL, EndOfTrack, b"", b"")],
    ),
    (
      fixture_stream_header(3UL, Some(128), Zero),
      [fixture_frame(0UL, EndOfTrack, b"x", b"")],
    ),
    (
      fixture_stream_header(3UL, Some(128), Zero),
      [fixture_frame(0UL, EndOfTrack, b"", b"p")],
    ),
  ]
  for (header, frames) in cases {
    assert_false(
      fixture_observe_accepts(observer, [
        fixture_object_notice(1UL, header, frames),
      ]),
    )
  }
  assert_eq(observer.objects, 0)
  assert_eq(observer.markers, 0)
}

///|
test "rejects extra normal objects and misplaced end-of-group markers" {
  let baseline = InteropFixture::baseline()
  let extra_object = InteropObserver::new(baseline, 1UL, false)
  extra_object.track_alias = Some(1UL)
  assert_false(
    fixture_observe_accepts(extra_object, [
      fixture_object_notice(1UL, fixture_stream_header(2UL, Some(128), Zero), [
        fixture_frame(5UL, Normal, baseline.payload(5UL), b""),
      ]),
    ]),
  )
  assert_eq(extra_object.objects, 0)
  assert_eq(extra_object.markers, 0)

  let misplaced_normal = InteropObserver::new(baseline, 1UL, false)
  misplaced_normal.track_alias = Some(1UL)
  assert_false(
    fixture_observe_accepts(misplaced_normal, [
      fixture_object_notice(1UL, fixture_stream_header(2UL, Some(128), Zero), [
        fixture_frame(1UL, EndOfGroup, b"", b""),
      ]),
    ]),
  )
  assert_eq(misplaced_normal.objects, 0)
  assert_eq(misplaced_normal.markers, 0)

  let marked = InteropFixture::base()
  let normal_marker = InteropObserver::new(marked, 1UL, false)
  normal_marker.track_alias = Some(1UL)
  assert_false(
    fixture_observe_accepts(normal_marker, [
      fixture_object_notice(1UL, fixture_stream_header(0UL, Some(200), Zero), [
        fixture_frame(5UL, Normal, marked.payload(5UL), b""),
      ]),
    ]),
  )
  assert_eq(normal_marker.objects, 0)
  assert_eq(normal_marker.markers, 0)

  let end_of_group_normal = InteropObserver::new(marked, 1UL, false)
  end_of_group_normal.track_alias = Some(1UL)
  assert_false(
    fixture_observe_accepts(end_of_group_normal, [
      fixture_object_notice(1UL, fixture_stream_header(0UL, Some(200), Zero), [
        fixture_frame(1UL, EndOfGroup, b"", b""),
      ]),
    ]),
  )
  assert_eq(end_of_group_normal.objects, 0)
  assert_eq(end_of_group_normal.markers, 0)

  let payload_marker = InteropObserver::new(marked, 1UL, false)
  payload_marker.track_alias = Some(1UL)
  assert_false(
    fixture_observe_accepts(payload_marker, [
      fixture_object_notice(1UL, fixture_stream_header(0UL, Some(200), Zero), [
        fixture_frame(5UL, EndOfGroup, b"x", b""),
      ]),
    ]),
  )
  assert_eq(payload_marker.objects, 0)
  assert_eq(payload_marker.markers, 0)

  let properties_marker = InteropObserver::new(marked, 1UL, false)
  properties_marker.track_alias = Some(1UL)
  assert_false(
    fixture_observe_accepts(properties_marker, [
      fixture_object_notice(1UL, fixture_stream_header(0UL, Some(200), Zero), [
        fixture_frame(5UL, EndOfGroup, b"", b"p"),
      ]),
    ]),
  )
  assert_eq(properties_marker.objects, 0)
  assert_eq(properties_marker.markers, 0)
}

///|
test "keeps end-of-group marker expectations alongside a trailing END_OF_TRACK" {
  let fixture = InteropFixture::base()
  let observer = InteropObserver::new(fixture, 1UL, false)
  observer.track_alias = Some(1UL)
  let frames = fixture_data_frames(fixture, 5UL)
  frames.push(fixture_frame(5UL, EndOfGroup, b"", b""))
  assert_true(
    fixture_observe_accepts(observer, [
      fixture_object_notice(
        1UL,
        fixture_stream_header(0UL, Some(200), Zero),
        frames,
      ),
    ]),
  )
  assert_eq(observer.objects, 5)
  assert_eq(observer.markers, 1)
  assert_true(
    fixture_observe_accepts(observer, [
      fixture_object_notice(
        1UL,
        fixture_stream_header(3UL, Some(7), Explicit(9UL)),
        [fixture_frame(0UL, EndOfTrack, b"", b"")],
      ),
    ]),
  )
  assert_eq(observer.objects, 5)
  assert_eq(observer.markers, 1)

  let batched = InteropObserver::new(fixture, 1UL, false)
  batched.track_alias = Some(1UL)
  let batched_frames = fixture_data_frames(fixture, 5UL)
  batched_frames.push(fixture_frame(5UL, EndOfGroup, b"", b""))
  batched_frames.push(fixture_frame(6UL, EndOfTrack, b"", b""))
  assert_true(
    fixture_observe_accepts(batched, [
      fixture_object_notice(
        1UL,
        fixture_stream_header(2UL, Some(200), Zero),
        batched_frames,
      ),
    ]),
  )
  assert_eq(batched.objects, 5)
  assert_eq(batched.markers, 1)
}

///|
test "accepts an END_OF_TRACK-only stream on a datagram track and rejects normal streams" {
  let fixture = match InteropFixture::for_case("moq-test-datagram") {
    Some(fixture) => fixture
    None => fail("expected the moq-test-datagram fixture")
  }
  let observer = InteropObserver::new(fixture, 1UL, false)
  observer.track_alias = Some(1UL)
  assert_true(
    fixture_observe_accepts(observer, [
      fixture_object_notice(
        1UL,
        fixture_stream_header(3UL, Some(7), Explicit(9UL)),
        [fixture_frame(0UL, EndOfTrack, b"", b"")],
      ),
    ]),
  )
  assert_eq(observer.objects, 0)
  assert_eq(observer.markers, 0)
  assert_false(
    fixture_observe_accepts(observer, [
      fixture_object_notice(1UL, fixture_stream_header(0UL, Some(200), Zero), [
        fixture_frame(0UL, Normal, fixture.payload(0UL), fixture.properties()),
      ]),
    ]),
  )
  assert_eq(observer.objects, 0)
  assert_eq(observer.markers, 0)
}

///|
test "accepts END_OF_TRACK datagrams on stream and datagram tracks and rejects normal datagrams" {
  let stream_fixture = InteropFixture::baseline()
  let stream_observer = InteropObserver::new(stream_fixture, 1UL, false)
  stream_observer.track_alias = Some(1UL)
  assert_true(
    fixture_observe_accepts(stream_observer, [
      fixture_datagram_notice(
        1UL,
        fixture_datagram(3UL, 0UL, EndOfTrack, false, b"", b""),
      ),
    ]),
  )
  assert_true(
    fixture_observe_accepts(stream_observer, [
      fixture_datagram_notice(
        1UL,
        fixture_datagram(2UL, 5UL, EndOfTrack, false, b"", b""),
      ),
    ]),
  )
  assert_eq(stream_observer.objects, 0)
  assert_eq(stream_observer.markers, 0)
  assert_false(
    fixture_observe_accepts(stream_observer, [
      fixture_datagram_notice(
        1UL,
        fixture_datagram(
          0UL,
          0UL,
          Normal,
          false,
          stream_fixture.payload(0UL),
          stream_fixture.properties(),
        ),
      ),
    ]),
  )

  let datagram_fixture = match InteropFixture::for_case("moq-test-datagram") {
    Some(fixture) => fixture
    None => fail("expected the moq-test-datagram fixture")
  }
  let datagram_observer = InteropObserver::new(datagram_fixture, 1UL, false)
  datagram_observer.track_alias = Some(1UL)
  assert_true(
    fixture_observe_accepts(datagram_observer, [
      fixture_datagram_notice(
        1UL,
        fixture_datagram(3UL, 0UL, EndOfTrack, false, b"", b""),
      ),
    ]),
  )
  assert_eq(datagram_observer.objects, 0)
  assert_eq(datagram_observer.markers, 0)
  assert_false(
    fixture_observe_accepts(datagram_observer, [
      fixture_datagram_notice(
        1UL,
        fixture_datagram(
          0UL,
          0UL,
          Normal,
          false,
          datagram_fixture.payload(0UL),
          datagram_fixture.properties(),
        ),
      ),
    ]),
  )
  assert_eq(datagram_observer.objects, 0)
  assert_eq(datagram_observer.markers, 0)

  let wrong_alias = InteropObserver::new(stream_fixture, 1UL, false)
  wrong_alias.track_alias = Some(2UL)
  assert_false(
    fixture_observe_accepts(wrong_alias, [
      fixture_datagram_notice(
        1UL,
        fixture_datagram(3UL, 0UL, EndOfTrack, false, b"", b""),
      ),
    ]),
  )
}

///|
test "rejects malformed END_OF_TRACK datagrams" {
  let fixture = InteropFixture::baseline()
  let observer = InteropObserver::new(fixture, 1UL, false)
  observer.track_alias = Some(1UL)
  let malformed = [
    fixture_datagram(3UL, 0UL, EndOfTrack, true, b"", b""),
    fixture_datagram(3UL, 0UL, EndOfTrack, false, b"x", b""),
    fixture_datagram(3UL, 0UL, EndOfTrack, false, b"", b"p"),
    fixture_datagram(2UL, 4UL, EndOfTrack, false, b"", b""),
    fixture_datagram(2UL, 0UL, EndOfTrack, false, b"", b""),
    fixture_datagram(1UL, 99UL, EndOfTrack, false, b"", b""),
  ]
  for datagram in malformed {
    assert_false(
      fixture_observe_accepts(observer, [fixture_datagram_notice(1UL, datagram)]),
    )
  }
  assert_eq(observer.objects, 0)
  assert_eq(observer.markers, 0)
}

///|
test "keeps zero counts with expect_none after END_OF_TRACK" {
  let fixture = InteropFixture::baseline()
  let observer = InteropObserver::new(fixture, 1UL, true)
  observer.track_alias = Some(1UL)
  assert_true(
    fixture_observe_accepts(observer, [
      fixture_object_notice(
        1UL,
        fixture_stream_header(3UL, Some(7), Explicit(9UL)),
        [fixture_frame(0UL, EndOfTrack, b"", b"")],
      ),
    ]),
  )
  assert_true(
    fixture_observe_accepts(observer, [
      fixture_datagram_notice(
        1UL,
        fixture_datagram(3UL, 0UL, EndOfTrack, false, b"", b""),
      ),
    ]),
  )
  assert_true(fixture_observe_accepts(observer, [fixture_done_notice(1UL)]))
  assert_eq(observer.objects, 0)
  assert_eq(observer.markers, 0)
  assert_true(observer.complete())
  observer.check_complete()
}

///|
test "fixture sender waits for a forwarding update before falling back to the initial state" {
  let fixture = InteropFixture::baseline()
  let sender = InteropFixtureSender::new(
    fixture,
    fixture_test_track(),
    1UL,
    1UL,
    20,
    false,
    false,
  )
  sender.forward_wait_deadline = @env.now() + 1000UL
  assert_false(sender.effective_forward())
  sender.forward_state_known = true
  sender.forward_enabled = false
  assert_false(sender.effective_forward())
  sender.forward_enabled = true
  assert_true(sender.effective_forward())

  let fallback = InteropFixtureSender::new(
    fixture,
    fixture_test_track(),
    1UL,
    1UL,
    20,
    false,
    false,
  )
  fallback.forward_wait_deadline = @env.now()
  assert_true(fallback.effective_forward())

  let forward_zero = InteropFixtureSender::new(
    fixture,
    fixture_test_track(),
    1UL,
    1UL,
    20,
    true,
    false,
  )
  forward_zero.forward_wait_deadline = @env.now()
  assert_false(forward_zero.effective_forward())
}
