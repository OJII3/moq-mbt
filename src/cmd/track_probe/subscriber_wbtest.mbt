///|
fn subscriber_test_track() -> @protocol.TrackName {
  { namespace_fields: [b"moq-test"], name: b"track", }
}

///|
fn subscriber_test_header(group_id : UInt64) -> @protocol.SubgroupHeader {
  {
    track_alias: 1UL,
    group_id,
    subgroup_id_mode: Zero,
    publisher_priority: Some(128),
    end_of_group: true,
    first_object: false,
    has_properties: false,
  }
}

///|
fn subscriber_test_frame(
  object_id : UInt64,
  status : @protocol.ObjectStatus,
  payload : Bytes,
  properties : Bytes,
) -> @protocol.SubgroupFrame {
  { object_id, status, properties, payload, }
}

///|
fn subscriber_test_state(
  group_count : UInt64,
  objects_per_group : UInt64,
) -> SubscriberProbeState {
  subscriber_test_state_with_datagrams(group_count, objects_per_group, false)
}

///|
fn subscriber_test_state_with_datagrams(
  group_count : UInt64,
  objects_per_group : UInt64,
  expect_datagram : Bool,
) -> SubscriberProbeState {
  {
    request_id: 1UL,
    group_count,
    objects_per_group,
    object_bytes: 0,
    expect_datagram,
    next_object_ids: {},
    finished_groups: {},
    eot_groups: {},
    track_alias: Some(1UL),
    received_objects: 0UL,
    received_sample_datagram: false,
    publish_done_received: false,
  }
}

///|
fn subscriber_test_object_notice(
  header : @protocol.SubgroupHeader,
  frames : Array[@protocol.SubgroupFrame],
) -> @session.SessionNotice {
  Object(
    ObjectReceivedNotice(
      RequestId(1UL),
      StreamId(10),
      subscriber_test_track(),
      header,
      frames,
    ),
  )
}

///|
fn subscriber_test_group_finished(group_id : UInt64) -> @session.SessionNotice {
  Object(GroupFinishedNotice(RequestId(1UL), group_id))
}

///|
fn subscriber_test_datagram(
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
fn subscriber_test_datagram_notice(
  datagram : @protocol.ObjectDatagram,
) -> @session.SessionNotice {
  Datagram(
    ObjectDatagramReceivedNotice(
      RequestId(1UL),
      subscriber_test_track(),
      datagram,
    ),
  )
}

///|
fn subscriber_test_accepts(
  state : SubscriberProbeState,
  notices : Array[@session.SessionNotice],
) -> Bool {
  try {
    ignore(handle_subscriber_notices(notices, state))
    true
  } catch {
    _ => false
  }
}

///|
fn subscriber_test_data_frames(
  group_id : UInt64,
  objects_per_group : UInt64,
) -> Array[@protocol.SubgroupFrame] {
  let frames : Array[@protocol.SubgroupFrame] = []
  for object_id in 0UL..<objects_per_group {
    frames.push(
      subscriber_test_frame(
        object_id,
        Normal,
        probe_object_payload(group_id, object_id, 0),
        probe_properties(),
      ),
    )
  }
  frames
}

///|
test "accepts END_OF_TRACK-only streams without counting objects" {
  let after_group = subscriber_test_state(2UL, 2UL)
  assert_true(
    subscriber_test_accepts(after_group, [
      subscriber_test_object_notice(subscriber_test_header(2UL), [
        subscriber_test_frame(0UL, EndOfTrack, b"", b""),
      ]),
    ]),
  )
  assert_eq(after_group.received_objects, 0UL)
  assert_true(after_group.next_object_ids.is_empty())
  assert_true(after_group.eot_groups.get(2UL) is Some(_))

  let after_object = subscriber_test_state(2UL, 2UL)
  assert_true(
    subscriber_test_accepts(after_object, [
      subscriber_test_object_notice(subscriber_test_header(1UL), [
        subscriber_test_frame(2UL, EndOfTrack, b"", b""),
      ]),
    ]),
  )
  assert_eq(after_object.received_objects, 0UL)
  assert_true(after_object.next_object_ids.is_empty())
  assert_true(after_object.eot_groups.get(1UL) is Some(_))
}

///|
test "accepts final group data with a trailing END_OF_TRACK in the same notice" {
  let state = subscriber_test_state(2UL, 2UL)
  let frames = subscriber_test_data_frames(1UL, 2UL)
  frames.push(subscriber_test_frame(2UL, EndOfTrack, b"", b""))
  assert_true(
    subscriber_test_accepts(state, [
      subscriber_test_object_notice(subscriber_test_header(1UL), frames),
    ]),
  )
  assert_eq(state.received_objects, 2UL)
  assert_eq(state.next_object_ids.get(1UL), Some(2UL))
  assert_true(state.eot_groups.get(1UL) is Some(_))
  assert_true(state.finished_groups.is_empty())

  assert_true(
    subscriber_test_accepts(state, [subscriber_test_group_finished(1UL)]),
  )
  assert_eq(state.finished_groups.length(), 1)
}

///|
test "does not count or double-finish END_OF_TRACK groups" {
  let state = subscriber_test_state(2UL, 2UL)
  assert_true(
    subscriber_test_accepts(state, [
      subscriber_test_object_notice(subscriber_test_header(2UL), [
        subscriber_test_frame(0UL, EndOfTrack, b"", b""),
      ]),
    ]),
  )
  assert_true(
    subscriber_test_accepts(state, [subscriber_test_group_finished(2UL)]),
  )
  assert_true(
    subscriber_test_accepts(state, [subscriber_test_group_finished(2UL)]),
  )
  assert_true(state.finished_groups.is_empty())

  let eot_final = subscriber_test_state(2UL, 2UL)
  assert_true(
    subscriber_test_accepts(eot_final, [
      subscriber_test_object_notice(subscriber_test_header(1UL), [
        subscriber_test_frame(2UL, EndOfTrack, b"", b""),
      ]),
      subscriber_test_group_finished(1UL),
    ]),
  )
  assert_true(eot_final.finished_groups.is_empty())
}

///|
test "ignores a repeated GroupFinished for a finished END_OF_TRACK group" {
  let state = subscriber_test_state(2UL, 2UL)
  let frames = subscriber_test_data_frames(1UL, 2UL)
  frames.push(subscriber_test_frame(2UL, EndOfTrack, b"", b""))
  assert_true(
    subscriber_test_accepts(state, [
      subscriber_test_object_notice(subscriber_test_header(1UL), frames),
      subscriber_test_group_finished(1UL),
    ]),
  )
  assert_eq(state.finished_groups.length(), 1)
  assert_true(
    subscriber_test_accepts(state, [subscriber_test_group_finished(1UL)]),
  )
  assert_eq(state.finished_groups.length(), 1)
  assert_true(state.finished_groups.get(1UL) is Some(_))
}

///|
test "rejects malformed END_OF_TRACK streams" {
  let non_final : Array[@protocol.SubgroupFrame] = [
    subscriber_test_frame(2UL, EndOfTrack, b"", b""),
    subscriber_test_frame(
      0UL,
      Normal,
      probe_object_payload(1UL, 0UL, 0),
      probe_properties(),
    ),
  ]
  assert_false(
    subscriber_test_accepts(subscriber_test_state(2UL, 2UL), [
      subscriber_test_object_notice(subscriber_test_header(1UL), non_final),
    ]),
  )

  let cases : Array[(@protocol.SubgroupHeader, Array[@protocol.SubgroupFrame])] = [
    (
      subscriber_test_header(1UL),
      [subscriber_test_frame(1UL, EndOfTrack, b"", b"")],
    ),
    (
      subscriber_test_header(1UL),
      [subscriber_test_frame(0UL, EndOfTrack, b"", b"")],
    ),
    (
      subscriber_test_header(0UL),
      [subscriber_test_frame(0UL, EndOfTrack, b"", b"")],
    ),
    (
      subscriber_test_header(2UL),
      [subscriber_test_frame(0UL, EndOfTrack, b"x", b"")],
    ),
    (
      subscriber_test_header(2UL),
      [subscriber_test_frame(0UL, EndOfTrack, b"", b"p")],
    ),
  ]
  for (header, frames) in cases {
    let state = subscriber_test_state(2UL, 2UL)
    assert_false(
      subscriber_test_accepts(state, [
        subscriber_test_object_notice(header, frames),
      ]),
    )
    assert_eq(state.received_objects, 0UL)
    assert_true(state.eot_groups.is_empty())
  }
}

///|
test "rejects extra normal objects after END_OF_TRACK with existing checks" {
  let after_group_eot = subscriber_test_state(2UL, 2UL)
  assert_true(
    subscriber_test_accepts(after_group_eot, [
      subscriber_test_object_notice(subscriber_test_header(2UL), [
        subscriber_test_frame(0UL, EndOfTrack, b"", b""),
      ]),
    ]),
  )
  assert_false(
    subscriber_test_accepts(after_group_eot, [
      subscriber_test_object_notice(subscriber_test_header(2UL), [
        subscriber_test_frame(
          0UL,
          Normal,
          probe_object_payload(2UL, 0UL, 0),
          probe_properties(),
        ),
      ]),
    ]),
  )

  let after_final_eot = subscriber_test_state(2UL, 2UL)
  let frames = subscriber_test_data_frames(1UL, 2UL)
  frames.push(subscriber_test_frame(2UL, EndOfTrack, b"", b""))
  assert_true(
    subscriber_test_accepts(after_final_eot, [
      subscriber_test_object_notice(subscriber_test_header(1UL), frames),
    ]),
  )
  assert_eq(after_final_eot.received_objects, 2UL)
  assert_false(
    subscriber_test_accepts(after_final_eot, [
      subscriber_test_object_notice(subscriber_test_header(1UL), [
        subscriber_test_frame(
          0UL,
          Normal,
          probe_object_payload(1UL, 0UL, 0),
          probe_properties(),
        ),
      ]),
    ]),
  )
  assert_eq(after_final_eot.received_objects, 2UL)
  assert_eq(after_final_eot.next_object_ids.get(1UL), Some(2UL))
}

///|
test "verifies PUBLISH_DONE without counting END_OF_TRACK streams" {
  let state = subscriber_test_state(2UL, 2UL)
  let final_frames = subscriber_test_data_frames(1UL, 2UL)
  final_frames.push(subscriber_test_frame(2UL, EndOfTrack, b"", b""))
  let notices : Array[@session.SessionNotice] = [
    subscriber_test_object_notice(
      subscriber_test_header(0UL),
      subscriber_test_data_frames(0UL, 2UL),
    ),
    subscriber_test_group_finished(0UL),
    subscriber_test_object_notice(subscriber_test_header(1UL), final_frames),
    subscriber_test_group_finished(1UL),
    subscriber_test_object_notice(subscriber_test_header(2UL), [
      subscriber_test_frame(0UL, EndOfTrack, b"", b""),
    ]),
    subscriber_test_group_finished(2UL),
    Publish(
      PublishDoneNotice(RequestId(1UL), {
        code: 2UL,
        stream_count: 2UL,
        reason: b"",
      }),
    ),
  ]
  let finished = handle_subscriber_notices(notices, state) catch { _ => false }
  assert_true(finished)
  assert_true(state.publish_done_received)
  assert_eq(state.received_objects, 4UL)
  assert_eq(state.finished_groups.length(), 2)
}

///|
test "uses the datagram mode final location for END_OF_TRACK-only streams" {
  let at_object_zero = subscriber_test_state_with_datagrams(2UL, 2UL, true)
  assert_false(
    subscriber_test_accepts(at_object_zero, [
      subscriber_test_object_notice(subscriber_test_header(2UL), [
        subscriber_test_frame(0UL, EndOfTrack, b"", b""),
      ]),
    ]),
  )
  assert_eq(at_object_zero.received_objects, 0UL)
  assert_true(at_object_zero.eot_groups.is_empty())

  let at_object_one = subscriber_test_state_with_datagrams(2UL, 2UL, true)
  assert_false(
    subscriber_test_accepts(at_object_one, [
      subscriber_test_object_notice(subscriber_test_header(2UL), [
        subscriber_test_frame(1UL, EndOfTrack, b"", b""),
      ]),
    ]),
  )
  assert_true(at_object_one.eot_groups.is_empty())

  let after_object = subscriber_test_state_with_datagrams(2UL, 2UL, true)
  assert_true(
    subscriber_test_accepts(after_object, [
      subscriber_test_object_notice(subscriber_test_header(2UL), [
        subscriber_test_frame(2UL, EndOfTrack, b"", b""),
      ]),
    ]),
  )
  assert_eq(after_object.received_objects, 0UL)
  assert_true(after_object.next_object_ids.is_empty())
  assert_true(after_object.eot_groups.get(2UL) is Some(_))

  let after_group = subscriber_test_state_with_datagrams(2UL, 2UL, true)
  assert_true(
    subscriber_test_accepts(after_group, [
      subscriber_test_object_notice(subscriber_test_header(3UL), [
        subscriber_test_frame(0UL, EndOfTrack, b"", b""),
      ]),
    ]),
  )
  assert_eq(after_group.received_objects, 0UL)
  assert_true(after_group.eot_groups.get(3UL) is Some(_))
}

///|
test "accepts END_OF_TRACK datagrams after the datagram final location and rejects malformed ones" {
  let state = subscriber_test_state_with_datagrams(2UL, 2UL, true)
  assert_true(
    subscriber_test_accepts(state, [
      subscriber_test_datagram_notice(
        subscriber_test_datagram(4UL, 0UL, EndOfTrack, false, b"", b""),
      ),
    ]),
  )
  assert_true(
    subscriber_test_accepts(state, [
      subscriber_test_datagram_notice(
        subscriber_test_datagram(3UL, 0UL, EndOfTrack, false, b"", b""),
      ),
    ]),
  )
  assert_true(
    subscriber_test_accepts(state, [
      subscriber_test_datagram_notice(
        subscriber_test_datagram(2UL, 2UL, EndOfTrack, false, b"", b""),
      ),
    ]),
  )
  assert_eq(state.received_objects, 0UL)
  assert_true(state.eot_groups.is_empty())
  assert_false(state.received_sample_datagram)

  let malformed : Array[@protocol.ObjectDatagram] = [
    subscriber_test_datagram(2UL, 1UL, EndOfTrack, false, b"", b""),
    subscriber_test_datagram(2UL, 0UL, EndOfTrack, false, b"", b""),
    subscriber_test_datagram(1UL, 0UL, EndOfTrack, false, b"", b""),
    subscriber_test_datagram(0UL, 0UL, EndOfTrack, false, b"", b""),
    subscriber_test_datagram(4UL, 0UL, EndOfTrack, false, b"x", b""),
    subscriber_test_datagram(4UL, 0UL, EndOfTrack, false, b"", b"p"),
    subscriber_test_datagram(4UL, 0UL, EndOfTrack, true, b"", b""),
  ]
  for datagram in malformed {
    let malformed_state = subscriber_test_state_with_datagrams(2UL, 2UL, true)
    assert_false(
      subscriber_test_accepts(malformed_state, [
        subscriber_test_datagram_notice(datagram),
      ]),
    )
    assert_eq(malformed_state.received_objects, 0UL)
    assert_true(malformed_state.eot_groups.is_empty())
  }
}

///|
test "accepts legitimate END_OF_TRACK datagrams on stream tracks and rejects normal datagrams" {
  let state = subscriber_test_state(2UL, 2UL)
  assert_true(
    subscriber_test_accepts(state, [
      subscriber_test_datagram_notice(
        subscriber_test_datagram(4UL, 0UL, EndOfTrack, false, b"", b""),
      ),
    ]),
  )
  assert_true(
    subscriber_test_accepts(state, [
      subscriber_test_datagram_notice(
        subscriber_test_datagram(2UL, 0UL, EndOfTrack, false, b"", b""),
      ),
    ]),
  )
  assert_false(
    subscriber_test_accepts(state, [
      subscriber_test_datagram_notice(
        subscriber_test_datagram(1UL, 1UL, EndOfTrack, false, b"", b""),
      ),
    ]),
  )
  assert_false(
    subscriber_test_accepts(state, [
      subscriber_test_datagram_notice(
        subscriber_test_datagram(
          2UL,
          0UL,
          Normal,
          false,
          @interop_fixture.object_datagram_payload(),
          b"",
        ),
      ),
    ]),
  )
  assert_false(
    subscriber_test_accepts(state, [
      subscriber_test_datagram_notice(
        subscriber_test_datagram(3UL, 0UL, EndOfGroup, false, b"", b""),
      ),
    ]),
  )
  assert_eq(state.received_objects, 0UL)
  assert_true(state.eot_groups.is_empty())
  assert_false(state.received_sample_datagram)
  assert_false(state.publish_done_received)
}
