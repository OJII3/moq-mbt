///|
fn lifecycle_test_track() -> @protocol.TrackName {
  { namespace_fields: [b"interop"], name: b"lifecycle-b", }
}

///|
fn lifecycle_test_state() -> LifecycleState {
  {
    publish_a: 10UL,
    publish_b: 11UL,
    publish_stream_b: 20L,
    subscribe_a: 1UL,
    subscribe_b: 2UL,
    subscribe_stream_a: 21L,
    alias_a: Some(1UL),
    alias_b: Some(2UL),
    update_off: None,
    update_on: None,
    subscribed_a: true,
    subscribed_b: true,
    update_off_accepted: false,
    update_on_accepted: false,
    received_a0: false,
    received_b0: false,
    received_b1: false,
    finished_a0: false,
    finished_b0: false,
    finished_b1: false,
    cancelled_a: false,
    cancel_transport_closed: false,
    finished_a_streams: 0UL,
    finished_b_streams: 0UL,
    done_b_sent: false,
    done_b_send_completed: false,
    done_b_received: false,
    object_stream_requests: {},
    eot_groups_b: {},
  }
}

///|
fn lifecycle_test_frame(
  object_id : UInt64,
  status : @protocol.ObjectStatus,
  payload : Bytes,
  properties : Bytes,
) -> @protocol.SubgroupFrame {
  { object_id, status, properties, payload, }
}

///|
fn lifecycle_test_object_notice(
  subscription : UInt64,
  track_alias_value : UInt64,
  group_id : UInt64,
  frames : Array[@protocol.SubgroupFrame],
) -> @session.SessionNotice {
  Object(
    ObjectReceivedNotice(
      RequestId(subscription),
      StreamId(10),
      lifecycle_test_track(),
      {
        track_alias: track_alias_value,
        group_id,
        subgroup_id_mode: Zero,
        publisher_priority: Some(128),
        end_of_group: true,
        first_object: false,
        has_properties: false,
      },
      frames,
    ),
  )
}

///|
fn lifecycle_test_group_finished(
  subscription : UInt64,
  group_id : UInt64,
) -> @session.SessionNotice {
  Object(GroupFinishedNotice(RequestId(subscription), group_id))
}

///|
fn lifecycle_test_accepts(
  state : LifecycleState,
  notices : Array[@session.SessionNotice],
) -> Bool {
  try {
    state.observe_subscriber(notices)
    true
  } catch {
    _ => false
  }
}

///|
test "accepts track B END_OF_TRACK-only streams and ignores their Group end" {
  let state = lifecycle_test_state()
  assert_true(
    lifecycle_test_accepts(state, [
      lifecycle_test_object_notice(2UL, 2UL, 3UL, [
        lifecycle_test_frame(0UL, EndOfTrack, b"", b""),
      ]),
    ]),
  )
  assert_true(state.eot_groups_b.get(3UL) is Some(_))
  assert_true(
    lifecycle_test_accepts(state, [lifecycle_test_group_finished(2UL, 3UL)]),
  )

  assert_true(
    lifecycle_test_accepts(state, [
      lifecycle_test_object_notice(2UL, 2UL, 1UL, [
        lifecycle_test_frame(1UL, EndOfTrack, b"", b""),
      ]),
    ]),
  )
  assert_true(state.eot_groups_b.get(1UL) is Some(_))
  assert_true(
    lifecycle_test_accepts(state, [lifecycle_test_group_finished(2UL, 1UL)]),
  )
  assert_false(state.received_b1)
  assert_false(state.finished_b1)
}

///|
test "accepts track B data with a trailing END_OF_TRACK in the same notice" {
  let state = lifecycle_test_state()
  let frames : Array[@protocol.SubgroupFrame] = [
    lifecycle_test_frame(0UL, Normal, @utf8.encode("lifecycle-b-group-1"), b""),
    lifecycle_test_frame(1UL, EndOfTrack, b"", b""),
  ]
  assert_true(
    lifecycle_test_accepts(state, [
      lifecycle_test_object_notice(2UL, 2UL, 1UL, frames),
    ]),
  )
  assert_true(state.received_b1)
  assert_true(state.eot_groups_b.get(1UL) is Some(_))
  assert_false(state.finished_b1)
  assert_true(
    lifecycle_test_accepts(state, [lifecycle_test_group_finished(2UL, 1UL)]),
  )
  assert_true(state.finished_b1)
}

///|
test "keeps lifecycle track A and track B group 0 handling" {
  let state = lifecycle_test_state()
  assert_true(
    lifecycle_test_accepts(state, [
      lifecycle_test_object_notice(1UL, 1UL, 0UL, [
        lifecycle_test_frame(
          0UL,
          Normal,
          @utf8.encode("lifecycle-a-group-0"),
          b"",
        ),
      ]),
    ]),
  )
  assert_true(state.received_a0)
  assert_true(
    lifecycle_test_accepts(state, [lifecycle_test_group_finished(1UL, 0UL)]),
  )
  assert_true(state.finished_a0)

  assert_true(
    lifecycle_test_accepts(state, [
      lifecycle_test_object_notice(2UL, 2UL, 0UL, [
        lifecycle_test_frame(
          0UL,
          Normal,
          @utf8.encode("lifecycle-b-group-0"),
          b"",
        ),
      ]),
    ]),
  )
  assert_true(state.received_b0)
  assert_true(
    lifecycle_test_accepts(state, [lifecycle_test_group_finished(2UL, 0UL)]),
  )
  assert_true(state.finished_b0)
}

///|
test "rejects track A END_OF_TRACK and malformed lifecycle streams" {
  let track_a_eot = lifecycle_test_state()
  assert_false(
    lifecycle_test_accepts(track_a_eot, [
      lifecycle_test_object_notice(1UL, 1UL, 0UL, [
        lifecycle_test_frame(1UL, EndOfTrack, b"", b""),
      ]),
    ]),
  )
  assert_true(track_a_eot.eot_groups_b.is_empty())

  let track_b_before = lifecycle_test_state()
  assert_false(
    lifecycle_test_accepts(track_b_before, [
      lifecycle_test_object_notice(2UL, 2UL, 1UL, [
        lifecycle_test_frame(0UL, EndOfTrack, b"", b""),
      ]),
    ]),
  )

  let track_b_non_final = lifecycle_test_state()
  assert_false(
    lifecycle_test_accepts(track_b_non_final, [
      lifecycle_test_object_notice(2UL, 2UL, 3UL, [
        lifecycle_test_frame(0UL, EndOfTrack, b"", b""),
        lifecycle_test_frame(0UL, Normal, b"data", b""),
      ]),
    ]),
  )

  let track_b_payload = lifecycle_test_state()
  assert_false(
    lifecycle_test_accepts(track_b_payload, [
      lifecycle_test_object_notice(2UL, 2UL, 3UL, [
        lifecycle_test_frame(0UL, EndOfTrack, b"x", b""),
      ]),
    ]),
  )

  let track_b_alias = lifecycle_test_state()
  assert_false(
    lifecycle_test_accepts(track_b_alias, [
      lifecycle_test_object_notice(2UL, 9UL, 0UL, [
        lifecycle_test_frame(
          0UL,
          Normal,
          @utf8.encode("lifecycle-b-group-0"),
          b"",
        ),
      ]),
    ]),
  )

  let track_b_empty = lifecycle_test_state()
  assert_false(
    lifecycle_test_accepts(track_b_empty, [
      lifecycle_test_object_notice(2UL, 2UL, 0UL, []),
    ]),
  )

  let track_b_two_frames = lifecycle_test_state()
  assert_false(
    lifecycle_test_accepts(track_b_two_frames, [
      lifecycle_test_object_notice(2UL, 2UL, 0UL, [
        lifecycle_test_frame(
          0UL,
          Normal,
          @utf8.encode("lifecycle-b-group-0"),
          b"",
        ),
        lifecycle_test_frame(
          0UL,
          Normal,
          @utf8.encode("lifecycle-b-group-0"),
          b"",
        ),
      ]),
    ]),
  )

  let unexpected_ends = lifecycle_test_state()
  assert_false(
    lifecycle_test_accepts(unexpected_ends, [
      lifecycle_test_group_finished(2UL, 1UL),
    ]),
  )
  assert_false(
    lifecycle_test_accepts(unexpected_ends, [
      lifecycle_test_group_finished(2UL, 3UL),
    ]),
  )
  assert_false(
    lifecycle_test_accepts(unexpected_ends, [
      lifecycle_test_group_finished(1UL, 1UL),
    ]),
  )
}
