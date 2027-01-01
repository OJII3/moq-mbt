///|
fn observation_header(group_id : UInt64) -> @protocol.SubgroupHeader {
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
fn observation_frame(
  object_id : UInt64,
  status : @protocol.ObjectStatus,
  payload : Bytes,
  properties : Bytes,
) -> @protocol.SubgroupFrame {
  { object_id, status, properties, payload, }
}

///|
fn observation_accepts(
  observation : DataSubgroupObservation,
  header : @protocol.SubgroupHeader,
  frames : Array[@protocol.SubgroupFrame],
) -> Bool {
  try {
    observation.observe(header, frames)
    true
  } catch {
    _ => false
  }
}

///|
fn observation_data_frames() -> Array[@protocol.SubgroupFrame] {
  let frames : Array[@protocol.SubgroupFrame] = []
  for object_id in 0..<5 {
    let length = if object_id == 0 { 64 } else { 32 }
    frames.push(
      observation_frame(
        object_id.to_uint64(),
        Normal,
        interop_data_payload(length),
        b"",
      ),
    )
  }
  frames
}

///|
fn observation_datagram(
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
fn observation_datagram_notice(
  subscription : UInt64,
  datagram : @protocol.ObjectDatagram,
) -> @session.SessionNotice {
  Datagram(
    ObjectDatagramReceivedNotice(
      RequestId(subscription),
      { namespace_fields: [b"moq-test"], name: b"track", },
      datagram,
    ),
  )
}

///|
fn observation_notices_accept(
  observation : DataSubgroupObservation,
  notices : Array[@session.SessionNotice],
  subscription : UInt64,
) -> Bool {
  try {
    observation.observe_notices(notices, subscription)
    true
  } catch {
    _ => false
  }
}

///|
test "accepts END_OF_TRACK after the last expected object" {
  let after_group = DataSubgroupObservation::new()
  assert_true(
    observation_accepts(after_group, observation_header(3UL), [
      observation_frame(0UL, EndOfTrack, b"", b""),
    ]),
  )
  assert_eq(after_group.count, 0)
  assert_true(after_group.lengths.is_empty())

  let after_object = DataSubgroupObservation::new()
  assert_true(
    observation_accepts(after_object, observation_header(2UL), [
      observation_frame(5UL, EndOfTrack, b"", b""),
    ]),
  )
  assert_eq(after_object.count, 0)
  assert_true(after_object.lengths.is_empty())
}

///|
test "rejects END_OF_TRACK within the expected objects" {
  let last_expected = DataSubgroupObservation::new()
  assert_false(
    observation_accepts(last_expected, observation_header(2UL), [
      observation_frame(4UL, EndOfTrack, b"", b""),
    ]),
  )
  let first_group = DataSubgroupObservation::new()
  assert_false(
    observation_accepts(first_group, observation_header(0UL), [
      observation_frame(0UL, EndOfTrack, b"", b""),
    ]),
  )
}

///|
test "rejects END_OF_TRACK with payload or properties" {
  let with_payload = DataSubgroupObservation::new()
  assert_false(
    observation_accepts(with_payload, observation_header(3UL), [
      observation_frame(0UL, EndOfTrack, b"x", b""),
    ]),
  )
  let with_properties = DataSubgroupObservation::new()
  assert_false(
    observation_accepts(with_properties, observation_header(3UL), [
      observation_frame(0UL, EndOfTrack, b"", b"p"),
    ]),
  )
}

///|
test "rejects non-END_OF_TRACK objects in group 3" {
  let normal = DataSubgroupObservation::new()
  assert_false(
    observation_accepts(normal, observation_header(3UL), [
      observation_frame(0UL, Normal, interop_data_payload(64), b""),
    ]),
  )
  let end_of_group = DataSubgroupObservation::new()
  assert_false(
    observation_accepts(end_of_group, observation_header(3UL), [
      observation_frame(0UL, EndOfGroup, b"", b""),
    ]),
  )
  let empty = DataSubgroupObservation::new()
  assert_false(observation_accepts(empty, observation_header(3UL), []))
}

///|
test "accepts END_OF_TRACK batched after data objects" {
  let group = DataSubgroupObservation::new()
  let group_frames = observation_data_frames()
  group_frames.push(observation_frame(5UL, EndOfTrack, b"", b""))
  assert_true(observation_accepts(group, observation_header(2UL), group_frames))
  assert_eq(group.count, 5)
  assert_eq(group.lengths.length(), 5)

  let all_groups = DataSubgroupObservation::new()
  for group_id in 0..<3 {
    let frames = observation_data_frames()
    if group_id == 2 {
      frames.push(observation_frame(5UL, EndOfTrack, b"", b""))
    }
    assert_true(
      observation_accepts(
        all_groups,
        observation_header(group_id.to_uint64()),
        frames,
      ),
    )
  }
  assert_eq(all_groups.count, 15)
  assert_eq(all_groups.lengths.length(), 15)
}

///|
test "rejects END_OF_TRACK that is not the final frame" {
  let before_data = [
    observation_frame(0UL, Normal, interop_data_payload(64), b""),
    observation_frame(5UL, EndOfTrack, b"", b""),
    observation_frame(1UL, Normal, interop_data_payload(32), b""),
  ]
  assert_false(
    observation_accepts(
      DataSubgroupObservation::new(),
      observation_header(2UL),
      before_data,
    ),
  )
  let before_group_data = [
    observation_frame(0UL, EndOfTrack, b"", b""),
    observation_frame(0UL, Normal, interop_data_payload(64), b""),
  ]
  assert_false(
    observation_accepts(
      DataSubgroupObservation::new(),
      observation_header(3UL),
      before_group_data,
    ),
  )
}

///|
test "observes all fifteen expected data objects" {
  let observation = DataSubgroupObservation::new()
  for group_id in 0..<3 {
    assert_true(
      observation_accepts(
        observation,
        observation_header(group_id.to_uint64()),
        observation_data_frames(),
      ),
    )
  }
  assert_eq(observation.count, 15)
  assert_eq(observation.lengths.length(), 15)
}

///|
test "accepts END_OF_TRACK object datagrams without counting them" {
  let observation = DataSubgroupObservation::new()
  assert_true(
    observation_notices_accept(
      observation,
      [
        observation_datagram_notice(
          1UL,
          observation_datagram(3UL, 0UL, EndOfTrack, false, b"", b""),
        ),
      ],
      1UL,
    ),
  )
  assert_true(
    observation_notices_accept(
      observation,
      [
        observation_datagram_notice(
          1UL,
          observation_datagram(2UL, 5UL, EndOfTrack, false, b"", b""),
        ),
      ],
      1UL,
    ),
  )
  assert_eq(observation.count, 0)
  assert_true(observation.lengths.is_empty())
}

///|
test "rejects malformed END_OF_TRACK object datagrams" {
  let observation = DataSubgroupObservation::new()
  let malformed = [
    observation_datagram(3UL, 0UL, EndOfTrack, true, b"", b""),
    observation_datagram(3UL, 0UL, EndOfTrack, false, b"x", b""),
    observation_datagram(3UL, 0UL, EndOfTrack, false, b"", b"p"),
    observation_datagram(2UL, 4UL, EndOfTrack, false, b"", b""),
    observation_datagram(2UL, 0UL, EndOfTrack, false, b"", b""),
    observation_datagram(1UL, 99UL, EndOfTrack, false, b"", b""),
  ]
  for datagram in malformed {
    assert_false(
      observation_notices_accept(
        observation,
        [observation_datagram_notice(1UL, datagram)],
        1UL,
      ),
    )
  }
  assert_eq(observation.count, 0)
  assert_true(observation.lengths.is_empty())
}

///|
test "rejects non-END_OF_TRACK object datagrams" {
  let observation = DataSubgroupObservation::new()
  assert_false(
    observation_notices_accept(
      observation,
      [
        observation_datagram_notice(
          1UL,
          observation_datagram(
            0UL,
            0UL,
            Normal,
            false,
            interop_data_payload(64),
            b"",
          ),
        ),
      ],
      1UL,
    ),
  )
  assert_false(
    observation_notices_accept(
      observation,
      [
        observation_datagram_notice(
          1UL,
          observation_datagram(3UL, 0UL, EndOfGroup, false, b"", b""),
        ),
      ],
      1UL,
    ),
  )
  assert_eq(observation.count, 0)
  assert_true(observation.lengths.is_empty())
}

///|
test "exempts END_OF_TRACK-only streams from header checks" {
  let observation = DataSubgroupObservation::new()
  assert_true(
    observation_accepts(
      observation,
      {
        ..observation_header(2UL),
        subgroup_id_mode: Explicit(9UL),
        publisher_priority: Some(7),
      },
      [observation_frame(5UL, EndOfTrack, b"", b"")],
    ),
  )
  assert_eq(observation.count, 0)
  assert_true(observation.lengths.is_empty())

  let after_group = DataSubgroupObservation::new()
  assert_true(
    observation_accepts(
      after_group,
      {
        ..observation_header(3UL),
        subgroup_id_mode: Explicit(9UL),
        publisher_priority: Some(7),
      },
      [observation_frame(0UL, EndOfTrack, b"", b"")],
    ),
  )
  assert_eq(after_group.count, 0)
  assert_true(after_group.lengths.is_empty())
}

///|
test "still validates headers when a stream carries data and END_OF_TRACK" {
  let frames = observation_data_frames()
  frames.push(observation_frame(5UL, EndOfTrack, b"", b""))
  assert_false(
    observation_accepts(
      DataSubgroupObservation::new(),
      { ..observation_header(2UL), subgroup_id_mode: Explicit(9UL), },
      frames,
    ),
  )
  assert_false(
    observation_accepts(
      DataSubgroupObservation::new(),
      { ..observation_header(2UL), publisher_priority: Some(7), },
      frames,
    ),
  )
  let group = DataSubgroupObservation::new()
  assert_true(observation_accepts(group, observation_header(2UL), frames))
  assert_eq(group.count, 5)
}
