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
