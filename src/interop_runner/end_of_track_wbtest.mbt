///|
fn eot_stream_frame(
  object_id : UInt64,
  status : @protocol.ObjectStatus,
  payload : Bytes,
  properties : Bytes,
) -> @protocol.SubgroupFrame {
  { object_id, status, properties, payload, }
}

///|
fn eot_stream_accepts(
  frames : Array[@protocol.SubgroupFrame],
  index : Int32,
  group_id : UInt64,
  final_group : UInt64,
  final_object : UInt64,
) -> Bool {
  try {
    ignore(
      stream_frame_is_end_of_track(
        frames, index, group_id, final_group, final_object,
      ),
    )
    true
  } catch {
    _ => false
  }
}

///|
fn eot_datagram(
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
fn eot_datagram_accepts(
  datagram : @protocol.ObjectDatagram,
  final_group : UInt64,
  final_object : UInt64,
) -> Bool {
  try {
    ignore(datagram_is_end_of_track(datagram, final_group, final_object))
    true
  } catch {
    _ => false
  }
}

///|
test "END_OF_TRACK location must be strictly after the final expected object" {
  assert_false(end_of_track_location_is_after(2UL, 4UL, 2UL, 4UL))
  assert_false(end_of_track_location_is_after(1UL, 100UL, 2UL, 4UL))
  assert_true(end_of_track_location_is_after(2UL, 5UL, 2UL, 4UL))
  assert_true(end_of_track_location_is_after(3UL, 0UL, 2UL, 4UL))
  assert_false(end_of_track_location_is_after(5UL, 4UL, 5UL, 4UL))
  assert_true(end_of_track_location_is_after(5UL, 5UL, 5UL, 4UL))
  assert_true(end_of_track_location_is_after(6UL, 0UL, 5UL, 4UL))
  assert_false(end_of_track_location_is_after(4UL, 9UL, 5UL, 4UL))
}

///|
test "stream END_OF_TRACK is accepted only as a trailing frame after the final location" {
  assert_true(
    eot_stream_accepts(
      [eot_stream_frame(5UL, EndOfTrack, b"", b"")],
      0,
      2UL,
      2UL,
      4UL,
    ),
  )
  assert_true(
    eot_stream_accepts(
      [eot_stream_frame(0UL, EndOfTrack, b"", b"")],
      0,
      3UL,
      2UL,
      4UL,
    ),
  )
  let with_data : Array[@protocol.SubgroupFrame] = [
    eot_stream_frame(0UL, Normal, b"data", b""),
    eot_stream_frame(5UL, EndOfTrack, b"", b""),
  ]
  assert_true(eot_stream_accepts(with_data, 1, 2UL, 2UL, 4UL))
}

///|
test "stream END_OF_TRACK rejects malformed placement and content" {
  let non_final : Array[@protocol.SubgroupFrame] = [
    eot_stream_frame(5UL, EndOfTrack, b"", b""),
    eot_stream_frame(6UL, EndOfTrack, b"", b""),
  ]
  assert_false(eot_stream_accepts(non_final, 0, 2UL, 2UL, 4UL))
  assert_false(
    eot_stream_accepts(
      [eot_stream_frame(4UL, EndOfTrack, b"", b"")],
      0,
      2UL,
      2UL,
      4UL,
    ),
  )
  assert_false(
    eot_stream_accepts(
      [eot_stream_frame(0UL, EndOfTrack, b"", b"")],
      0,
      2UL,
      2UL,
      4UL,
    ),
  )
  assert_false(
    eot_stream_accepts(
      [eot_stream_frame(100UL, EndOfTrack, b"", b"")],
      0,
      1UL,
      2UL,
      4UL,
    ),
  )
  assert_false(
    eot_stream_accepts(
      [eot_stream_frame(5UL, EndOfTrack, b"x", b"")],
      0,
      2UL,
      2UL,
      4UL,
    ),
  )
  assert_false(
    eot_stream_accepts(
      [eot_stream_frame(5UL, EndOfTrack, b"", b"p")],
      0,
      2UL,
      2UL,
      4UL,
    ),
  )
}

///|
test "stream non-END_OF_TRACK frames are not treated as END_OF_TRACK" {
  let normal : Array[@protocol.SubgroupFrame] = [
    eot_stream_frame(0UL, Normal, b"data", b""),
  ]
  assert_false(stream_frame_is_end_of_track(normal, 0, 2UL, 2UL, 4UL))
  let end_of_group : Array[@protocol.SubgroupFrame] = [
    eot_stream_frame(0UL, EndOfGroup, b"", b""),
  ]
  assert_false(stream_frame_is_end_of_track(end_of_group, 0, 2UL, 2UL, 4UL))
}

///|
test "datagram END_OF_TRACK is accepted only after the final location" {
  assert_true(
    eot_datagram_accepts(
      eot_datagram(2UL, 5UL, EndOfTrack, false, b"", b""),
      2UL,
      4UL,
    ),
  )
  assert_true(
    eot_datagram_accepts(
      eot_datagram(3UL, 0UL, EndOfTrack, false, b"", b""),
      2UL,
      4UL,
    ),
  )
  assert_true(
    eot_datagram_accepts(
      eot_datagram(5UL, 5UL, EndOfTrack, false, b"", b""),
      5UL,
      4UL,
    ),
  )
}

///|
test "datagram END_OF_TRACK rejects malformed placement and content" {
  assert_false(
    eot_datagram_accepts(
      eot_datagram(3UL, 0UL, EndOfTrack, true, b"", b""),
      2UL,
      4UL,
    ),
  )
  assert_false(
    eot_datagram_accepts(
      eot_datagram(3UL, 0UL, EndOfTrack, false, b"x", b""),
      2UL,
      4UL,
    ),
  )
  assert_false(
    eot_datagram_accepts(
      eot_datagram(3UL, 0UL, EndOfTrack, false, b"", b"p"),
      2UL,
      4UL,
    ),
  )
  assert_false(
    eot_datagram_accepts(
      eot_datagram(2UL, 4UL, EndOfTrack, false, b"", b""),
      2UL,
      4UL,
    ),
  )
  assert_false(
    eot_datagram_accepts(
      eot_datagram(2UL, 0UL, EndOfTrack, false, b"", b""),
      2UL,
      4UL,
    ),
  )
  assert_false(
    eot_datagram_accepts(
      eot_datagram(1UL, 99UL, EndOfTrack, false, b"", b""),
      2UL,
      4UL,
    ),
  )
}

///|
test "datagram non-END_OF_TRACK frames are not treated as END_OF_TRACK" {
  assert_false(
    datagram_is_end_of_track(
      eot_datagram(0UL, 0UL, Normal, false, b"data", b""),
      2UL,
      4UL,
    ),
  )
  assert_false(
    datagram_is_end_of_track(
      eot_datagram(0UL, 0UL, EndOfGroup, false, b"", b""),
      2UL,
      4UL,
    ),
  )
}
