///|
/// Draft 22 §11.1.1: END_OF_TRACK marks a Location with no Objects at or after
/// it, so it is only valid strictly after the last expected Location; the
/// moq-interop-runner data-plane rules exclude non-Normal status Objects from
/// data-object counts.
fn end_of_track_location_is_after(
  group_id : UInt64,
  object_id : UInt64,
  final_group : UInt64,
  final_object : UInt64,
) -> Bool {
  group_id > final_group ||
  (group_id == final_group && object_id > final_object)
}

///|
#warnings("-missing_doc")
pub fn stream_frame_is_end_of_track(
  frames : Array[@protocol.SubgroupFrame],
  index : Int32,
  group_id : UInt64,
  final_group : UInt64,
  final_object : UInt64,
) -> Bool raise {
  let frame = frames[index]
  if frame.status != EndOfTrack {
    return false
  }
  guard index + 1 == frames.length() else {
    fail("END_OF_TRACK was not the final object on its stream")
  }
  guard end_of_track_location_is_after(
    group_id,
    frame.object_id,
    final_group,
    final_object,
  ) else {
    fail("END_OF_TRACK was placed at or before the final expected object")
  }
  guard frame.payload.is_empty() && frame.properties.is_empty() else {
    fail("END_OF_TRACK carried a payload or properties")
  }
  true
}

///|
#warnings("-missing_doc")
pub fn datagram_is_end_of_track(
  datagram : @protocol.ObjectDatagram,
  final_group : UInt64,
  final_object : UInt64,
) -> Bool raise {
  if datagram.status != EndOfTrack {
    return false
  }
  guard !datagram.end_of_group else {
    fail("END_OF_TRACK datagram unexpectedly set end_of_group")
  }
  guard datagram.payload.is_empty() && datagram.properties.is_empty() else {
    fail("END_OF_TRACK datagram carried a payload or properties")
  }
  guard end_of_track_location_is_after(
    datagram.group_id,
    datagram.object_id,
    final_group,
    final_object,
  ) else {
    fail(
      "END_OF_TRACK datagram was placed at or before the final expected object",
    )
  }
  true
}
