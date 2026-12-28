///|
fn encoder_header(has_properties : Bool) -> @protocol.SubgroupHeader {
  {
    track_alias: 1UL,
    group_id: 2UL,
    subgroup_id_mode: Zero,
    publisher_priority: None,
    end_of_group: false,
    first_object: true,
    has_properties,
  }
}

///|
test "SubgroupEncoder carries delta state across frames" {
  let header = encoder_header(true)
  let encoder = @protocol.SubgroupEncoder::new(header)
  assert_eq(encoder.previous_object_id(), None)
  let first = @protocol.SubgroupFrame::{
    object_id: 5UL,
    status: Normal,
    properties: b"\x02\x0a",
    payload: b"one",
  }
  let second = @protocol.SubgroupFrame::{
    object_id: 9UL,
    status: Normal,
    properties: b"",
    payload: b"two",
  }
  assert_eq(
    encoder.encode(first),
    @protocol.encode_subgroup_frame(header, None, first),
  )
  assert_eq(encoder.previous_object_id(), Some(5UL))
  assert_eq(
    encoder.encode(second),
    @protocol.encode_subgroup_frame(header, Some(5UL), second),
  )
  assert_eq(encoder.previous_object_id(), Some(9UL))
  assert_encode_cause(encoder.encode(second), InvalidSubgroup)
  assert_eq(encoder.previous_object_id(), Some(9UL))
}

///|
test "SubgroupEncoder::encoded_size does not advance the encoder" {
  let header = encoder_header(false)
  let encoder = @protocol.SubgroupEncoder::new(header)
  let frame = @protocol.SubgroupFrame::{
    object_id: 3UL,
    status: Normal,
    properties: b"",
    payload: b"abc",
  }
  let size = encoder.encoded_size(frame).unwrap()
  assert_eq(size, encoder.encode(frame).unwrap().length())
}

///|
test "zero-payload object headers preserve EndOfGroup and EndOfTrack" {
  let header = encoder_header(false)
  for status in [@protocol.EndOfGroup, EndOfTrack] {
    let frame = @protocol.SubgroupFrame::{
      object_id: 4UL,
      status,
      properties: b"",
      payload: b"",
    }
    let object_header = @protocol.SubgroupObjectHeader::{
      object_id: 4UL,
      status,
      properties: b"",
      payload_length: 0UL,
    }
    let prefix = @protocol.encode_subgroup_object_header(
      header,
      None,
      object_header,
    ).unwrap()
    assert_eq(
      prefix,
      @protocol.encode_subgroup_frame(header, None, frame).unwrap(),
    )
    let decoder = @protocol.SubgroupDecoder::new(header)
    assert_eq(decoder.decode_next(prefix), Complete(frame, prefix.length()))
  }
}

///|
test "SubgroupEncoder::encode_object_header streams with status" {
  let header = encoder_header(false)
  let encoder = @protocol.SubgroupEncoder::new(header)
  let object_header = @protocol.SubgroupObjectHeader::{
    object_id: 1UL,
    status: EndOfGroup,
    properties: b"",
    payload_length: 0UL,
  }
  let bytes = encoder.encode_object_header(object_header).unwrap()
  assert_eq(
    bytes,
    @protocol.encode_subgroup_frame(header, None, {
      object_id: 1UL,
      status: EndOfGroup,
      properties: b"",
      payload: b"",
    }).unwrap(),
  )
  assert_eq(encoder.previous_object_id(), Some(1UL))
}
