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

///|
fn boundary_property_blob(blob_length : Int32) -> Bytes {
  @protocol.encode_vi64(3UL) +
  @protocol.encode_vi64(blob_length.to_uint64()) +
  Bytes::make(blob_length, 0x5a)
}

///|
test "subgroup frame encoders preserve wire bytes across varint boundaries" {
  let headers : Array[@protocol.SubgroupHeader] = [
    {
      track_alias: 0,
      group_id: 0,
      subgroup_id_mode: Zero,
      publisher_priority: None,
      end_of_group: false,
      first_object: false,
      has_properties: false,
    },
    {
      track_alias: 127,
      group_id: 128,
      subgroup_id_mode: FirstObject,
      publisher_priority: Some(0),
      end_of_group: true,
      first_object: true,
      has_properties: true,
    },
    {
      track_alias: 16384,
      group_id: 16383,
      subgroup_id_mode: Explicit(2097152),
      publisher_priority: Some(255),
      end_of_group: true,
      first_object: false,
      has_properties: true,
    },
  ]
  let object_ids : Array[UInt64] = [
    0UL, 1UL, 127UL, 128UL, 16383UL, 16384UL, 2097151UL, 2097152UL,
  ]
  for header in headers {
    for object_id in object_ids {
      for payload in [b"", b"x"] {
        let statuses_to_check : Array[@protocol.ObjectStatus] = if payload.length() ==
          0 {
          [Normal, EndOfGroup, EndOfTrack]
        } else {
          [Normal]
        }
        for status in statuses_to_check {
          let properties = if header.has_properties && status == Normal {
            b"\x02\x2a"
          } else {
            b""
          }
          let frame = @protocol.SubgroupFrame::{
            object_id,
            status,
            properties,
            payload,
          }
          let frame_wire = @protocol.encode_subgroup_frame(header, None, frame).unwrap()
          let object_header = @protocol.encode_subgroup_object_header(
            header,
            None,
            {
              object_id,
              status,
              properties,
              payload_length: payload.length().to_uint64(),
            },
          ).unwrap()
          assert_eq(frame_wire, object_header + payload)
          assert_eq(
            @protocol.subgroup_frame_encoded_size(header, None, frame).unwrap(),
            frame_wire.length(),
          )
          assert_eq(
            @protocol.SubgroupEncoder::new(header).encode(frame),
            Ok(frame_wire),
          )
          assert_eq(
            @protocol.encode_subgroup_stream(header, [frame]).unwrap(),
            @protocol.encode_subgroup_header(header) + frame_wire,
          )
          assert_eq(
            @protocol.SubgroupDecoder::new(header).decode_next(frame_wire),
            Complete(frame, frame_wire.length()),
          )
        }
      }
    }
  }
}

///|
test "subgroup stream encoding preserves payloads across varint boundaries" {
  let header = encoder_header(true)
  let frames : Array[@protocol.SubgroupFrame] = [
    { object_id: 0UL, status: Normal, properties: b"", payload: b"", },
    {
      object_id: 1UL,
      status: Normal,
      properties: boundary_property_blob(0),
      payload: b"a",
    },
    {
      object_id: 128UL,
      status: Normal,
      properties: boundary_property_blob(125),
      payload: Bytes::make(127, 0x11),
    },
    {
      object_id: 257UL,
      status: Normal,
      properties: boundary_property_blob(126),
      payload: Bytes::make(128, 0x22),
    },
    {
      object_id: 16640UL,
      status: Normal,
      properties: boundary_property_blob(16380),
      payload: Bytes::make(16383, 0x33),
    },
    {
      object_id: 33025UL,
      status: Normal,
      properties: boundary_property_blob(16381),
      payload: Bytes::make(16384, 0x44),
    },
    { object_id: 33026UL, status: EndOfTrack, properties: b"", payload: b"", },
  ]
  let stream = @protocol.encode_subgroup_stream(header, frames).unwrap()
  let mut expected = @protocol.encode_subgroup_header(header)
  let mut previous : UInt64? = None
  for frame in frames {
    let frame_wire = @protocol.encode_subgroup_frame(header, previous, frame).unwrap()
    assert_eq(
      @protocol.subgroup_frame_encoded_size(header, previous, frame).unwrap(),
      frame_wire.length(),
    )
    expected += frame_wire
    previous = Some(frame.object_id)
  }
  assert_eq(stream, expected)
  let encoder = @protocol.SubgroupEncoder::new(header)
  let mut encoded_with_encoder = @protocol.encode_subgroup_header(header)
  for frame in frames {
    encoded_with_encoder += encoder.encode(frame).unwrap()
  }
  assert_eq(encoded_with_encoder, stream)
  let (decoded_header, header_length) = match
    @protocol.decode_subgroup_header(stream) {
    Complete(value, consumed) => (value, consumed)
    _ => fail("expected a complete subgroup header")
  }
  assert_eq(decoded_header, header)
  let decoder = @protocol.SubgroupDecoder::new(decoded_header)
  let mut offset = header_length
  for frame in frames {
    match decoder.decode_next(stream[offset:].to_owned()) {
      Complete(decoded, consumed) => {
        assert_eq(decoded, frame)
        offset += consumed
      }
      _ => fail("expected a complete subgroup object")
    }
  }
  assert_eq(offset, stream.length())
}

///|
test "subgroup stream encoding keeps frame error precedence and fields" {
  let header = encoder_header(true)
  let valid = @protocol.SubgroupFrame::{
    object_id: 1UL,
    status: Normal,
    properties: b"",
    payload: b"ok",
  }
  let duplicate = @protocol.SubgroupFrame::{
    object_id: 1UL,
    status: Normal,
    properties: b"",
    payload: b"dup",
  }
  let duplicate_error = @protocol.encode_subgroup_frame(
    header,
    Some(1UL),
    duplicate,
  )
  assert_encode_cause(duplicate_error, InvalidSubgroup)
  assert_eq(
    @protocol.encode_subgroup_stream(header, [valid, duplicate]),
    duplicate_error,
  )
  let bad_status = @protocol.SubgroupFrame::{
    object_id: 1UL,
    status: EndOfGroup,
    properties: boundary_property_blob(0),
    payload: b"",
  }
  let status_error = @protocol.encode_subgroup_frame(header, None, bad_status)
  assert_encode_cause(status_error, InvalidSubgroup)
  assert_eq(
    @protocol.encode_subgroup_stream(header, [bad_status]),
    status_error,
  )
}
