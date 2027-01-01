///|
fn property_varint_delta(delta : UInt64, value : UInt64) -> Bytes {
  @protocol.encode_vi64(delta) + @protocol.encode_vi64(value)
}

///|
fn property_varint_entry(kind : UInt64, value : UInt64) -> Bytes {
  property_varint_delta(kind, value)
}

///|
fn property_blob_entry(kind : UInt64, value : Bytes) -> Bytes {
  @protocol.encode_vi64(kind) +
  @protocol.encode_vi64(value.length().to_uint64()) +
  value
}

///|
test "supported track property kinds are the shared protocol set" {
  assert_eq(@protocol.supported_track_property_kinds, [
    0x02UL, 0x04UL, 0x06UL, 0x0bUL, 0x0eUL, 0x22UL, 0x30UL,
  ])
  assert_true(@protocol.is_supported_track_property(0x02UL))
  assert_true(@protocol.is_supported_track_property(0x0bUL))
  assert_true(@protocol.is_supported_track_property(0x22UL))
  assert_true(@protocol.is_supported_track_property(0x30UL))
  assert_false(@protocol.is_supported_track_property(0x4000UL))
  assert_false(@protocol.is_supported_track_property(0x03UL))
}

///|
test "unknown_mandatory_track_property finds unsupported mandatory kinds" {
  assert_eq(
    @protocol.unknown_mandatory_track_property(
      property_varint_entry(0x02UL, 100UL),
    ),
    Ok(None),
  )
  assert_eq(
    @protocol.unknown_mandatory_track_property(
      property_varint_entry(0x22UL, 1UL) +
      property_varint_delta(0x30UL - 0x22UL, 1UL),
    ),
    Ok(None),
  )
  assert_eq(
    @protocol.unknown_mandatory_track_property(
      property_varint_entry(0x8000UL, 1UL),
    ),
    Ok(None),
  )
  assert_eq(
    @protocol.unknown_mandatory_track_property(
      property_varint_entry(0x02UL, 100UL) +
      property_varint_delta(0x4000UL - 0x02UL, 1UL),
    ),
    Ok(Some(0x4000UL)),
  )
  assert_eq(
    @protocol.unknown_mandatory_track_property(
      property_blob_entry(0x7fffUL, b"x"),
    ),
    Ok(Some(0x7fffUL)),
  )
  assert_decode_result_cause(
    @protocol.unknown_mandatory_track_property(b"\xc0\x40"),
    InvalidTrackProperties,
  )
}

///|
test "has_mandatory_object_property flags mandatory kinds in object properties" {
  assert_eq(@protocol.has_mandatory_object_property(b""), Ok(false))
  assert_eq(
    @protocol.has_mandatory_object_property(property_varint_entry(0x02UL, 5UL)),
    Ok(false),
  )
  assert_eq(
    @protocol.has_mandatory_object_property(
      property_varint_entry(0x4000UL, 5UL),
    ),
    Ok(true),
  )
  assert_eq(
    @protocol.has_mandatory_object_property(property_blob_entry(0x7fffUL, b"x")),
    Ok(true),
  )
  assert_decode_result_cause(
    @protocol.has_mandatory_object_property(b"\x02"),
    InvalidTrackProperties,
  )
}

///|
test "object datagram rejects mandatory track property kinds" {
  let properties = property_varint_entry(0x4000UL, 1UL)
  let datagram = @protocol.ObjectDatagram::{
    track_alias: 1UL,
    group_id: 2UL,
    object_id: 0UL,
    publisher_priority: None,
    end_of_group: false,
    properties,
    status: Normal,
    payload: b"payload",
  }
  assert_encode_cause(
    @protocol.encode_object_datagram(datagram),
    InvalidTrackProperties,
  )
  let wire = b"\x0d\x01\x02" +
    @protocol.encode_vi64(properties.length().to_uint64()) +
    properties +
    b"payload"
  assert_decode_cause(@protocol.decode_datagram(wire), InvalidTrackProperties)
}

///|
test "FETCH object rejects mandatory track property kinds" {
  let properties = property_varint_entry(0x4000UL, 1UL)
  let object = @protocol.FetchObject::{
    group_id: 1,
    subgroup_id: Some(0),
    object_id: 2,
    publisher_priority: 3,
    datagram_forwarding: false,
    properties,
    payload: b"x",
  }
  assert_encode_cause(
    @protocol.FetchDataEncoder::new(Ascending).encode(FetchDataObject(object)),
    InvalidTrackProperties,
  )
  let wire = b"\x3c\x01\x02\x03" +
    @protocol.encode_vi64(properties.length().to_uint64()) +
    properties +
    b"\x01x"
  assert_decode_cause(
    @protocol.FetchDataDecoder::new(Ascending).decode_next(wire),
    InvalidTrackProperties,
  )
}

///|
test "subgroup object properties reject mandatory track property kinds" {
  let header = @protocol.SubgroupHeader::{
    track_alias: 1UL,
    group_id: 0UL,
    subgroup_id_mode: Zero,
    publisher_priority: None,
    end_of_group: false,
    first_object: true,
    has_properties: true,
  }
  let properties = property_varint_entry(0x4000UL, 1UL)
  let frame = @protocol.SubgroupFrame::{
    object_id: 0UL,
    status: Normal,
    properties,
    payload: b"x",
  }
  assert_encode_cause(
    @protocol.encode_subgroup_frame(header, None, frame),
    InvalidTrackProperties,
  )
  assert_encode_cause(
    @protocol.encode_subgroup_stream(header, [frame]),
    InvalidTrackProperties,
  )
  assert_encode_cause(
    @protocol.SubgroupEncoder::new(header).encode(frame),
    InvalidTrackProperties,
  )
  assert_encode_cause(
    @protocol.SubgroupEncoder::new(header).encode_object_header({
      object_id: 0UL,
      status: Normal,
      properties,
      payload_length: 1UL,
    }),
    InvalidTrackProperties,
  )
  let wire = @protocol.encode_vi64(0UL) +
    @protocol.encode_vi64(properties.length().to_uint64()) +
    properties +
    @protocol.encode_vi64(1UL) +
    b"x"
  assert_decode_cause(
    @protocol.SubgroupDecoder::new(header).decode_next(wire),
    InvalidTrackProperties,
  )
  let frame_header = @protocol.encode_vi64(0UL) +
    @protocol.encode_vi64(properties.length().to_uint64()) +
    properties +
    @protocol.encode_vi64(1UL)
  assert_decode_cause(
    @protocol.SubgroupDecoder::new(header).decode_next_with_payload(
      frame_header.exact_view(),
      b"x",
    ),
    InvalidTrackProperties,
  )
}
