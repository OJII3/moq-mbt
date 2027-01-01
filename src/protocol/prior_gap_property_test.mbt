///|
test "prior gap properties are extracted from mutable and immutable lists" {
  assert_eq(@protocol.prior_group_id_gap(b""), Ok(None))
  assert_eq(@protocol.prior_object_id_gap(b""), Ok(None))
  assert_eq(
    @protocol.prior_group_id_gap(property_varint_entry(0x3cUL, 2UL)),
    Ok(Some(2UL)),
  )
  assert_eq(
    @protocol.prior_object_id_gap(property_varint_entry(0x3eUL, 3UL)),
    Ok(Some(3UL)),
  )
  assert_eq(
    @protocol.prior_group_id_gap(
      immutable_entry(property_varint_entry(0x3cUL, 4UL)),
    ),
    Ok(Some(4UL)),
  )
  assert_eq(
    @protocol.prior_object_id_gap(
      immutable_entry(property_varint_entry(0x3eUL, 5UL)),
    ),
    Ok(Some(5UL)),
  )
}

///|
test "prior gap properties reject duplicates, wrong types, and malformed lists" {
  let duplicate = property_varint_entry(0x3cUL, 2UL) +
    property_varint_delta(0UL, 3UL)
  assert_decode_result_cause(
    @protocol.prior_group_id_gap(duplicate),
    MalformedPriorGroupIdGap,
  )
  let mutable_and_immutable = immutable_entry(
      property_varint_entry(0x3cUL, 2UL),
    ) +
    property_varint_delta(0x3cUL - 0x0bUL, 2UL)
  assert_decode_result_cause(
    @protocol.prior_group_id_gap(mutable_and_immutable),
    MalformedPriorGroupIdGap,
  )
  assert_decode_result_cause(
    @protocol.prior_group_id_gap(b"\x3c\x02\x00"),
    InvalidTrackProperties,
  )
  assert_decode_result_cause(
    @protocol.prior_object_id_gap(
      property_varint_entry(0x3eUL, 1UL) + property_varint_delta(0UL, 2UL),
    ),
    MalformedPriorObjectIdGap,
  )
  assert_decode_result_cause(
    @protocol.prior_group_id_gap(b"\x02"),
    InvalidTrackProperties,
  )
}

///|
test "validate_prior_gap_values enforces gap bounds" {
  assert_eq(
    @protocol.validate_prior_gap_values(
      property_varint_entry(0x3cUL, 2UL),
      2UL,
      0UL,
    ),
    Ok(()),
  )
  assert_decode_result_cause(
    @protocol.validate_prior_gap_values(
      property_varint_entry(0x3cUL, 3UL),
      2UL,
      0UL,
    ),
    MalformedPriorGroupIdGap,
  )
  assert_eq(
    @protocol.validate_prior_gap_values(
      property_varint_entry(0x3eUL, 2UL),
      0UL,
      2UL,
    ),
    Ok(()),
  )
  assert_decode_result_cause(
    @protocol.validate_prior_gap_values(
      property_varint_entry(0x3eUL, 2UL),
      0UL,
      1UL,
    ),
    MalformedPriorObjectIdGap,
  )
}

///|
test "datagram rejects prior gaps larger than the group or object ID" {
  let group_gap = property_varint_entry(0x3cUL, 2UL)
  let datagram = @protocol.ObjectDatagram::{
    track_alias: 1UL,
    group_id: 1UL,
    object_id: 0UL,
    publisher_priority: None,
    end_of_group: false,
    properties: group_gap,
    status: Normal,
    payload: b"payload",
  }
  assert_encode_cause(
    @protocol.encode_object_datagram(datagram),
    MalformedPriorGroupIdGap,
  )
  let wire = b"\x0d\x01\x01" +
    @protocol.encode_vi64(group_gap.length().to_uint64()) +
    group_gap +
    b"payload"
  match @protocol.decode_datagram(wire) {
    Invalid(error) => {
      assert_eq(error.cause(), MalformedPriorGroupIdGap)
      assert_eq(error.field, ObjectPropertiesField)
    }
    _ => fail("expected malformed datagram")
  }
  let object_gap = property_varint_entry(0x3eUL, 2UL)
  let immutable_gap = immutable_entry(property_varint_entry(0x3eUL, 2UL))
  let bad_object = @protocol.ObjectDatagram::{
    track_alias: 1UL,
    group_id: 1UL,
    object_id: 1UL,
    publisher_priority: None,
    end_of_group: false,
    properties: immutable_gap,
    status: Normal,
    payload: b"payload",
  }
  assert_encode_cause(
    @protocol.encode_object_datagram(bad_object),
    MalformedPriorObjectIdGap,
  )
  assert_encode_cause(
    @protocol.encode_object_datagram({ ..bad_object, properties: object_gap, }),
    MalformedPriorObjectIdGap,
  )
}

///|
test "subgroup rejects prior gaps larger than the group or object ID" {
  let header = @protocol.SubgroupHeader::{
    track_alias: 1UL,
    group_id: 1UL,
    subgroup_id_mode: Zero,
    publisher_priority: None,
    end_of_group: false,
    first_object: true,
    has_properties: true,
  }
  let properties = property_varint_entry(0x3cUL, 2UL)
  let frame = @protocol.SubgroupFrame::{
    object_id: 0UL,
    status: Normal,
    properties,
    payload: b"x",
  }
  assert_encode_cause(
    @protocol.encode_subgroup_frame(header, None, frame),
    MalformedPriorGroupIdGap,
  )
  let wire = @protocol.encode_vi64(0UL) +
    @protocol.encode_vi64(properties.length().to_uint64()) +
    properties +
    @protocol.encode_vi64(1UL) +
    b"x"
  match @protocol.SubgroupDecoder::new(header).decode_next(wire) {
    Invalid(error) => {
      assert_eq(error.cause(), MalformedPriorGroupIdGap)
      assert_eq(error.field, ObjectPropertiesField)
    }
    _ => fail("expected malformed subgroup frame")
  }
}

///|
test "fetch object rejects prior gaps larger than the group or object ID" {
  let properties = property_varint_entry(0x3eUL, 2UL)
  let object = @protocol.FetchObject::{
    group_id: 1,
    subgroup_id: Some(0),
    object_id: 1,
    publisher_priority: 3,
    datagram_forwarding: false,
    properties,
    payload: b"x",
  }
  assert_encode_cause(
    @protocol.FetchDataEncoder::new(Ascending).encode(FetchDataObject(object)),
    MalformedPriorObjectIdGap,
  )
  let wire = b"\x3c\x01\x01\x03" +
    @protocol.encode_vi64(properties.length().to_uint64()) +
    properties +
    b"\x01x"
  match @protocol.FetchDataDecoder::new(Ascending).decode_next(wire) {
    Invalid(error) => {
      assert_eq(error.cause(), MalformedPriorObjectIdGap)
      assert_eq(error.field, ObjectPropertiesField)
    }
    _ => fail("expected malformed fetch object")
  }
}

///|
test "prior gap properties are rejected in track properties" {
  assert_decode_result_cause(
    @protocol.validate_track_properties(property_varint_entry(0x3cUL, 1UL)),
    MalformedPriorGroupIdGap,
  )
  assert_decode_result_cause(
    @protocol.validate_track_properties(
      immutable_entry(property_varint_entry(0x3eUL, 1UL)),
    ),
    MalformedPriorObjectIdGap,
  )
  let properties = property_varint_entry(0x3cUL, 1UL)
  assert_encode_cause(
    @protocol.encode_publish({
      request_id: 2UL,
      track: { namespace_fields: [b"demo"], name: b"video", },
      track_alias: 1UL,
      parameters: [],
      properties,
    }),
    MalformedPriorGroupIdGap,
  )
  let payload = @protocol.encode_vi64(2UL) +
    @protocol.encode_vi64(1UL) +
    @protocol.encode_vi64(4UL) +
    b"demo" +
    @protocol.encode_vi64(5UL) +
    b"video" +
    @protocol.encode_vi64(1UL) +
    @protocol.encode_vi64(0UL) +
    properties
  assert_decode_cause(
    @protocol.decode_control(test_control_frame(0x1dUL, payload)),
    MalformedPriorGroupIdGap,
  )
}

///|
test "track properties reject prior gap values with the actual offset and cause" {
  let blob = @protocol.encode_vi64(0x3cUL) + @protocol.encode_vi64(2UL) + b"xy"
  match @protocol.validate_track_properties(blob) {
    Err(error) => {
      assert_eq(error.cause(), MalformedPriorGroupIdGap)
      assert_eq(error.field, ObjectPropertiesField)
      assert_eq(error.offset, 1)
    }
    Ok(_) => fail("expected malformed prior group gap")
  }
  let varint = property_varint_entry(0x3eUL, 1UL)
  match @protocol.validate_track_properties(varint) {
    Err(error) => {
      assert_eq(error.cause(), MalformedPriorObjectIdGap)
      assert_eq(error.field, ObjectPropertiesField)
      assert_eq(error.offset, 1)
    }
    Ok(_) => fail("expected malformed prior object gap")
  }
}
