///|
fn property_blob_delta(delta : UInt64, value : Bytes) -> Bytes {
  @protocol.encode_vi64(delta) +
  @protocol.encode_vi64(value.length().to_uint64()) +
  value
}

///|
fn immutable_entry(nested : Bytes) -> Bytes {
  property_blob_entry(@protocol.property_immutable_properties, nested)
}

///|
fn immutable_entry_after(previous : UInt64, nested : Bytes) -> Bytes {
  property_blob_delta(
    @protocol.property_immutable_properties - previous,
    nested,
  )
}

///|
fn test_control_frame(kind : UInt64, payload : Bytes) -> Bytes {
  let length = payload.length()
  @protocol.encode_vi64(kind) +
  Bytes::from_array([
    ((length >> 8) & 0xff).to_byte(),
    (length & 0xff).to_byte(),
  ]) +
  payload
}

///|
test "immutable properties are searched by property lookups" {
  let nested = property_varint_entry(0x0eUL, 64UL) +
    property_varint_delta(0x22UL - 0x0eUL, 2UL) +
    property_varint_delta(0x30UL - 0x22UL, 1UL)
  let properties = immutable_entry(nested)
  assert_eq(@protocol.immutable_properties(properties), Ok(Some(nested)))
  assert_eq(@protocol.default_publisher_priority(properties), Ok(64))
  assert_eq(
    @protocol.default_publisher_group_order(properties),
    Ok(Some(Descending)),
  )
  assert_eq(
    @protocol.find_track_property_varint(
      properties, @protocol.track_property_dynamic_groups,
    ),
    Ok(Some(1UL)),
  )
  assert_eq(
    @protocol.property_varint_values(
      properties, @protocol.track_property_default_publisher_priority,
    ),
    Ok([64UL]),
  )
  assert_eq(
    @protocol.property_varint_matches_spans(
      properties,
      @protocol.track_property_default_publisher_priority,
      [{ start: 64UL, end: Some(64UL), }],
    ),
    Ok(true),
  )
  assert_eq(
    @protocol.unknown_mandatory_track_property(
      immutable_entry(property_varint_entry(0x4000UL, 1UL)),
    ),
    Ok(Some(0x4000UL)),
  )
  assert_eq(
    @protocol.has_mandatory_object_property(
      immutable_entry(property_varint_entry(0x4000UL, 1UL)),
    ),
    Ok(true),
  )
}

///|
test "property lookups follow serialization order across mutable and immutable lists" {
  let mutable_first = property_varint_entry(0x02UL, 10UL) +
    immutable_entry_after(0x02UL, property_varint_entry(0x02UL, 20UL))
  assert_eq(
    @protocol.find_track_property_varint(
      mutable_first, @protocol.track_property_object_delivery_timeout,
    ),
    Ok(Some(10UL)),
  )
  assert_eq(
    @protocol.property_varint_values(
      mutable_first, @protocol.track_property_object_delivery_timeout,
    ),
    Ok([10UL, 20UL]),
  )
  let immutable_first = immutable_entry(property_varint_entry(0x0eUL, 20UL)) +
    property_varint_delta(0x0eUL - 0x0bUL, 10UL)
  assert_eq(
    @protocol.find_track_property_varint(
      immutable_first, @protocol.track_property_default_publisher_priority,
    ),
    Ok(Some(20UL)),
  )
  assert_eq(
    @protocol.property_varint_values(
      immutable_first, @protocol.track_property_default_publisher_priority,
    ),
    Ok([20UL, 10UL]),
  )
}

///|
test "nested immutable properties are rejected" {
  let nested_immutable = immutable_entry(
    property_blob_entry(@protocol.property_immutable_properties, b""),
  )
  match @protocol.immutable_properties(nested_immutable) {
    Err(error) => {
      assert_eq(error.cause(), NestedImmutableProperties)
      assert_eq(error.field, ObjectPropertiesField)
    }
    Ok(_) => fail("expected nested immutable properties error")
  }
  assert_decode_result_cause(
    @protocol.default_publisher_priority(nested_immutable),
    NestedImmutableProperties,
  )
  assert_decode_result_cause(
    @protocol.unknown_mandatory_track_property(nested_immutable),
    NestedImmutableProperties,
  )
  assert_decode_result_cause(
    @protocol.has_mandatory_object_property(nested_immutable),
    NestedImmutableProperties,
  )
  assert_decode_result_cause(
    @protocol.validate_track_properties(nested_immutable),
    NestedImmutableProperties,
  )
  let datagram = @protocol.ObjectDatagram::{
    track_alias: 1UL,
    group_id: 2UL,
    object_id: 0UL,
    publisher_priority: None,
    end_of_group: false,
    properties: nested_immutable,
    status: Normal,
    payload: b"payload",
  }
  assert_encode_cause(
    @protocol.encode_object_datagram(datagram),
    NestedImmutableProperties,
  )
  let wire = b"\x0d\x01\x02" +
    @protocol.encode_vi64(nested_immutable.length().to_uint64()) +
    nested_immutable +
    b"payload"
  match @protocol.decode_datagram(wire) {
    Invalid(error) => {
      assert_eq(error.cause(), NestedImmutableProperties)
      assert_eq(error.field, ObjectPropertiesField)
    }
    _ => fail("expected malformed datagram")
  }
}

///|
test "duplicate immutable properties are rejected" {
  let duplicate = immutable_entry(b"") + immutable_entry_after(0x0bUL, b"")
  match @protocol.immutable_properties(duplicate) {
    Err(error) => assert_eq(error.cause(), DuplicateImmutableProperties)
    Ok(_) => fail("expected duplicate immutable properties error")
  }
  assert_decode_result_cause(
    @protocol.validate_track_properties(duplicate),
    DuplicateImmutableProperties,
  )
}

///|
test "unparseable nested immutable list is rejected" {
  let malformed = immutable_entry(b"\x02")
  match @protocol.immutable_properties(malformed) {
    Err(error) => {
      assert_eq(error.cause(), InvalidTrackProperties)
      assert_eq(error.field, ObjectPropertiesField)
    }
    Ok(_) => fail("expected unparseable nested list error")
  }
  assert_decode_result_cause(
    @protocol.has_mandatory_object_property(malformed),
    InvalidTrackProperties,
  )
}

///|
test "empty immutable properties are accepted and raw bytes round trip" {
  assert_eq(@protocol.immutable_properties(b""), Ok(None))
  assert_eq(@protocol.immutable_properties(immutable_entry(b"")), Ok(Some(b"")))
  let nested = property_varint_entry(0x02UL, 5UL)
  let properties = immutable_entry(nested)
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
  let wire = @protocol.encode_object_datagram(datagram).unwrap()
  assert_eq(
    @protocol.decode_datagram(wire),
    Complete(Object(datagram), wire.length()),
  )
}

///|
test "immutable track properties reject nested immutable lists on the wire" {
  let nested = immutable_entry(
    property_blob_entry(@protocol.property_immutable_properties, b""),
  )
  assert_encode_cause(
    @protocol.encode_publish({
      request_id: 2UL,
      track: { namespace_fields: [b"demo"], name: b"video", },
      track_alias: 1UL,
      parameters: [],
      properties: nested,
    }),
    NestedImmutableProperties,
  )
  let payload = @protocol.encode_vi64(2UL) +
    @protocol.encode_vi64(1UL) +
    @protocol.encode_vi64(4UL) +
    b"demo" +
    @protocol.encode_vi64(5UL) +
    b"video" +
    @protocol.encode_vi64(1UL) +
    @protocol.encode_vi64(0UL) +
    nested
  assert_decode_cause(
    @protocol.decode_control(test_control_frame(0x1dUL, payload)),
    NestedImmutableProperties,
  )
}

///|
test "mandatory track property inside immutable object properties is malformed" {
  let properties = immutable_entry(property_varint_entry(0x4000UL, 1UL))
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
  match @protocol.decode_datagram(wire) {
    Invalid(error) => assert_eq(error.field, ObjectPropertiesField)
    _ => fail("expected malformed datagram")
  }
}
