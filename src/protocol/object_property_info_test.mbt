///|
test "object property summary extracts immutable properties and prior gaps" {
  let empty = @protocol.validate_object_property_values(b"", 0UL, 0UL).unwrap()
  assert_eq(empty.immutable_properties(), None)
  assert_eq(empty.prior_group_id_gap(), None)
  assert_eq(empty.prior_object_id_gap(), None)
  let nested = property_varint_entry(0x02UL, 5UL) +
    property_varint_delta(0x30UL - 0x02UL, 1UL)
  let properties = immutable_entry(nested) +
    property_varint_delta(0x3cUL - 0x0bUL, 2UL) +
    property_varint_delta(0x3eUL - 0x3cUL, 3UL)
  let info = @protocol.validate_object_property_values(properties, 2UL, 3UL).unwrap()
  assert_eq(info.immutable_properties(), Some(nested))
  assert_eq(info.prior_group_id_gap(), Some(2UL))
  assert_eq(info.prior_object_id_gap(), Some(3UL))
  let nested_gaps = property_varint_entry(0x3cUL, 4UL) +
    property_varint_delta(0x3eUL - 0x3cUL, 5UL)
  let in_immutable = immutable_entry(nested_gaps)
  let info = @protocol.validate_object_property_values(in_immutable, 4UL, 5UL).unwrap()
  assert_eq(info.immutable_properties(), Some(nested_gaps))
  assert_eq(info.prior_group_id_gap(), Some(4UL))
  assert_eq(info.prior_object_id_gap(), Some(5UL))
  let info = @protocol.validate_object_property_values(
    immutable_entry(b""),
    0UL,
    0UL,
  ).unwrap()
  assert_eq(info.immutable_properties(), Some(b""))
}

///|
test "object property summary rejects mandatory kinds with precedence and offsets" {
  let mandatory = property_varint_entry(0x4000UL, 1UL)
  match @protocol.validate_object_property_values(mandatory, 0UL, 0UL) {
    Err(error) => {
      assert_eq(error.cause(), InvalidTrackProperties)
      assert_eq(error.field, ObjectPropertiesField)
      assert_eq(error.offset, 0)
    }
    Ok(_) => fail("expected mandatory property rejection")
  }
  let gap_duplicate_then_mandatory = property_varint_entry(0x3cUL, 1UL) +
    property_varint_delta(0UL, 2UL) +
    property_varint_delta(0x4000UL - 0x3cUL, 1UL)
  match
    @protocol.validate_object_property_values(
      gap_duplicate_then_mandatory, 1UL, 0UL,
    ) {
    Err(error) => {
      assert_eq(error.cause(), InvalidTrackProperties)
      assert_eq(error.offset, 0)
    }
    Ok(_) => fail("expected mandatory property rejection")
  }
  let nested = mandatory + b"\x02"
  let properties = immutable_entry(nested)
  let header = @protocol.encode_vi64(@protocol.property_immutable_properties) +
    @protocol.encode_vi64(nested.length().to_uint64())
  match @protocol.validate_object_property_values(properties, 0UL, 0UL) {
    Err(error) => {
      assert_eq(error.cause(), InvalidTrackProperties)
      assert_eq(error.offset, header.length() + mandatory.length())
    }
    Ok(_) => fail("expected structural error before mandatory rejection")
  }
}

///|
test "object property summary reports gap shape and bound errors in order" {
  let nested_gap = property_varint_entry(0x3cUL, 2UL)
  let duplicate_prefix = immutable_entry(nested_gap) +
    @protocol.encode_vi64(0x3cUL - 0x0bUL)
  let duplicate = duplicate_prefix + @protocol.encode_vi64(2UL)
  match @protocol.validate_object_property_values(duplicate, 2UL, 0UL) {
    Err(error) => {
      assert_eq(error.cause(), MalformedPriorGroupIdGap)
      assert_eq(error.offset, duplicate_prefix.length())
    }
    Ok(_) => fail("expected duplicate prior group gap rejection")
  }
  let both_duplicate = property_varint_entry(0x3cUL, 1UL) +
    property_varint_delta(0UL, 2UL) +
    property_varint_delta(0x3eUL - 0x3cUL, 1UL) +
    property_varint_delta(0UL, 2UL)
  match @protocol.validate_object_property_values(both_duplicate, 10UL, 10UL) {
    Err(error) => assert_eq(error.cause(), MalformedPriorGroupIdGap)
    Ok(_) => fail("expected group gap error before object gap error")
  }
  let object_duplicate_after_group_bound = property_varint_entry(0x3cUL, 5UL) +
    property_varint_delta(0x3eUL - 0x3cUL, 1UL) +
    property_varint_delta(0UL, 2UL)
  match
    @protocol.validate_object_property_values(
      object_duplicate_after_group_bound, 1UL, 10UL,
    ) {
    Err(error) => assert_eq(error.cause(), MalformedPriorObjectIdGap)
    Ok(_) => fail("expected object gap error before group gap bound error")
  }
  let both_bounds = property_varint_entry(0x3cUL, 5UL) +
    property_varint_delta(0x3eUL - 0x3cUL, 5UL)
  match @protocol.validate_object_property_values(both_bounds, 1UL, 1UL) {
    Err(error) => {
      assert_eq(error.cause(), MalformedPriorGroupIdGap)
      assert_eq(error.offset, @protocol.encode_vi64(0x3cUL).length())
    }
    Ok(_) => fail("expected group gap bound rejection")
  }
  let object_bound = property_varint_entry(0x3eUL, 5UL)
  match @protocol.validate_object_property_values(object_bound, 0UL, 1UL) {
    Err(error) => {
      assert_eq(error.cause(), MalformedPriorObjectIdGap)
      assert_eq(error.offset, @protocol.encode_vi64(0x3eUL).length())
    }
    Ok(_) => fail("expected object gap bound rejection")
  }
  let gap_entries = property_varint_entry(0x3cUL, 1UL) +
    property_varint_delta(0UL, 2UL)
  let nested = gap_entries + b"\x02"
  let properties = immutable_entry(nested)
  let header = @protocol.encode_vi64(@protocol.property_immutable_properties) +
    @protocol.encode_vi64(nested.length().to_uint64())
  match @protocol.validate_object_property_values(properties, 1UL, 0UL) {
    Err(error) => {
      assert_eq(error.cause(), InvalidTrackProperties)
      assert_eq(error.offset, header.length() + gap_entries.length())
    }
    Ok(_) => fail("expected structural error before gap error")
  }
}

///|
test "object property decode errors wrap offsets by the properties start" {
  let properties = property_varint_entry(0x3cUL, 2UL)
  let datagram_wire = b"\x0d\x01\x01" +
    @protocol.encode_vi64(properties.length().to_uint64()) +
    properties +
    b"payload"
  let datagram_start = 3 +
    @protocol.encode_vi64(properties.length().to_uint64()).length()
  match @protocol.decode_datagram(datagram_wire) {
    Invalid(error) => {
      assert_eq(error.cause(), MalformedPriorGroupIdGap)
      assert_eq(error.field, ObjectPropertiesField)
      assert_eq(
        error.offset,
        datagram_start + @protocol.encode_vi64(0x3cUL).length(),
      )
    }
    _ => fail("expected malformed datagram")
  }
  let header = @protocol.SubgroupHeader::{
    track_alias: 1UL,
    group_id: 1UL,
    subgroup_id_mode: Zero,
    publisher_priority: None,
    end_of_group: false,
    first_object: true,
    has_properties: true,
  }
  let subgroup_properties = property_varint_entry(0x3cUL, 2UL)
  let subgroup_wire = @protocol.encode_vi64(0UL) +
    @protocol.encode_vi64(subgroup_properties.length().to_uint64()) +
    subgroup_properties +
    @protocol.encode_vi64(1UL) +
    b"x"
  let subgroup_start = @protocol.encode_vi64(0UL).length() +
    @protocol.encode_vi64(subgroup_properties.length().to_uint64()).length()
  match @protocol.SubgroupDecoder::new(header).decode_next(subgroup_wire) {
    Invalid(error) => {
      assert_eq(error.cause(), MalformedPriorGroupIdGap)
      assert_eq(error.field, ObjectPropertiesField)
      assert_eq(error.offset, subgroup_start + 1)
    }
    _ => fail("expected malformed subgroup frame")
  }
  let fetch_properties = property_varint_entry(0x3eUL, 2UL)
  let fetch_wire = b"\x3c\x01\x01\x03" +
    @protocol.encode_vi64(fetch_properties.length().to_uint64()) +
    fetch_properties +
    b"\x01x"
  let fetch_start = 4 +
    @protocol.encode_vi64(fetch_properties.length().to_uint64()).length()
  match @protocol.FetchDataDecoder::new(Ascending).decode_next(fetch_wire) {
    Invalid(error) => {
      assert_eq(error.cause(), MalformedPriorObjectIdGap)
      assert_eq(error.field, ObjectPropertiesField)
      assert_eq(error.offset, fetch_start + 1)
    }
    _ => fail("expected malformed fetch object")
  }
}
