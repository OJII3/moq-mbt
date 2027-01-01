///|
fn group_order_property(value : UInt64) -> Bytes {
  @protocol.encode_vi64(@protocol.track_property_default_publisher_group_order) +
  @protocol.encode_vi64(value)
}

///|
fn mutate_last_byte(bytes : Bytes, value : Byte) -> Bytes {
  let array = bytes.to_array()
  array[array.length() - 1] = value
  Bytes::from_array(array)
}

///|
test "DEFAULT_PUBLISHER_GROUP_ORDER accepts only Ascending and Descending" {
  assert_eq(@protocol.default_publisher_group_order(b""), Ok(None))
  assert_eq(
    @protocol.default_publisher_group_order(group_order_property(1UL)),
    Ok(Some(Ascending)),
  )
  assert_eq(
    @protocol.default_publisher_group_order(group_order_property(2UL)),
    Ok(Some(Descending)),
  )
  assert_decode_result_cause(
    @protocol.default_publisher_group_order(group_order_property(0UL)),
    InvalidTrackProperties,
  )
  assert_decode_result_cause(
    @protocol.default_publisher_group_order(group_order_property(3UL)),
    InvalidTrackProperties,
  )
}

///|
test "effective_group_order prefers explicit GROUP_ORDER over track property" {
  let descending_property = group_order_property(2UL)
  assert_eq(
    @protocol.effective_group_order([], descending_property),
    Ok(Descending),
  )
  assert_eq(
    @protocol.effective_group_order(
      [GroupOrder(Ascending)],
      descending_property,
    ),
    Ok(Ascending),
  )
  assert_eq(
    @protocol.effective_group_order(
      [GroupOrder(Descending)],
      group_order_property(1UL),
    ),
    Ok(Descending),
  )
  assert_eq(@protocol.effective_group_order([], b""), Ok(Ascending))
}

///|
test "invalid DEFAULT_PUBLISHER_GROUP_ORDER is rejected when decoding track properties" {
  let valid_publish = @protocol.encode_publish({
    request_id: 2UL,
    track: { namespace_fields: [b"demo"], name: b"video", },
    track_alias: 1UL,
    parameters: [],
    properties: group_order_property(1UL),
  }).unwrap()
  let invalid_publish = mutate_last_byte(valid_publish, b'\x03')
  assert_decode_cause(
    @protocol.decode_control(invalid_publish),
    InvalidTrackPropertyValue,
  )
  let valid_subscribe_ok = @protocol.encode_subscribe_ok({
    track_alias: 1UL,
    parameters: [],
    properties: group_order_property(1UL),
  }).unwrap()
  assert_decode_cause(
    @protocol.decode_control(mutate_last_byte(valid_subscribe_ok, b'\x03')),
    InvalidTrackPropertyValue,
  )
  let valid_fetch_ok = @protocol.encode_fetch_ok({
    end_of_track: 0,
    end_location: { group: 1UL, object: 0UL, },
    parameters: [],
    track_properties: group_order_property(1UL),
  }).unwrap()
  assert_decode_cause(
    @protocol.decode_control(mutate_last_byte(valid_fetch_ok, b'\x03')),
    InvalidTrackPropertyValue,
  )
}

///|
test "invalid DEFAULT_PUBLISHER_GROUP_ORDER is rejected when encoding track properties" {
  let invalid = group_order_property(3UL)
  assert_encode_cause(
    @protocol.encode_publish({
      request_id: 2UL,
      track: { namespace_fields: [b"demo"], name: b"video", },
      track_alias: 1UL,
      parameters: [],
      properties: invalid,
    }),
    InvalidTrackPropertyValue,
  )
  assert_encode_cause(
    @protocol.encode_subscribe_ok({
      track_alias: 1UL,
      parameters: [],
      properties: invalid,
    }),
    InvalidTrackPropertyValue,
  )
  assert_encode_cause(
    @protocol.encode_fetch_ok({
      end_of_track: 0,
      end_location: { group: 1UL, object: 0UL, },
      parameters: [],
      track_properties: invalid,
    }),
    InvalidTrackPropertyValue,
  )
}

///|
test "default_publisher_group_order reports the offending value offset" {
  let kind_length = @protocol.encode_vi64(
    @protocol.track_property_default_publisher_group_order,
  ).length()
  match @protocol.default_publisher_group_order(group_order_property(3UL)) {
    Err(error) => {
      assert_eq(error.cause(), InvalidTrackProperties)
      assert_eq(error.field, ObjectPropertiesField)
      assert_eq(error.offset, kind_length)
    }
    _ => fail("expected an invalid group order error")
  }
}

///|
test "default_publisher_priority returns 128 when absent and rejects invalid values" {
  assert_eq(@protocol.default_priority, 128)
  assert_eq(@protocol.default_publisher_priority(b""), Ok(128))
  let priority_property = fn(value : UInt64) {
    @protocol.encode_vi64(@protocol.track_property_default_publisher_priority) +
    @protocol.encode_vi64(value)
  }
  assert_eq(
    @protocol.default_publisher_priority(priority_property(64UL)),
    Ok(64),
  )
  assert_decode_result_cause(
    @protocol.default_publisher_priority(priority_property(256UL)),
    InvalidTrackProperties,
  )
  assert_decode_result_cause(
    @protocol.default_publisher_priority(b"\x02"),
    InvalidTrackProperties,
  )
  assert_encode_cause(
    @protocol.encode_publish({
      request_id: 2UL,
      track: { namespace_fields: [b"demo"], name: b"video", },
      track_alias: 1UL,
      parameters: [],
      properties: priority_property(256UL),
    }),
    InvalidTrackPropertyValue,
  )
}
