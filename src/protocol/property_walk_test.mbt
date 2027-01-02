///|
test "property walk reports value offsets across mutable and immutable entries" {
  let outer_prefix = property_varint_entry(0x02UL, 10UL)
  let nested = property_varint_entry(0x0eUL, 20UL)
  let properties = outer_prefix + immutable_entry_after(0x02UL, nested)
  assert_eq(@protocol.immutable_properties(properties), Ok(Some(nested)))
  let bad_nested = property_varint_entry(0x22UL, 3UL)
  let bad_properties = outer_prefix + immutable_entry_after(0x02UL, bad_nested)
  let nested_start = outer_prefix.length() +
    @protocol.encode_vi64(0x0bUL).length() +
    @protocol.encode_vi64(bad_nested.length().to_uint64()).length()
  match @protocol.default_publisher_group_order(bad_properties) {
    Err(error) => {
      assert_eq(error.cause(), InvalidTrackProperties)
      assert_eq(error.field, ObjectPropertiesField)
      assert_eq(
        error.offset,
        nested_start + @protocol.encode_vi64(0x22UL).length(),
      )
    }
    _ => fail("expected invalid group order")
  }
}

///|
test "property walk reports nested and duplicate immutable entry offsets" {
  let outer_prefix = property_varint_entry(0x02UL, 1UL)
  let nested_immutable = property_blob_entry(0x0bUL, b"")
  let outer = outer_prefix + immutable_entry_after(0x02UL, nested_immutable)
  let nested_start = outer_prefix.length() +
    @protocol.encode_vi64(0x0bUL).length() +
    @protocol.encode_vi64(nested_immutable.length().to_uint64()).length()
  match @protocol.immutable_properties(outer) {
    Err(error) => {
      assert_eq(error.cause(), NestedImmutableProperties)
      assert_eq(error.field, ObjectPropertiesField)
      assert_eq(error.offset, nested_start)
    }
    _ => fail("expected nested immutable properties error")
  }
  let first = immutable_entry(b"")
  let duplicate = first + immutable_entry_after(0x0bUL, b"")
  match @protocol.immutable_properties(duplicate) {
    Err(error) => {
      assert_eq(error.cause(), DuplicateImmutableProperties)
      assert_eq(error.field, ObjectPropertiesField)
      assert_eq(error.offset, first.length())
    }
    _ => fail("expected duplicate immutable properties error")
  }
}

///|
test "property walk reports malformed entry offsets" {
  let prefix = property_varint_entry(0x02UL, 10UL)
  let truncated = prefix + @protocol.encode_vi64(0x02UL)
  match @protocol.immutable_properties(truncated) {
    Err(error) => {
      assert_eq(error.cause(), InvalidTrackProperties)
      assert_eq(error.field, ObjectPropertiesField)
      assert_eq(error.offset, prefix.length())
    }
    _ => fail("expected malformed property list error")
  }
  let overflow = prefix + @protocol.encode_vi64(0xffffffffffffffffUL)
  match @protocol.immutable_properties(overflow) {
    Err(error) => {
      assert_eq(error.cause(), InvalidTrackProperties)
      assert_eq(error.offset, prefix.length())
    }
    _ => fail("expected overflowing property kind error")
  }
}
