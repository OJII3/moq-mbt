///|
test "range filter removal form rejects property_type and ranges" {
  let removing_ok : Array[@protocol.MessageParameter] = [
    {
      kind: 0x26UL,
      value: RangeFilter({ set_id: None, property_type: None, ranges: [], }),
    },
  ]
  assert_false(range_filters_invalid(removing_ok, 10UL))
  let removing_bad_property : Array[@protocol.MessageParameter] = [
    {
      kind: 0x26UL,
      value: RangeFilter({ set_id: None, property_type: Some(2UL), ranges: [], }),
    },
  ]
  assert_true(range_filters_invalid(removing_bad_property, 10UL))
  let removing_bad_range : Array[@protocol.MessageParameter] = [
    {
      kind: 0x26UL,
      value: RangeFilter({
        set_id: None,
        property_type: None,
        ranges: [{ start: 1UL, end: Some(2UL), }],
      }),
    },
  ]
  assert_true(range_filters_invalid(removing_bad_range, 10UL))
}

///|
test "property_values_match handles duplicate, blob-only, and malformed lists" {
  let spans = fixed_filter_spans([{ start: 10UL, end: Some(20UL), }])
  let duplicate = @protocol.encode_vi64(0x02UL) +
    @protocol.encode_vi64(5UL) +
    @protocol.encode_vi64(0UL) +
    @protocol.encode_vi64(15UL)
  assert_true(property_values_match(duplicate, 0x02UL, spans))
  assert_false(
    property_values_match(
      @protocol.encode_vi64(0x03UL) + @protocol.encode_vi64(1UL) + b"x",
      0x03UL,
      spans,
    ),
  )
  assert_false(property_values_match(b"\x02", 0x02UL, spans))
}
