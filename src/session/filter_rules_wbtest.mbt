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
