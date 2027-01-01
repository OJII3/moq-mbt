///|
fn filter_span(start : UInt64, end : UInt64?) -> @protocol.FilterSpan {
  { start, end, }
}

///|
fn filter_clause(
  kind : UInt64,
  range_count : Int32,
  property_type~ : UInt64? = None,
  set_id~ : UInt64? = Some(1UL),
  is_range_filter~ : Bool = true,
) -> @protocol.FilterClauseSpec {
  { kind, is_range_filter, set_id, property_type, range_start: 0, range_count, }
}

///|
test "Range Filter validation covers clause, duplicate, and budget rules" {
  let valid_spans = FixedArray::from_array([
    filter_span(1UL, Some(2UL)),
    filter_span(4UL, None),
  ])
  let valid = FixedArray::from_array([filter_clause(0x26UL, 2)])
  assert_false(@protocol.range_filter_spec_invalid(valid, valid_spans, 2))
  assert_true(@protocol.range_filter_spec_invalid(valid, valid_spans, 1))

  // Unknown kind is not a Range Filter kind.
  assert_true(
    @protocol.range_filter_spec_invalid(
      FixedArray::from_array([filter_clause(0x24UL, 2)]),
      valid_spans,
      2,
    ),
  )
  assert_false(@protocol.range_filter_kind_valid(0x24UL))
  assert_true(@protocol.range_filter_kind_valid(0x25UL))
  assert_true(@protocol.range_filter_kind_valid(0x29UL))

  assert_true(
    @protocol.range_filter_spec_invalid(
      FixedArray::from_array([filter_clause(0x26UL, 0, is_range_filter=false)]),
      FixedArray::from_array([]),
      10,
    ),
  )
  assert_true(
    @protocol.range_filter_spec_invalid(
      FixedArray::from_array([
        filter_clause(0x26UL, 0, set_id=None, property_type=Some(2UL)),
      ]),
      FixedArray::from_array([]),
      10,
    ),
  )
  assert_false(
    @protocol.range_filter_spec_invalid(
      FixedArray::from_array([filter_clause(0x26UL, 0, set_id=None)]),
      FixedArray::from_array([]),
      10,
    ),
  )

  assert_true(
    @protocol.range_filter_spec_invalid(
      FixedArray::from_array([filter_clause(0x28UL, 2, property_type=None)]),
      valid_spans,
      10,
    ),
  )
  assert_true(
    @protocol.range_filter_spec_invalid(
      FixedArray::from_array([filter_clause(0x28UL, 2, property_type=Some(3UL))]),
      valid_spans,
      10,
    ),
  )
  assert_false(
    @protocol.range_filter_spec_invalid(
      FixedArray::from_array([filter_clause(0x28UL, 2, property_type=Some(4UL))]),
      valid_spans,
      10,
    ),
  )
  assert_true(
    @protocol.range_filter_spec_invalid(
      FixedArray::from_array([filter_clause(0x25UL, 2, property_type=Some(4UL))]),
      valid_spans,
      10,
    ),
  )

  assert_true(
    @protocol.range_filter_spec_invalid(
      FixedArray::from_array([filter_clause(0x26UL, 1)]),
      FixedArray::from_array([filter_span(5UL, Some(4UL))]),
      10,
    ),
  )
  assert_true(
    @protocol.range_filter_spec_invalid(
      FixedArray::from_array([filter_clause(0x27UL, 1)]),
      FixedArray::from_array([filter_span(0UL, Some(256UL))]),
      10,
    ),
  )
  assert_false(
    @protocol.range_filter_spec_invalid(
      FixedArray::from_array([filter_clause(0x27UL, 1)]),
      FixedArray::from_array([filter_span(0UL, Some(255UL))]),
      10,
    ),
  )

  let duplicate = FixedArray::from_array([
    filter_clause(0x28UL, 0, property_type=Some(4UL)),
    filter_clause(0x28UL, 0, property_type=Some(4UL)),
  ])
  assert_true(
    @protocol.range_filter_spec_invalid(
      duplicate,
      FixedArray::from_array([]),
      10,
    ),
  )
  let different_set = FixedArray::from_array([
    filter_clause(0x26UL, 0),
    filter_clause(0x26UL, 0, set_id=Some(2UL)),
  ])
  assert_false(
    @protocol.range_filter_spec_invalid(
      different_set,
      FixedArray::from_array([]),
      10,
    ),
  )
}

///|
test "Range Filter value matching is inclusive, unbounded, and order-independent" {
  let spans = FixedArray::from_array([
    filter_span(10UL, Some(20UL)),
    filter_span(1UL, Some(3UL)),
    filter_span(50UL, None),
  ])
  assert_false(@protocol.value_in_filter_spans(0UL, spans))
  assert_true(@protocol.value_in_filter_spans(1UL, spans))
  assert_true(@protocol.value_in_filter_spans(3UL, spans))
  assert_false(@protocol.value_in_filter_spans(4UL, spans))
  assert_true(@protocol.value_in_filter_spans(10UL, spans))
  assert_true(@protocol.value_in_filter_spans(20UL, spans))
  assert_true(@protocol.value_in_filter_spans(0xffffffffffffffffUL, spans))

  assert_false(@protocol.optional_value_in_filter_spans(None, spans))
  assert_true(@protocol.optional_value_in_filter_spans(Some(2UL), spans))
  assert_eq(@protocol.selected_publisher_priority(Some(7UL), 128UL), 7UL)
  assert_eq(@protocol.selected_publisher_priority(None, 128UL), 128UL)
}
