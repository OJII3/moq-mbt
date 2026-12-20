///|
fn filter_span(start : UInt64, end : UInt64?) -> @moq_core.FilterSpan {
  { start, end, }
}

///|
fn filter_clause(
  kind : UInt64,
  range_count : Int32,
  property_type~ : UInt64? = None,
  set_id~ : UInt64? = Some(1UL),
  is_range_filter~ : Bool = true,
) -> @moq_core.FilterClauseSpec {
  { kind, is_range_filter, set_id, property_type, range_start: 0, range_count, }
}

///|
test "Range Filter validation covers clause, duplicate, and budget rules" {
  let valid_spans = FixedArray::from_array([
    filter_span(1UL, Some(2UL)),
    filter_span(4UL, None),
  ])
  let valid = FixedArray::from_array([filter_clause(0x26UL, 2)])
  assert_false(@moq_core.range_filters_invalid_spec(valid, valid_spans, 2))
  assert_true(@moq_core.range_filters_invalid_spec(valid, valid_spans, 1))

  // (a) kind/value normalization and (b) removal form must be fully empty.
  assert_true(
    @moq_core.filter_clause_local_invalid(valid_spans, filter_clause(0x24UL, 2)),
  )
  assert_true(
    @moq_core.filter_clause_local_invalid(
      valid_spans,
      filter_clause(0x26UL, 0, is_range_filter=false),
    ),
  )
  assert_true(
    @moq_core.filter_clause_local_invalid(
      FixedArray::from_array([]),
      filter_clause(0x26UL, 0, set_id=None, property_type=Some(2UL)),
    ),
  )
  assert_false(
    @moq_core.filter_clause_local_invalid(
      FixedArray::from_array([]),
      filter_clause(0x26UL, 0, set_id=None),
    ),
  )

  // (c) 0x28/0x29 need an even property_type; other kinds forbid one.
  assert_true(
    @moq_core.filter_clause_local_invalid(
      valid_spans,
      filter_clause(0x28UL, 2, property_type=None),
    ),
  )
  assert_true(
    @moq_core.filter_clause_local_invalid(
      valid_spans,
      filter_clause(0x28UL, 2, property_type=Some(3UL)),
    ),
  )
  assert_false(
    @moq_core.filter_clause_local_invalid(
      valid_spans,
      filter_clause(0x28UL, 2, property_type=Some(4UL)),
    ),
  )
  assert_true(
    @moq_core.filter_clause_local_invalid(
      valid_spans,
      filter_clause(0x25UL, 2, property_type=Some(4UL)),
    ),
  )

  // (e) end < start and (f) priority ranges above 255.
  assert_true(
    @moq_core.filter_clause_local_invalid(
      FixedArray::from_array([filter_span(5UL, Some(4UL))]),
      filter_clause(0x26UL, 1),
    ),
  )
  assert_true(
    @moq_core.filter_clause_local_invalid(
      FixedArray::from_array([filter_span(0UL, Some(256UL))]),
      filter_clause(0x27UL, 1),
    ),
  )
  assert_false(
    @moq_core.filter_clause_local_invalid(
      FixedArray::from_array([filter_span(0UL, Some(255UL))]),
      filter_clause(0x27UL, 1),
    ),
  )

  // (d) duplicate (kind, set_id, property_type) keys.
  let duplicate = FixedArray::from_array([
    filter_clause(0x28UL, 0, property_type=Some(4UL)),
    filter_clause(0x28UL, 0, property_type=Some(4UL)),
  ])
  assert_true(
    @moq_core.range_filters_invalid_spec(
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
    @moq_core.range_filters_invalid_spec(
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
  assert_false(@moq_core.value_in_filter_spans(0UL, spans))
  assert_true(@moq_core.value_in_filter_spans(1UL, spans))
  assert_true(@moq_core.value_in_filter_spans(3UL, spans))
  assert_false(@moq_core.value_in_filter_spans(4UL, spans))
  assert_true(@moq_core.value_in_filter_spans(10UL, spans))
  assert_true(@moq_core.value_in_filter_spans(20UL, spans))
  assert_true(@moq_core.value_in_filter_spans(0xffffffffffffffffUL, spans))

  assert_false(@moq_core.optional_value_in_filter_spans(None, spans))
  assert_true(@moq_core.optional_value_in_filter_spans(Some(2UL), spans))

  let values = FixedArray::from_array([4UL, 11UL, 25UL])
  assert_true(@moq_core.property_values_match_spans(Some(values), spans))
  assert_false(
    @moq_core.property_values_match_spans(
      Some(FixedArray::from_array([4UL, 25UL])),
      spans,
    ),
  )
  assert_false(@moq_core.property_values_match_spans(None, spans))
}

///|
test "Range Filter set AND/OR selection" {
  assert_true(@moq_core.clauses_match(FixedArray::from_array([true, true])))
  assert_false(@moq_core.clauses_match(FixedArray::from_array([true, false])))
  assert_true(@moq_core.clauses_match(FixedArray::from_array([])))
  assert_true(@moq_core.any_set_matches(FixedArray::from_array([false, true])))
  assert_false(@moq_core.any_set_matches(FixedArray::from_array([false])))
}
