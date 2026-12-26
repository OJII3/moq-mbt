///|
/// Deprecated compatibility wrappers for the Range Filter and fetch-range
/// predicates that became package-private. They will be removed in the minor
/// release after the one that announces their deprecation; inside `moq_core`
/// call the private `_impl` helpers instead.
#deprecated("Internal validation helper; use range_filters_invalid_spec, value_in_filter_spans, fetch_location_in_range, or fetch_location_not_after.")
pub fn filter_property_type_even(value : UInt64) -> Bool {
  filter_property_type_even_impl(value)
}

///|
#deprecated("Internal validation helper; use range_filters_invalid_spec instead.")
pub fn filter_span_end_before_start(span : FilterSpan) -> Bool {
  filter_span_end_before_start_impl(span)
}

///|
#deprecated("Internal validation helper; use range_filters_invalid_spec instead.")
pub fn filter_priority_span_invalid(span : FilterSpan) -> Bool {
  filter_priority_span_invalid_impl(span)
}

///|
#deprecated("Internal validation helper; use range_filters_invalid_spec instead.")
pub fn filter_clause_spans_invalid(
  spans : FixedArray[FilterSpan],
  c : FilterClauseSpec,
) -> Bool {
  filter_clause_spans_invalid_impl(spans, c)
}

///|
#deprecated("Internal validation helper; use range_filters_invalid_spec instead.")
pub fn filter_clause_local_invalid(
  spans : FixedArray[FilterSpan],
  c : FilterClauseSpec,
) -> Bool {
  filter_clause_local_invalid_impl(spans, c)
}

///|
#deprecated("Internal validation helper; use range_filters_invalid_spec instead.")
pub fn filter_clause_same_key(
  a : FilterClauseSpec,
  b : FilterClauseSpec,
) -> Bool {
  filter_clause_same_key_impl(a, b)
}

///|
#deprecated("Internal validation helper; use range_filters_invalid_spec instead.")
pub fn filter_clauses_have_any_invalid(
  clauses : FixedArray[FilterClauseSpec],
  spans : FixedArray[FilterSpan],
) -> Bool {
  filter_clauses_have_any_invalid_impl(clauses, spans)
}

///|
#deprecated("Internal validation helper; use range_filters_invalid_spec instead.")
pub fn filter_clauses_have_duplicate(
  clauses : FixedArray[FilterClauseSpec],
) -> Bool {
  filter_clauses_have_duplicate_impl(clauses)
}

///|
#deprecated("Internal matching helper; use value_in_filter_spans instead.")
pub fn filter_span_match(value : UInt64, span : FilterSpan) -> Bool {
  filter_span_match_impl(value, span)
}

///|
#deprecated("Internal matching helper; use value_in_filter_spans or optional_value_in_filter_spans instead.")
pub fn property_values_match_spans(
  values : FixedArray[UInt64]?,
  spans : FixedArray[FilterSpan],
) -> Bool {
  property_values_match_spans_impl(values, spans)
}

///|
#deprecated("Internal matching helper; use value_in_filter_spans instead.")
pub fn clauses_match(matches : FixedArray[Bool]) -> Bool {
  clauses_match_impl(matches)
}

///|
#deprecated("Internal matching helper; use value_in_filter_spans instead.")
pub fn any_set_matches(matches : FixedArray[Bool]) -> Bool {
  any_set_matches_impl(matches)
}

///|
#deprecated("Internal fetch-range helper; use exclusive_end_point and fetch_range_invalid instead.")
pub fn next_object_point(p : FetchPoint) -> FetchPoint? {
  next_object_point_impl(p)
}

///|
#deprecated("Internal fetch-range helper; use fetch_location_in_range instead.")
pub fn fetch_location_before(
  location : FetchPoint,
  end_point : FetchPoint,
) -> Bool {
  fetch_location_before_impl(location, end_point)
}

///|
#deprecated("Internal fetch-range helper; use fetch_location_in_range instead.")
pub fn fetch_location_after_start(
  location : FetchPoint,
  start : FetchPoint,
) -> Bool {
  fetch_location_after_start_impl(location, start)
}
