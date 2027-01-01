///|
/// Deprecated: use `request_error_internal_error` instead. Removed in 0.16.0.
#deprecated("Use request_error_internal_error instead; removed in 0.16.0.")
#warnings("-missing_doc")
pub let request_error_internal : UInt64 = request_error_internal_error

///|
/// Deprecated: use `FetchLocation` instead. Removed in 0.16.0.
#deprecated("Use FetchLocation instead; removed in 0.16.0.")
#warnings("-missing_doc")
pub type FetchPoint = FetchLocation

///|
/// Deprecated: use `range_filter_spec_invalid` instead. Removed in 0.16.0.
#deprecated("Use range_filter_spec_invalid instead; removed in 0.16.0.")
#warnings("-missing_doc")
pub fn range_filters_invalid_spec(
  clauses : FixedArray[FilterClauseSpec],
  spans : FixedArray[FilterSpan],
  max_ranges : Int32,
) -> Bool {
  range_filter_spec_invalid(clauses, spans, max_ranges)
}
