///|
/// Deprecated: use `Vi64Width::from_encoded` instead. Removed in 0.16.0.
#deprecated("Use Vi64Width::from_encoded instead; removed in 0.16.0.")
#warnings("-missing_doc")
pub fn encoded_width_of(value : UInt64) -> Vi64Width {
  Vi64Width::from_encoded(value)
}

///|
/// Deprecated: use `Vi64Width::from_decoded` instead. Removed in 0.16.0.
#deprecated("Use Vi64Width::from_decoded instead; removed in 0.16.0.")
#warnings("-missing_doc")
pub fn decoded_width_of(first : Int32) -> Vi64Width {
  Vi64Width::from_decoded(first)
}
