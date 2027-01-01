///|
/// Result of scanning a frame without decoding its fields. `total_length` is
/// the full frame size; `header_validation_length` is the prefix that can be
/// validated as soon as it is available (the frame header plus any
/// length-prefixed properties that must be validated before the payload).
#derive(Debug, Eq)
pub(all) struct FrameExtent {
  header_validation_length : Int32
  total_length : Int32
}

///|
/// Scans one Subgroup frame using the same header and payload parsers as
/// `SubgroupDecoder`, so the scanner and decoder agree on framing acceptance
/// and rejection. `Incomplete` carries the minimum total input length needed to
/// make progress.
pub fn scan_subgroup_frame_view(
  input : BytesView,
  has_properties : Bool,
) -> DecodeResult[FrameExtent] {
  let header = match parse_subgroup_frame_header(input, has_properties) {
    Complete(value, _) => value
    Incomplete(needed) => return Incomplete(needed)
    Invalid(error) => return Invalid(error)
  }
  match parse_subgroup_frame_payload(input, header) {
    Complete(payload, _) =>
      Complete(
        {
          header_validation_length: payload.header_validation_length,
          total_length: payload.total_length,
        },
        payload.total_length,
      )
    Incomplete(needed) => Incomplete(needed)
    Invalid(error) => Invalid(error)
  }
}

///|
/// Scans one FETCH data frame using the same header and payload parsers as
/// `FetchDataDecoder`, so the scanner and decoder agree on framing acceptance
/// and rejection. `Incomplete` carries the minimum total input length needed to
/// make progress.
pub fn scan_fetch_data_frame_view(
  input : BytesView,
) -> DecodeResult[FrameExtent] {
  let header = match parse_fetch_data_frame_header(input) {
    Complete(value, _) => value
    Incomplete(needed) => return Incomplete(needed)
    Invalid(error) => return Invalid(error)
  }
  match parse_fetch_data_frame_payload(input, header) {
    Complete(payload, _) =>
      Complete(
        {
          header_validation_length: payload.header_validation_length,
          total_length: payload.total_length,
        },
        payload.total_length,
      )
    Incomplete(needed) => Incomplete(needed)
    Invalid(error) => Invalid(error)
  }
}
