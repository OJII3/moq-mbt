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
/// Scan one subgroup Object frame from a contiguous view.
///
/// `Incomplete` carries the minimum total input length needed to make progress.
pub fn scan_subgroup_frame_view(
  input : BytesView,
  has_properties : Bool,
) -> DecodeResult[FrameExtent] {
  guard read_vi64_view(input, 0, input.length()) is Some((_, delta_end)) else {
    return Incomplete(vi64_required(input, 0))
  }
  let mut offset = delta_end
  if has_properties {
    guard read_vi64_view(input, offset, input.length())
      is Some((properties_length, properties_start)) else {
      return Incomplete(vi64_required(input, offset))
    }
    offset = properties_start
    let available = input.length().to_uint64() - offset.to_uint64()
    if properties_length > available {
      return Incomplete(frame_end_offset(offset, properties_length))
    }
    offset += properties_length.to_int()
  }
  guard read_vi64_view(input, offset, input.length())
    is Some((payload_length, payload_start)) else {
    return Incomplete(vi64_required(input, offset))
  }
  if payload_length == 0UL {
    guard read_vi64_view(input, payload_start, input.length())
      is Some((_, total)) else {
      return Incomplete(vi64_required(input, payload_start))
    }
    Complete({ header_validation_length: total, total_length: total, }, total)
  } else {
    let total = frame_end_offset(payload_start, payload_length)
    Complete(
      { header_validation_length: payload_start, total_length: total, },
      total,
    )
  }
}

///|
/// Scan one FETCH data frame from a contiguous view.
///
/// `Incomplete` carries the minimum total input length needed to make progress.
pub fn scan_fetch_data_frame_view(
  input : BytesView,
) -> DecodeResult[FrameExtent] {
  guard read_vi64_view(input, 0, input.length()) is Some((flags, after_flags)) else {
    return Incomplete(vi64_required(input, 0))
  }
  let is_range_end = fetch_range_end_kind(flags) is Some(_)
  if (flags > fetch_flag_max_non_range_end && !is_range_end) ||
    (
      is_range_end &&
      (
        (flags & fetch_flag_group_delta) == 0UL ||
        (flags & fetch_flag_object_delta) == 0UL
      )
    ) {
    return Invalid(DecodeError::new(InvalidFetchObject, FetchDataFrameField, 0))
  }
  let has_group_delta = (flags & fetch_flag_group_delta) != 0UL
  let has_object_delta = (flags & fetch_flag_object_delta) != 0UL
  let subgroup_mode = flags & fetch_flag_subgroup_mode_mask
  let mut offset = after_flags
  if has_group_delta {
    guard read_vi64_view(input, offset, input.length()) is Some((_, next)) else {
      return Incomplete(vi64_required(input, offset))
    }
    offset = next
  }
  if !is_range_end &&
    (flags & fetch_flag_datagram_forwarding) == 0UL &&
    subgroup_mode == fetch_flag_subgroup_mode_explicit {
    guard read_vi64_view(input, offset, input.length()) is Some((_, next)) else {
      return Incomplete(vi64_required(input, offset))
    }
    offset = next
  }
  if has_object_delta {
    guard read_vi64_view(input, offset, input.length()) is Some((_, next)) else {
      return Incomplete(vi64_required(input, offset))
    }
    offset = next
  }
  if !is_range_end && (flags & fetch_flag_priority) != 0UL {
    if offset >= input.length() {
      return Incomplete(offset + 1)
    }
    offset += 1
  }
  if !is_range_end && (flags & fetch_flag_properties) != 0UL {
    guard read_vi64_view(input, offset, input.length())
      is Some((properties_length, properties_start)) else {
      return Incomplete(vi64_required(input, offset))
    }
    let available = input.length().to_uint64() - properties_start.to_uint64()
    if properties_length > available {
      return Incomplete(frame_end_offset(properties_start, properties_length))
    }
    offset = properties_start + properties_length.to_int()
  }
  if is_range_end {
    return Complete(
      { header_validation_length: offset, total_length: offset, },
      offset,
    )
  }
  guard read_vi64_view(input, offset, input.length())
    is Some((payload_length, payload_start)) else {
    return Incomplete(vi64_required(input, offset))
  }
  let total = frame_end_offset(payload_start, payload_length)
  Complete(
    { header_validation_length: payload_start, total_length: total, },
    total,
  )
}
