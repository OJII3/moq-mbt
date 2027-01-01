///|
/// Local codec limits. Every default equals the Draft 22 protocol maximum
/// (see the `draft22_max_*` constants in `constants.mbt`): control message
/// body 65,535 bytes, SETUP option data 65,535 bytes, GOAWAY New Session URI
/// 8,192 bytes, Reason Phrase 1,024 bytes, Track Namespace 32 fields, Full
/// Track Name 4,096 bytes, and KVP byte value 65,535 bytes.
///
/// An implementation may lower a field to enforce a stricter local policy;
/// values above the Draft 22 maximum are clamped to the protocol maximum, so
/// a local limit can never accept a frame the protocol requires rejecting.
/// Limits apply on every decode and encode path, including PUBLISH_SKIPPED's
/// Track Name and nested FILL_PARAMETERS.
#derive(Debug, Eq)
pub(all) struct CodecLimits {
  max_control_frame_payload : Int32
  max_setup_option_data : UInt64
  max_goaway_uri : Int32
  max_reason_length : Int32
  max_track_namespace_fields : Int32
  max_track_name_bytes : Int32
  max_track_property_blob : UInt64
}

///|
/// The Draft 22 protocol maxima.
pub fn CodecLimits::default() -> CodecLimits {
  {
    max_control_frame_payload: draft22_max_control_frame_payload,
    max_setup_option_data: draft22_max_setup_option_data,
    max_goaway_uri: draft22_max_goaway_uri,
    max_reason_length: draft22_max_reason_length,
    max_track_namespace_fields: draft22_max_track_namespace_fields,
    max_track_name_bytes: draft22_max_track_name_bytes,
    max_track_property_blob: draft22_max_track_property_blob,
  }
}

///|
/// Maximum encoded size of one control message with the given limits: the
/// widest vi64 message type, the 16-bit Length field, and the maximum payload.
/// Request-stream receive buffers size themselves from this bound so a valid
/// maximum-size control message always fits.
pub fn max_control_message_bytes(
  limits~ : CodecLimits = CodecLimits::default(),
) -> UInt64 {
  let payload = control_frame_payload_limit(limits).to_uint64()
  8UL + control_frame_length_bytes.to_uint64() + payload
}

///|
fn clamp_int32_limit(value : Int32, protocol_max : Int32) -> Int32 {
  if value < 0 {
    0
  } else if value > protocol_max {
    protocol_max
  } else {
    value
  }
}

///|
fn clamp_uint64_limit(value : UInt64, protocol_max : UInt64) -> UInt64 {
  if value > protocol_max {
    protocol_max
  } else {
    value
  }
}

///|
fn control_frame_payload_limit(limits : CodecLimits) -> Int32 {
  clamp_int32_limit(
    limits.max_control_frame_payload,
    draft22_max_control_frame_payload,
  )
}

///|
fn setup_option_data_limit(limits : CodecLimits) -> UInt64 {
  clamp_uint64_limit(
    limits.max_setup_option_data,
    draft22_max_setup_option_data,
  )
}

///|
fn goaway_uri_limit(limits : CodecLimits) -> Int32 {
  clamp_int32_limit(limits.max_goaway_uri, draft22_max_goaway_uri)
}

///|
fn reason_length_limit(limits : CodecLimits) -> Int32 {
  clamp_int32_limit(limits.max_reason_length, draft22_max_reason_length)
}

///|
fn track_namespace_fields_limit(limits : CodecLimits) -> Int32 {
  clamp_int32_limit(
    limits.max_track_namespace_fields,
    draft22_max_track_namespace_fields,
  )
}

///|
fn track_name_bytes_limit(limits : CodecLimits) -> Int32 {
  clamp_int32_limit(limits.max_track_name_bytes, draft22_max_track_name_bytes)
}

///|
fn track_property_blob_limit(limits : CodecLimits) -> UInt64 {
  clamp_uint64_limit(
    limits.max_track_property_blob,
    draft22_max_track_property_blob,
  )
}

///|
pub extend CodecLimits with Debug::{to_repr}

///|
pub extend CodecLimits with Eq::{equal, not_equal}
