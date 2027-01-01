///|
#warnings("-missing_doc")
pub let request_error_internal_error : UInt64 = 0x0

///|
#warnings("-missing_doc")
pub let request_error_unauthorized : UInt64 = 0x1

///|
#warnings("-missing_doc")
pub let request_error_timeout : UInt64 = 0x2

///|
#warnings("-missing_doc")
pub let request_error_not_supported : UInt64 = 0x3

///|
#warnings("-missing_doc")
pub let request_error_malformed_auth_token : UInt64 = 0x4

///|
#warnings("-missing_doc")
pub let request_error_expired_auth_token : UInt64 = 0x5

///|
#warnings("-missing_doc")
pub let request_error_going_away : UInt64 = 0x6

///|
#warnings("-missing_doc")
pub let request_error_excessive_load : UInt64 = 0x9

///|
#warnings("-missing_doc")
pub let request_error_does_not_exist : UInt64 = 0x10

///|
#warnings("-missing_doc")
pub let request_error_invalid_range : UInt64 = 0x11

///|
#warnings("-missing_doc")
pub let request_error_malformed_track : UInt64 = 0x12

///|
#warnings("-missing_doc")
pub let request_error_uninterested : UInt64 = 0x20

///|
#warnings("-missing_doc")
pub let request_error_prefix_overlap : UInt64 = 0x30

///|
#warnings("-missing_doc")
pub let request_error_namespace_too_large : UInt64 = 0x31

///|
#warnings("-missing_doc")
pub let request_error_unsupported_extension : UInt64 = 0x33

///|
#warnings("-missing_doc")
pub let request_error_redirect : UInt64 = 0x34

///|
#warnings("-missing_doc")
pub let request_error_conflicting_filters : UInt64 = 0x35

///|
#warnings("-missing_doc")
pub let request_error_invalid_filter : UInt64 = 0x36

///|
#warnings("-missing_doc")
pub let stream_reset_internal_error : UInt64 = 0x0

///|
#warnings("-missing_doc")
pub let stream_reset_cancelled : UInt64 = 0x1

///|
#warnings("-missing_doc")
pub let stream_reset_delivery_timeout : UInt64 = 0x2

///|
#warnings("-missing_doc")
pub let stream_reset_session_closed : UInt64 = 0x3

///|
#warnings("-missing_doc")
pub let stream_reset_going_away : UInt64 = 0x4

///|
#warnings("-missing_doc")
pub let stream_reset_too_far_behind : UInt64 = 0x5

///|
#warnings("-missing_doc")
pub let stream_reset_unknown_object_status : UInt64 = 0x6

///|
#warnings("-missing_doc")
pub let stream_reset_expired_auth_token : UInt64 = 0x7

///|
#warnings("-missing_doc")
pub let stream_reset_excessive_load : UInt64 = 0x9

///|
#warnings("-missing_doc")
pub let stream_reset_malformed_track : UInt64 = 0x12

///|
#warnings("-missing_doc")
pub let publish_done_internal_error : UInt64 = 0x0

///|
#warnings("-missing_doc")
pub let publish_done_unauthorized : UInt64 = 0x1

///|
#warnings("-missing_doc")
pub let publish_done_track_ended : UInt64 = 0x2

///|
#warnings("-missing_doc")
pub let publish_done_going_away : UInt64 = 0x4

///|
#warnings("-missing_doc")
pub let publish_done_too_far_behind : UInt64 = 0x5

///|
#warnings("-missing_doc")
pub let publish_done_expired : UInt64 = 0x6

///|
#warnings("-missing_doc")
pub let publish_done_update_failed : UInt64 = 0x8

///|
#warnings("-missing_doc")
pub let publish_done_excessive_load : UInt64 = 0x9

///|
#warnings("-missing_doc")
pub let publish_done_malformed_track : UInt64 = 0x12

///|
#warnings("-missing_doc")
pub let session_error_no_error : UInt64 = 0x0

///|
#warnings("-missing_doc")
pub let session_error_internal_error : UInt64 = 0x1

///|
#warnings("-missing_doc")
pub let session_error_unauthorized : UInt64 = 0x2

///|
#warnings("-missing_doc")
pub let session_error_protocol_violation : UInt64 = 0x3

///|
#warnings("-missing_doc")
pub let session_error_invalid_request_id : UInt64 = 0x4

///|
#warnings("-missing_doc")
pub let session_error_duplicate_track_alias : UInt64 = 0x5

///|
#warnings("-missing_doc")
pub let session_error_key_value_formatting_error : UInt64 = 0x6

///|
#warnings("-missing_doc")
pub let session_error_invalid_path : UInt64 = 0x8

///|
#warnings("-missing_doc")
pub let session_error_malformed_path : UInt64 = 0x9

///|
#warnings("-missing_doc")
pub let session_error_goaway_timeout : UInt64 = 0x10

///|
#warnings("-missing_doc")
pub let session_error_auth_token_cache_overflow : UInt64 = 0x13

///|
#warnings("-missing_doc")
pub let session_error_duplicate_auth_token_alias : UInt64 = 0x14

///|
#warnings("-missing_doc")
pub let session_error_malformed_auth_token : UInt64 = 0x16

///|
#warnings("-missing_doc")
pub let session_error_unknown_auth_token_alias : UInt64 = 0x17

///|
#warnings("-missing_doc")
pub let session_error_expired_auth_token : UInt64 = 0x18

///|
#warnings("-missing_doc")
pub let session_error_invalid_authority : UInt64 = 0x19

///|
#warnings("-missing_doc")
pub let session_error_malformed_authority : UInt64 = 0x1a

///|
#warnings("-missing_doc")
pub let session_error_too_many_request_updates : UInt64 = 0x1b

///|
/// Builds a REQUEST_ERROR with `code` and empty retry interval, reason, and
/// redirect.
pub fn RequestErrorMessage::new(code : UInt64) -> RequestErrorMessage {
  { code, retry_interval: 0UL, reason: b"", redirect: b"", }
}

///|
#warnings("-missing_doc")
pub fn RequestErrorMessage::does_not_exist() -> RequestErrorMessage {
  RequestErrorMessage::new(request_error_does_not_exist)
}

///|
#warnings("-missing_doc")
pub fn RequestErrorMessage::unsupported_extension() -> RequestErrorMessage {
  RequestErrorMessage::new(request_error_unsupported_extension)
}

///|
#warnings("-missing_doc")
pub fn RequestErrorMessage::going_away() -> RequestErrorMessage {
  RequestErrorMessage::new(request_error_going_away)
}

///|
#warnings("-missing_doc")
pub fn RequestErrorMessage::invalid_filter() -> RequestErrorMessage {
  RequestErrorMessage::new(request_error_invalid_filter)
}

///|
#warnings("-missing_doc")
pub fn RequestErrorMessage::invalid_range() -> RequestErrorMessage {
  RequestErrorMessage::new(request_error_invalid_range)
}

///|
#warnings("-missing_doc")
pub fn RequestErrorMessage::excessive_load() -> RequestErrorMessage {
  RequestErrorMessage::new(request_error_excessive_load)
}

///|
#warnings("-missing_doc")
pub fn RequestErrorMessage::internal_error() -> RequestErrorMessage {
  RequestErrorMessage::new(request_error_internal_error)
}

///|
#warnings("-missing_doc")
pub fn RequestErrorMessage::prefix_overlap() -> RequestErrorMessage {
  RequestErrorMessage::new(request_error_prefix_overlap)
}
