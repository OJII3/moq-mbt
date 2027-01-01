///|
/// REQUEST_ERROR code: an implementation specific error (Draft 22 §12.3).
pub let request_error_internal : UInt64 = 0x0

///|
/// REQUEST_ERROR code: the subscriber is not authorized (Draft 22 §12.3).
pub let request_error_unauthorized : UInt64 = 0x1

///|
/// REQUEST_ERROR code: the subscription timed out (Draft 22 §12.3).
pub let request_error_timeout : UInt64 = 0x2

///|
/// REQUEST_ERROR code: the endpoint does not support the request (Draft 22
/// §12.3).
pub let request_error_not_supported : UInt64 = 0x3

///|
/// REQUEST_ERROR code: invalid Auth Token serialization (Draft 22 §12.3).
pub let request_error_malformed_auth_token : UInt64 = 0x4

///|
/// REQUEST_ERROR code: the Authorization Token has expired (Draft 22 §12.3).
pub let request_error_expired_auth_token : UInt64 = 0x5

///|
/// REQUEST_ERROR code: the session is going away and will not process the
/// request (Draft 22 §9.2, §12.3).
pub let request_error_going_away : UInt64 = 0x6

///|
/// REQUEST_ERROR code: the responder is overloaded (Draft 22 §12.3).
pub let request_error_excessive_load : UInt64 = 0x9

///|
/// REQUEST_ERROR code: the request references something that does not exist
/// (Draft 22 §9.4, §12.3).
pub let request_error_does_not_exist : UInt64 = 0x10

///|
/// REQUEST_ERROR code: the specified Filter or range cannot be satisfied
/// (Draft 22 §12.3).
pub let request_error_invalid_range : UInt64 = 0x11

///|
/// REQUEST_ERROR code: a relay publisher detected a malformed track (Draft 22
/// §12.1, §12.3).
pub let request_error_malformed_track : UInt64 = 0x12

///|
/// REQUEST_ERROR code: the subscriber is not interested (Draft 22 §12.3).
pub let request_error_uninterested : UInt64 = 0x20

///|
/// REQUEST_ERROR code: the namespace prefix overlaps another subscription
/// (Draft 22 §12.3).
pub let request_error_prefix_overlap : UInt64 = 0x30

///|
/// REQUEST_ERROR code: the namespace prefix matches too many publishers (Draft
/// 22 §12.3).
pub let request_error_namespace_too_large : UInt64 = 0x31

///|
/// REQUEST_ERROR code: the request uses an extension the peer does not support
/// (Draft 22 §3.7, §12.3). Also used as the REQUEST_ERROR code rejecting a
/// PUBLISH whose Mandatory Track Property is unsupported.
pub let request_error_unsupported_extension : UInt64 = 0x33

///|
/// REQUEST_ERROR code that carries a Redirect field (Draft 22 §9.4, §12.3).
pub let request_error_redirect : UInt64 = 0x34

///|
/// REQUEST_ERROR code: filters conflict among too many subscribers (Draft 22
/// §12.3).
pub let request_error_conflicting_filters : UInt64 = 0x35

///|
/// REQUEST_ERROR code: a Range Filter is invalid (Draft 22 §9.4, §12.3).
pub let request_error_invalid_filter : UInt64 = 0x36

///|
/// Stream reset code: an implementation specific error (Draft 22 §12.5).
pub let stream_reset_internal_error : UInt64 = 0x0

///|
/// Stream reset code: the stream was cancelled by either endpoint (Draft 22
/// §12.5).
pub let stream_reset_cancelled : UInt64 = 0x1

///|
/// Stream reset code: a delivery timeout was exceeded (Draft 22 §12.5).
pub let stream_reset_delivery_timeout : UInt64 = 0x2

///|
/// Stream reset code: the session is being closed (Draft 22 §12.5).
pub let stream_reset_session_closed : UInt64 = 0x3

///|
/// Stream reset code: the request is rejected because the endpoint has sent or
/// received a GOAWAY (Draft 22 §9.2, §12.5).
pub let stream_reset_going_away : UInt64 = 0x4

///|
/// Stream reset code: the subscription exceeded the publisher's resource limits
/// (Draft 22 §12.5).
pub let stream_reset_too_far_behind : UInt64 = 0x5

///|
/// Stream reset code: the publisher cannot determine the next Object status
/// (Draft 22 §12.5).
pub let stream_reset_unknown_object_status : UInt64 = 0x6

///|
/// Stream reset code: the Authorization Token has expired (Draft 22 §12.5).
pub let stream_reset_expired_auth_token : UInt64 = 0x7

///|
/// Stream reset code: the endpoint is overloaded (Draft 22 §12.5).
pub let stream_reset_excessive_load : UInt64 = 0x9

///|
/// Stream reset code: a relay publisher detected a malformed track (Draft 22
/// §12.5).
pub let stream_reset_malformed_track : UInt64 = 0x12

///|
/// PUBLISH_DONE code: an implementation specific error (Draft 22 §12.4).
pub let publish_done_internal_error : UInt64 = 0x0

///|
/// PUBLISH_DONE code: the subscriber is no longer authorized (Draft 22 §12.4).
pub let publish_done_unauthorized : UInt64 = 0x1

///|
/// PUBLISH_DONE code: the track is no longer being published (Draft 22 §12.4).
pub let publish_done_track_ended : UInt64 = 0x2

///|
/// PUBLISH_DONE code: the subscriber or publisher issued a GOAWAY (Draft 22
/// §9.2, §12.4).
pub let publish_done_going_away : UInt64 = 0x4

///|
/// PUBLISH_DONE code: the publisher's queue for this subscriber exceeded its
/// limit (Draft 22 §12.4).
pub let publish_done_too_far_behind : UInt64 = 0x5

///|
/// PUBLISH_DONE code: the publisher reached the subscription timeout (Draft 22
/// §12.4).
pub let publish_done_expired : UInt64 = 0x6

///|
/// PUBLISH_DONE code: REQUEST_UPDATE failed on this subscription (Draft 22
/// §12.4).
pub let publish_done_update_failed : UInt64 = 0x8

///|
/// PUBLISH_DONE code: the publisher is overloaded (Draft 22 §12.4).
pub let publish_done_excessive_load : UInt64 = 0x9

///|
/// PUBLISH_DONE code: a relay publisher detected a malformed track (Draft 22
/// §12.1, §12.4).
pub let publish_done_malformed_track : UInt64 = 0x12

///|
/// Session error code: the session is being terminated without an error (Draft
/// 22 §12.2).
pub let session_error_no_error : UInt64 = 0x0

///|
/// Session error code: an implementation specific error (Draft 22 §12.2).
pub let session_error_internal_error : UInt64 = 0x1

///|
/// Session error code: the client is not authorized (Draft 22 §12.2).
pub let session_error_unauthorized : UInt64 = 0x2

///|
/// Session error code: the peer violated the protocol (Draft 22 §12.2).
pub let session_error_protocol_violation : UInt64 = 0x3

///|
/// Session error code: invalid or duplicate Request ID (Draft 22 §12.2).
pub let session_error_invalid_request_id : UInt64 = 0x4

///|
/// Session error code: duplicate Track Alias (Draft 22 §12.2).
pub let session_error_duplicate_track_alias : UInt64 = 0x5

///|
/// Session error code: a key-value pair has a formatting error (Draft 22
/// §12.2).
pub let session_error_key_value_formatting_error : UInt64 = 0x6

///|
/// Session error code: invalid PATH (Draft 22 §12.2).
pub let session_error_invalid_path : UInt64 = 0x8

///|
/// Session error code: malformed PATH (Draft 22 §12.2).
pub let session_error_malformed_path : UInt64 = 0x9

///|
/// Session error code: a GOAWAY timeout elapsed (Draft 22 §9.2, §12.2).
pub let session_error_goaway_timeout : UInt64 = 0x10

///|
/// Session error code: the Authorization Token cache overflowed (Draft 22
/// §12.2).
pub let session_error_auth_token_cache_overflow : UInt64 = 0x13

///|
/// Session error code: duplicate Authorization Token alias (Draft 22 §12.2).
pub let session_error_duplicate_auth_token_alias : UInt64 = 0x14

///|
/// Session error code: malformed Authorization Token (Draft 22 §12.2).
pub let session_error_malformed_auth_token : UInt64 = 0x16

///|
/// Session error code: unknown Authorization Token alias (Draft 22 §12.2).
pub let session_error_unknown_auth_token_alias : UInt64 = 0x17

///|
/// Session error code: expired Authorization Token (Draft 22 §12.2).
pub let session_error_expired_auth_token : UInt64 = 0x18

///|
/// Session error code: invalid AUTHORITY (Draft 22 §12.2).
pub let session_error_invalid_authority : UInt64 = 0x19

///|
/// Session error code: malformed AUTHORITY (Draft 22 §12.2).
pub let session_error_malformed_authority : UInt64 = 0x1a

///|
/// Session error code: peer exceeded MAX_REQUEST_UPDATES (Draft 22 §12.2).
pub let session_error_too_many_request_updates : UInt64 = 0x1b

///|
/// Builds a REQUEST_ERROR with `code` and empty retry interval, reason, and
/// redirect.
pub fn RequestErrorMessage::new(code : UInt64) -> RequestErrorMessage {
  { code, retry_interval: 0UL, reason: b"", redirect: b"", }
}

///|
/// REQUEST_ERROR DOES_NOT_EXIST (0x10).
pub fn RequestErrorMessage::does_not_exist() -> RequestErrorMessage {
  RequestErrorMessage::new(request_error_does_not_exist)
}

///|
/// REQUEST_ERROR UNSUPPORTED_EXTENSION (0x33).
pub fn RequestErrorMessage::unsupported_extension() -> RequestErrorMessage {
  RequestErrorMessage::new(request_error_unsupported_extension)
}

///|
/// REQUEST_ERROR GOING_AWAY (0x6).
pub fn RequestErrorMessage::going_away() -> RequestErrorMessage {
  RequestErrorMessage::new(request_error_going_away)
}

///|
/// REQUEST_ERROR INVALID_FILTER (0x36).
pub fn RequestErrorMessage::invalid_filter() -> RequestErrorMessage {
  RequestErrorMessage::new(request_error_invalid_filter)
}

///|
/// REQUEST_ERROR INVALID_RANGE (0x11).
pub fn RequestErrorMessage::invalid_range() -> RequestErrorMessage {
  RequestErrorMessage::new(request_error_invalid_range)
}

///|
/// REQUEST_ERROR EXCESSIVE_LOAD (0x9).
pub fn RequestErrorMessage::excessive_load() -> RequestErrorMessage {
  RequestErrorMessage::new(request_error_excessive_load)
}

///|
/// REQUEST_ERROR INTERNAL_ERROR (0x0).
pub fn RequestErrorMessage::internal_error() -> RequestErrorMessage {
  RequestErrorMessage::new(request_error_internal)
}

///|
/// REQUEST_ERROR PREFIX_OVERLAP (0x30).
pub fn RequestErrorMessage::prefix_overlap() -> RequestErrorMessage {
  RequestErrorMessage::new(request_error_prefix_overlap)
}
