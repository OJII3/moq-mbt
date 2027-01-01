///|
let webtransport_error_first : UInt64 = 0x52e4a40fa8dbUL

///|
let webtransport_error_last : UInt64 = 0x52e5ac983162UL

///|
/// `H3_WEBTRANSPORT_APPLICATION_00..` range mapping from WebTransport over
/// HTTP/3, skipping HTTP/3 GREASE codepoints.
pub fn webtransport_error_to_http3(code : UInt32) -> UInt64 {
  let code64 = code.to_uint64()
  webtransport_error_first + code64 + code64 / 0x1eUL
}

///|
/// Returns `None` when `code` is outside the WebTransport application error
/// range, or when it is a reserved HTTP/3 GREASE codepoint.
pub fn http3_error_to_webtransport(code : UInt64) -> UInt32? {
  if code < webtransport_error_first || code > webtransport_error_last {
    return None
  }
  if (code - 0x21UL) % 0x1fUL == 0UL {
    return None
  }
  let shifted = code - webtransport_error_first
  let mapped = shifted - shifted / 0x1fUL
  if mapped > 0xffffffffUL {
    return None
  }
  Some(mapped.to_uint())
}

///|
/// Translate a MoQ error code into the WebTransport over HTTP/3 wire error
/// range. Codes outside the 32-bit WebTransport application range map to
/// application code 0.
pub fn moq_code_to_webtransport_error_code(code : Int64) -> Int64 {
  let value = code.reinterpret_as_uint64()
  let application : UInt32 = if value <= 0xffffffffUL {
    value.to_uint()
  } else {
    0U
  }
  webtransport_error_to_http3(application).reinterpret_as_int64()
}

///|
/// Translate a WebTransport over HTTP/3 wire error code back to a MoQ code.
/// Codes outside the WebTransport application range become 0.
pub fn webtransport_error_code_to_moq_code(code : UInt64) -> Int64 {
  match http3_error_to_webtransport(code) {
    Some(application) => application.to_uint64().reinterpret_as_int64()
    None => 0L
  }
}

///|
/// Low 32 bits of a MoQ code for the CLOSE_WEBTRANSPORT_SESSION capsule's
/// 32-bit application error code.
pub fn moq_code_to_application_error_code(code : Int64) -> UInt32 {
  (code.reinterpret_as_uint64() & 0xffffffffUL).to_uint()
}
