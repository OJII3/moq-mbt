///|
/// First HTTP/3 error code in the WebTransport application error range.
let webtransport_error_first : UInt64 = 0x52e4a40fa8dbUL

///|
/// Last HTTP/3 error code in the WebTransport application error range.
let webtransport_error_last : UInt64 = 0x52e5ac983162UL

///|
/// Map a 32-bit WebTransport application error code to its HTTP/3 error code.
///
/// This is the `H3_WEBTRANSPORT_APPLICATION_00..` range mapping from
/// WebTransport over HTTP/3, skipping HTTP/3 GREASE codepoints.
pub fn webtransport_error_to_http3(code : UInt32) -> UInt64 {
  let code64 = code.to_uint64()
  webtransport_error_first + code64 + code64 / 0x1eUL
}

///|
/// Map an HTTP/3 error code back to its WebTransport application error code.
///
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
