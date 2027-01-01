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
  @http3.webtransport_error_to_http3(application).reinterpret_as_int64()
}

///|
/// Translate a WebTransport over HTTP/3 wire error code back to a MoQ code.
/// Codes outside the WebTransport application range become 0.
pub fn webtransport_error_code_to_moq_code(code : UInt64) -> Int64 {
  match @http3.http3_error_to_webtransport(code) {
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
