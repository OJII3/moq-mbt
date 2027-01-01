///|
/// Deprecated: use `Client::on_send_stopped` instead. Removed in 0.16.0.
#deprecated("Use Client::on_send_stopped instead; removed in 0.16.0.")
#warnings("-missing_doc")
pub fn Client::on_stream_stopped(
  self : Client,
  stream_id : Int64,
  code : UInt64,
) -> Unit {
  self.on_send_stopped(stream_id, code)
}

///|
/// Deprecated: use `Server::on_send_stopped` instead. Removed in 0.16.0.
#deprecated("Use Server::on_send_stopped instead; removed in 0.16.0.")
#warnings("-missing_doc")
pub fn Server::on_stream_stopped(
  self : Server,
  stream_id : Int64,
  code : UInt64,
) -> Unit {
  self.on_send_stopped(stream_id, code)
}

///|
/// Deprecated: MoQ error-code translation moved to
/// `@native_transport.moq_code_to_webtransport_error_code`. Removed in 0.16.0.
#deprecated("Use @native_transport.moq_code_to_webtransport_error_code instead; removed in 0.16.0.")
#warnings("-missing_doc")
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
/// Deprecated: MoQ error-code translation moved to
/// `@native_transport.webtransport_error_code_to_moq_code`. Removed in 0.16.0.
#deprecated("Use @native_transport.webtransport_error_code_to_moq_code instead; removed in 0.16.0.")
#warnings("-missing_doc")
pub fn webtransport_error_code_to_moq_code(code : UInt64) -> Int64 {
  match http3_error_to_webtransport(code) {
    Some(application) => application.to_uint64().reinterpret_as_int64()
    None => 0L
  }
}

///|
/// Deprecated: MoQ error-code translation moved to
/// `@native_transport.moq_code_to_application_error_code`. Removed in 0.16.0.
#deprecated("Use @native_transport.moq_code_to_application_error_code instead; removed in 0.16.0.")
#warnings("-missing_doc")
pub fn moq_code_to_application_error_code(code : Int64) -> UInt32 {
  (code.reinterpret_as_uint64() & 0xffffffffUL).to_uint()
}

///|
/// Deprecated: use `moq_code_to_application_error_code` instead. Removed in 0.16.0.
#deprecated("Use moq_code_to_application_error_code instead; removed in 0.16.0.")
#warnings("-missing_doc")
pub fn moq_code_application_error_code(code : Int64) -> UInt32 {
  (code.reinterpret_as_uint64() & 0xffffffffUL).to_uint()
}
