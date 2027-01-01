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
/// Deprecated: use `moq_code_to_application_error_code` instead. Removed in 0.16.0.
#deprecated("Use moq_code_to_application_error_code instead; removed in 0.16.0.")
#warnings("-missing_doc")
pub fn moq_code_application_error_code(code : Int64) -> UInt32 {
  moq_code_to_application_error_code(code)
}
