///|
fn Session::session_buffered_bytes(self : Session) -> UInt64 {
  let metadata_entries = self.streams.metadata_entry_count() +
    self.requests.metadata_entry_count() +
    self.retained_request_record_count()
  self.buffer_counter.bytes +
  self.control.buffered_bytes().to_uint64() +
  self.handshake.buffered_bytes().to_uint64() +
  metadata_entries * session_retained_entry_cost
}

///|
fn Session::ensure_session_buffer_budget(
  self : Session,
  incoming_length : Int32,
) -> Result[Unit, SessionError] {
  if incoming_length <= 0 {
    return Ok(())
  }
  if self.session_buffered_bytes() + incoming_length.to_uint64() >
    self.config.max_session_buffered_bytes {
    Err(BufferLimitExceeded)
  } else {
    Ok(())
  }
}

///|
fn Session::can_hold_early_datagram(
  self : Session,
  wire_length : Int32,
) -> Bool {
  let cost = wire_length.to_uint64() + session_retained_entry_cost
  self.session_buffered_bytes() + cost <= self.config.max_session_buffered_bytes
}
