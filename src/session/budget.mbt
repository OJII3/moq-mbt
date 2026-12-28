///|
/// Aggregate retained bytes of the session: exact bytes held by tracked receive
/// buffers (incremented by `ByteQueue::tracked` at mutation boundaries) plus a
/// fixed per-entry approximation for retained metadata. The metadata term is
/// an approximation: each retained request record, closed-route tombstone,
/// discarded marker, and resolved peer update ID counts as
/// `session_retained_entry_cost` bytes regardless of the payload it holds.
fn Session::session_buffered_bytes(self : Session) -> UInt64 {
  let metadata_entries = self.router.metadata_entry_count() +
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
