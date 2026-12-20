///|
/// One Request ID allocation step.
///
/// Draft 22 §6.4.2.1 assigns even IDs starting at 0 to clients and odd IDs
/// starting at 1 to servers. Each allocation advances by two while preserving
/// the sender's parity, so callers replace their stored cursor with `next`
/// after sending the request that uses `request_id`.
pub struct RequestIdAllocation {
  request_id : UInt64
  next : UInt64
}

///|
#proof_pure
fn RequestIdAllocation::request_id(self : RequestIdAllocation) -> UInt64 {
  self.request_id
}

///|
#proof_pure
fn RequestIdAllocation::next(self : RequestIdAllocation) -> UInt64 {
  self.next
}

///|
/// Reserve the current Request ID and advance the cursor by two.
///
/// The cursor precondition keeps `next + 2` representable as a UInt64, and the
/// postcondition preserves the caller's even or odd Request ID parity.
pub fn allocate_request_id(
  next : UInt64,
) -> RequestIdAllocation where {
  proof_require: request_id_cursor(next),
  proof_ensure: result => request_id_allocation_post(next, result),
} {
  { request_id: next, next: next + 2UL, }
}

///|
/// Read the request ID that the next allocation returns without advancing.
pub fn peek_request_id(
  next : UInt64,
) -> UInt64 where {
  proof_ensure: result => result == next,
} {
  next
}
