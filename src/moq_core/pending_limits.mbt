///|
/// Whether one action batch fits the configured pending action and byte limits.
pub fn pending_batch_fits_limits(
  count : Int64,
  bytes : Int64,
  max_count : Int64,
  max_bytes : Int64,
) -> Bool where {
  proof_require: 0L <= count &&
  0L <= bytes &&
  0L <= max_count &&
  0L <= max_bytes,
  proof_ensure: result => {
    result == pending_batch_fits_limits_pred(count, bytes, max_count, max_bytes) &&
    (result → count <= max_count && bytes <= max_bytes)
  },
} {
  count <= max_count && bytes <= max_bytes
}

///|
/// Whether a batch plus the already-pending queue fits both pending limits.
pub fn pending_totals_fit_limits(
  count : Int64,
  bytes : Int64,
  pending_count : Int64,
  pending_bytes : Int64,
  max_count : Int64,
  max_bytes : Int64,
) -> Bool where {
  proof_require: 0L <= count &&
  0L <= bytes &&
  0L <= pending_count &&
  0L <= pending_bytes &&
  0L <= max_count &&
  0L <= max_bytes,
  proof_ensure: result => {
    result ==
    pending_totals_fit_limits_pred(
      count, bytes, pending_count, pending_bytes, max_count, max_bytes,
    ) &&
    (
      result →
      count <= max_count &&
      bytes <= max_bytes &&
      count + pending_count <= max_count &&
      bytes + pending_bytes <= max_bytes
    ) &&
    (
      !result →
      count > max_count ||
      bytes > max_bytes ||
      pending_count > max_count - count ||
      pending_bytes > max_bytes - bytes
    )
  },
} {
  count <= max_count &&
  bytes <= max_bytes &&
  pending_count <= max_count - count &&
  pending_bytes <= max_bytes - bytes
}

///|
/// Compute the exclusive end of the next stream-write chunk starting at
/// `offset`.
pub fn next_chunk_end(
  offset : Int32,
  length : Int32,
  max_chunk : Int32,
) -> Int32 where {
  proof_require: 0 <= offset && offset <= length,
  proof_ensure: result => next_chunk_end_post(offset, length, max_chunk, result),
} {
  let step = if max_chunk > 1 { max_chunk } else { 1 }
  let remaining = length - offset
  if remaining <= step {
    length
  } else {
    offset + step
  }
}
