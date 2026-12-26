///|
/// Add a relative timeout to a monotonic timestamp, saturating at the UInt64
/// maximum instead of wrapping to an earlier deadline.
pub fn deadline_after(
  start : UInt64,
  duration : UInt64,
) -> UInt64 where {
  proof_ensure: result => deadline_after_post(start, duration, result),
} {
  if duration > 0xffffffffffffffffUL - start {
    0xffffffffffffffffUL
  } else {
    start + duration
  }
}

///|
/// Return the earlier of two optional absolute deadlines. `None` means the
/// source has no deadline, so the other side wins; two `None` values stay
/// `None`.
pub fn min_deadline(left : UInt64?, right : UInt64?) -> UInt64? {
  match (left, right) {
    (None, value) => value
    (value, None) => value
    (Some(a), Some(b)) => Some(if a < b { a } else { b })
  }
}
