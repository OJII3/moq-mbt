///|
/// Saturates at the UInt64 maximum on overflow.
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
/// `None` means the source has no deadline, so the other side wins; two `None`
/// values stay `None`.
pub fn min_deadline(left : UInt64?, right : UInt64?) -> UInt64? {
  match (left, right) {
    (None, value) => value
    (value, None) => value
    (Some(a), Some(b)) => Some(if a < b { a } else { b })
  }
}
