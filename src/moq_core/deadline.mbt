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
