///|
/// Whether a monotonic timestamp has reached or passed its deadline.
pub fn deadline_reached(
  now_ms : UInt64,
  deadline : UInt64,
) -> Bool where {
  proof_ensure: result => result == deadline_reached_pred(now_ms, deadline),
} {
  now_ms >= deadline
}

///|
/// Combine two optional delivery timeouts where 0 means "unset". Two unset
/// timeouts stay 0; otherwise the smaller nonzero timeout wins.
pub fn min_nonzero_timeout(
  first : UInt64,
  second : UInt64,
) -> UInt64 where {
  proof_ensure: result => min_nonzero_timeout_post(first, second, result),
} {
  if first == 0UL {
    second
  } else if second == 0UL {
    first
  } else if first < second {
    first
  } else {
    second
  }
}

///|
/// Add a nonzero delivery timeout to a timestamp; 0 means no deadline.
pub fn deadline_after_optional(
  start : UInt64,
  duration : UInt64,
) -> UInt64? where {
  proof_ensure: result => {
    match result {
      None => deadline_after_optional_none_post(duration)
      Some(deadline) =>
        deadline_after_optional_some_post(start, duration, deadline)
    }
  },
} {
  if duration == 0UL {
    None
  } else {
    Some(deadline_after(start, duration))
  }
}

///|
/// Advance a monotonic clock with a new observation, never rewinding.
pub fn monotonic_clock_next(
  current : UInt64,
  observed : UInt64,
) -> UInt64 where {
  proof_ensure: result => monotonic_clock_next_post(current, observed, result),
} {
  if observed > current {
    observed
  } else {
    current
  }
}
