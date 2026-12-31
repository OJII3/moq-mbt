///|
test "delivery deadline checks are inclusive at the boundary" {
  assert_false(@moq_primitives.deadline_reached(9UL, 10UL))
  assert_true(@moq_primitives.deadline_reached(10UL, 10UL))
  assert_true(@moq_primitives.deadline_reached(11UL, 10UL))
  assert_eq(@moq_primitives.deadline_after_optional(10UL, 0UL), None)
  assert_eq(@moq_primitives.deadline_after_optional(10UL, 5UL), Some(15UL))
  assert_eq(
    @moq_primitives.deadline_after_optional(0xfffffffffffffff0UL, 32UL),
    Some(0xffffffffffffffffUL),
  )
}

///|
test "combined delivery timeouts ignore zero and keep the smaller nonzero" {
  assert_eq(@moq_primitives.min_nonzero_timeout(0UL, 0UL), 0UL)
  assert_eq(@moq_primitives.min_nonzero_timeout(0UL, 7UL), 7UL)
  assert_eq(@moq_primitives.min_nonzero_timeout(9UL, 0UL), 9UL)
  assert_eq(@moq_primitives.min_nonzero_timeout(9UL, 7UL), 7UL)
  assert_eq(@moq_primitives.min_nonzero_timeout(7UL, 9UL), 7UL)
  assert_eq(@moq_primitives.min_nonzero_timeout(7UL, 7UL), 7UL)
}

///|
test "monotonic clock never rewinds" {
  assert_eq(@moq_primitives.monotonic_clock_next(0UL, 0UL), 0UL)
  assert_eq(@moq_primitives.monotonic_clock_next(0UL, 10UL), 10UL)
  assert_eq(@moq_primitives.monotonic_clock_next(10UL, 9UL), 10UL)
  assert_eq(@moq_primitives.monotonic_clock_next(10UL, 10UL), 10UL)
  assert_eq(@moq_primitives.monotonic_clock_next(10UL, 11UL), 11UL)
}
