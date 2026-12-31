///|
test "relative start clamps at both UInt64 boundaries" {
  assert_eq(
    @moq_primitives.relative_start_group(0xffffffffffffffffUL, 0UL),
    0xffffffffffffffffUL,
  )
  assert_eq(
    @moq_primitives.relative_start_group(0xffffffffffffffffUL, 1UL),
    0xffffffffffffffffUL,
  )
  assert_eq(
    @moq_primitives.relative_start_group(0xffffffffffffffffUL, 2UL),
    0xfffffffffffffffeUL,
  )
  assert_eq(@moq_primitives.relative_start_group(5UL, 10UL), 0UL)
  assert_eq(@moq_primitives.relative_start_group(5UL, 0UL), 6UL)
}
