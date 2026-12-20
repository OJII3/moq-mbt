///|
test "deadline addition saturates instead of wrapping" {
  assert_eq(@moq_core.deadline_after(10UL, 0UL), 10UL)
  assert_eq(@moq_core.deadline_after(10UL, 5UL), 15UL)
  assert_eq(
    @moq_core.deadline_after(10UL, 0xffffffffffffffffUL),
    0xffffffffffffffffUL,
  )
  assert_eq(
    @moq_core.deadline_after(0xfffffffffffffff0UL, 32UL),
    0xffffffffffffffffUL,
  )
}
