///|
test "deadline addition saturates instead of wrapping" {
  assert_eq(@moq_primitives.deadline_after(10UL, 0UL), 10UL)
  assert_eq(@moq_primitives.deadline_after(10UL, 5UL), 15UL)
  assert_eq(
    @moq_primitives.deadline_after(10UL, 0xffffffffffffffffUL),
    0xffffffffffffffffUL,
  )
  assert_eq(
    @moq_primitives.deadline_after(0xfffffffffffffff0UL, 32UL),
    0xffffffffffffffffUL,
  )
}

///|
test "min_deadline keeps the earlier optional deadline" {
  assert_eq(@moq_primitives.min_deadline(None, None), None)
  assert_eq(@moq_primitives.min_deadline(Some(5UL), None), Some(5UL))
  assert_eq(@moq_primitives.min_deadline(None, Some(5UL)), Some(5UL))
  assert_eq(@moq_primitives.min_deadline(Some(5UL), Some(9UL)), Some(5UL))
  assert_eq(@moq_primitives.min_deadline(Some(9UL), Some(5UL)), Some(5UL))
  assert_eq(@moq_primitives.min_deadline(Some(5UL), Some(5UL)), Some(5UL))
}
