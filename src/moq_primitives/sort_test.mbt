///|
test "sorted_int64s sorts ascending without modifying the input" {
  let input : Array[Int64] = [3L, -1L, 2L, 0L, -5L]
  assert_eq(@moq_primitives.sorted_int64s(input), [-5L, -1L, 0L, 2L, 3L])
  assert_eq(input, [3L, -1L, 2L, 0L, -5L])
  assert_eq(@moq_primitives.sorted_int64s([]), [])
}
