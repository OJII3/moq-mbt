///|
test "pending batch and totals treat exact limits as fitting" {
  assert_true(@moq_primitives.pending_batch_fits_limits(3L, 10L, 3L, 10L))
  assert_false(@moq_primitives.pending_batch_fits_limits(4L, 10L, 3L, 10L))
  assert_false(@moq_primitives.pending_batch_fits_limits(3L, 11L, 3L, 10L))
  assert_true(@moq_primitives.pending_batch_fits_limits(0L, 0L, 0L, 0L))

  assert_true(
    @moq_primitives.pending_totals_fit_limits(1L, 4L, 2L, 6L, 3L, 10L),
  )
  assert_false(
    @moq_primitives.pending_totals_fit_limits(2L, 4L, 2L, 6L, 3L, 10L),
  )
  assert_false(
    @moq_primitives.pending_totals_fit_limits(1L, 5L, 2L, 6L, 3L, 10L),
  )
  assert_true(
    @moq_primitives.pending_totals_fit_limits(1L, 0L, 2L, 10L, 3L, 10L),
  )
}

///|
test "pending totals do not wrap near Int64 limits" {
  let max = 0x7fffffffffffffffL
  assert_true(
    @moq_primitives.pending_totals_fit_limits(0L, 0L, max, max, max, max),
  )
  assert_false(
    @moq_primitives.pending_totals_fit_limits(1L, 0L, max, max, max, max),
  )
  assert_false(
    @moq_primitives.pending_totals_fit_limits(0L, 1L, max, max, max, max),
  )
}

///|
test "chunk end clamps to length and avoids Int32 overflow" {
  assert_eq(@moq_primitives.next_chunk_end(0, 7, 3), 3)
  assert_eq(@moq_primitives.next_chunk_end(3, 7, 3), 6)
  assert_eq(@moq_primitives.next_chunk_end(6, 7, 3), 7)
  assert_eq(@moq_primitives.next_chunk_end(6, 7, 7), 7)
  assert_eq(@moq_primitives.next_chunk_end(0, 1, 5), 1)
  assert_eq(@moq_primitives.next_chunk_end(2, 10, 1), 3)
  assert_eq(@moq_primitives.next_chunk_end(2, 10, 0), 3)
  assert_eq(@moq_primitives.next_chunk_end(2, 10, -4), 3)
  assert_eq(@moq_primitives.next_chunk_end(0, 0, 3), 0)
  assert_eq(
    @moq_primitives.next_chunk_end(0x7ffffff0, 0x7fffffff, 0x7fffffff),
    0x7fffffff,
  )
}
