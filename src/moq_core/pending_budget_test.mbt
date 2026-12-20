///|
test "pending budget admits exact count and byte boundaries" {
  let budget = @moq_core.PendingBudget::new(3, 10)
  assert_eq(budget.pending_count(), 0)
  assert_eq(budget.pending_bytes(), 0)
  assert_false(budget.has_capacity(11))
  assert_true(budget.has_capacity(10))
  let budget = budget.acquire(6)
  assert_eq(budget.pending_count(), 1)
  assert_eq(budget.pending_bytes(), 6)
  assert_false(budget.has_capacity(5))
  assert_true(budget.has_capacity(4))
  let budget = budget.acquire(4)
  assert_eq(budget.pending_count(), 2)
  assert_eq(budget.pending_bytes(), 10)
  // At the byte limit, only a zero-byte write can still fit.
  assert_false(budget.has_capacity(1))
  assert_true(budget.has_capacity(0))
  let budget = budget.acquire(0)
  assert_eq(budget.pending_count(), 3)
  assert_eq(budget.pending_bytes(), 10)
  // At the count limit, even a zero-byte write cannot fit.
  assert_false(budget.has_capacity(0))
  let budget = budget.release(0)
  assert_eq(budget.pending_count(), 2)
  assert_eq(budget.pending_bytes(), 10)
  assert_true(budget.has_capacity(0))
}

///|
test "pending budget releases out of order without losing accounting" {
  let budget = @moq_core.PendingBudget::new(2, 100)
  let budget = budget.acquire(2).acquire(3)
  assert_false(budget.has_capacity(0))
  let budget = budget.release(3)
  assert_eq(budget.pending_count(), 1)
  assert_eq(budget.pending_bytes(), 2)
  assert_true(budget.has_capacity(98))
  assert_false(budget.has_capacity(99))
  let budget = budget.acquire(98)
  assert_eq(budget.pending_count(), 2)
  assert_eq(budget.pending_bytes(), 100)
  let budget = budget.release(2).release(98)
  assert_eq(budget.pending_count(), 0)
  assert_eq(budget.pending_bytes(), 0)
  assert_true(budget.has_capacity(100))
  assert_true(
    @moq_core.PendingBudget::from_counts(2, 100, 0, 0).has_capacity(100),
  )
}
