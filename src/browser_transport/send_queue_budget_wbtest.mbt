///|
test "send budget admits exact byte boundary and does not consume rejected checks" {
  let budget = SendQueueBudget::new(3, 10)
  assert_false(budget.has_capacity(11))
  assert_true(budget.try_acquire(11) is None)
  assert_eq(budget.state.pending_count(), 0)
  assert_eq(budget.state.pending_bytes(), 0)
  assert_true(budget.has_capacity(10))
  let six = budget.try_acquire(6).unwrap()
  assert_false(budget.has_capacity(5))
  assert_true(budget.try_acquire(5) is None)
  assert_true(budget.has_capacity(4))
  let four = budget.try_acquire(4).unwrap()
  assert_false(budget.has_capacity(1))
  assert_true(budget.has_capacity(0))
  let zero = budget.try_acquire(0).unwrap()
  assert_false(budget.has_capacity(0))
  assert_true(budget.try_acquire(0) is None)
  zero.release()
  assert_true(budget.has_capacity(0))
  assert_false(budget.has_capacity(1))
  four.release()
  six.release()
  assert_eq(budget.state.pending_count(), 0)
  assert_eq(budget.state.pending_bytes(), 0)
}

///|
test "send budget enforces count independently and recovers after completion" {
  let budget = SendQueueBudget::new(2, 100)
  let first = budget.try_acquire(2).unwrap()
  let second = budget.try_acquire(3).unwrap()
  assert_false(budget.has_capacity(0))
  assert_true(budget.try_acquire(0) is None)
  second.release()
  assert_true(budget.has_capacity(98))
  assert_false(budget.has_capacity(99))
  let large = budget.try_acquire(98).unwrap()
  assert_false(budget.has_capacity(0))
  first.release()
  large.release()
  assert_true(budget.has_capacity(100))
  assert_eq(budget.state.pending_count(), 0)
  assert_eq(budget.state.pending_bytes(), 0)
}

///|
test "send budget checks byte and count boundaries independently" {
  let budget = SendQueueBudget::new(2, 4)
  assert_true(budget.has_capacity(4))
  assert_false(budget.has_capacity(5))
  let four = budget.try_acquire(4).unwrap()
  assert_true(budget.has_capacity(0))
  assert_false(budget.has_capacity(1))
  let zero = budget.try_acquire(0).unwrap()
  assert_false(budget.has_capacity(0))
  zero.release()
  assert_true(budget.has_capacity(0))
  four.release()
  assert_eq(budget.state.pending_count(), 0)
  assert_eq(budget.state.pending_bytes(), 0)

  let empty = SendQueueBudget::new(2, 100)
  let first = empty.try_acquire(0).unwrap()
  let second = empty.try_acquire(0).unwrap()
  assert_false(empty.has_capacity(0))
  assert_true(empty.try_acquire(0) is None)
  first.release()
  assert_true(empty.has_capacity(0))
  second.release()
  assert_eq(empty.state.pending_count(), 0)
}

///|
test "send budget reservation releases exactly once" {
  let budget = SendQueueBudget::new(3, 10)
  let first = budget.try_acquire(4).unwrap()
  let second = budget.try_acquire(4).unwrap()
  first.release()
  first.release()
  assert_eq(budget.state.pending_count(), 1)
  assert_eq(budget.state.pending_bytes(), 4)
  assert_true(budget.has_capacity(6))
  assert_false(budget.has_capacity(7))
  second.release()
  second.release()
  assert_eq(budget.state.pending_count(), 0)
  assert_eq(budget.state.pending_bytes(), 0)
  assert_true(budget.has_capacity(10))
}

///|
test "send budget failed try_acquire leaves accounting unchanged" {
  let budget = SendQueueBudget::new(1, 8)
  let held = budget.try_acquire(8).unwrap()
  assert_true(budget.try_acquire(0) is None)
  assert_eq(budget.state.pending_count(), 1)
  assert_eq(budget.state.pending_bytes(), 8)
  held.release()
  assert_eq(budget.state.pending_count(), 0)
  assert_eq(budget.state.pending_bytes(), 0)
}
