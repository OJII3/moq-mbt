///|
fn point(group : UInt64, object : UInt64) -> FetchPoint {
  { group, object, }
}

///|
test "NextObject carries at max object and is impossible at (max, max)" {
  assert_eq(next_object_point_impl(point(5UL, 9UL)), Some(point(5UL, 10UL)))
  assert_eq(
    next_object_point_impl(point(5UL, 0xffffffffffffffffUL)),
    Some(point(6UL, 0UL)),
  )
  assert_eq(
    next_object_point_impl(point(0xffffffffffffffffUL, 7UL)),
    Some(point(0xffffffffffffffffUL, 8UL)),
  )
  assert_eq(
    next_object_point_impl(point(0xffffffffffffffffUL, 0xffffffffffffffffUL)),
    None,
  )

  let from_none = next_object_start(None)
  assert_false(from_none.impossible)
  assert_eq(from_none.group, 0UL)
  assert_eq(from_none.object, 0UL)
  let carried = next_object_start(Some(point(5UL, 0xffffffffffffffffUL)))
  assert_false(carried.impossible)
  assert_eq(carried.group, 6UL)
  assert_eq(carried.object, 0UL)
  let impossible = next_object_start(
    Some(point(0xffffffffffffffffUL, 0xffffffffffffffffUL)),
  )
  assert_true(impossible.impossible)
}

///|
test "inclusive end at max object stays in the same group" {
  let max = 0xffffffffffffffffUL
  let end = exclusive_end_point(point(3UL, max))
  assert_eq(end.group, 3UL)
  assert_eq(end.object, 0UL)
  let at_limit = exclusive_end_point(point(max, max))
  assert_eq(at_limit.group, max)
  assert_eq(at_limit.object, 0UL)
  assert_eq(exclusive_end_point(point(3UL, 4UL)), point(3UL, 5UL))
}

///|
test "fetch range validation and inclusive/exclusive bounds" {
  let max = 0xffffffffffffffffUL
  assert_false(fetch_range_invalid(point(1UL, 5UL), point(1UL, 0UL)))
  assert_true(fetch_range_invalid(point(1UL, 5UL), point(0UL, 0UL)))
  assert_true(fetch_range_invalid(point(1UL, 5UL), point(1UL, 5UL)))
  assert_true(fetch_range_invalid(point(1UL, 5UL), point(1UL, 2UL)))

  assert_true(fetch_location_before_impl(point(3UL, 9UL), point(3UL, 0UL)))
  assert_false(fetch_location_before_impl(point(4UL, 0UL), point(3UL, 0UL)))
  assert_true(fetch_location_before_impl(point(3UL, 4UL), point(3UL, 5UL)))
  assert_false(fetch_location_before_impl(point(3UL, 5UL), point(3UL, 5UL)))
  assert_true(
    fetch_location_in_range(point(1UL, 2UL), point(2UL, 0UL), point(2UL, max)),
  )

  assert_true(fetch_location_not_after(point(3UL, 9UL), point(3UL, 0UL)))
  assert_false(fetch_location_not_after(point(4UL, 0UL), point(3UL, 0UL)))
  assert_false(fetch_location_not_after(point(3UL, 0UL), point(3UL, 5UL)))
  assert_true(fetch_location_not_after(point(3UL, 5UL), point(3UL, 5UL)))
}

///|
test "Absolute ranges and subscription windows use inclusive bounds" {
  let max = 0xffffffffffffffffUL
  assert_true(absolute_group_range_invalid(5UL, 4UL))
  assert_false(absolute_group_range_invalid(5UL, 5UL))
  assert_true(absolute_range_invalid(5UL, 2UL, 5UL, 1UL))
  assert_false(absolute_range_invalid(5UL, 2UL, 5UL, 2UL))
  assert_false(absolute_range_invalid(5UL, 2UL, 6UL, 0UL))

  assert_true(subscription_window_allows(5UL, 0UL, None, None, false, max, max))
  assert_true(
    subscription_window_allows(1UL, 2UL, Some(3UL), None, false, 3UL, max),
  )
  assert_false(
    subscription_window_allows(1UL, 2UL, Some(3UL), None, false, 4UL, 0UL),
  )
  assert_true(
    subscription_window_allows(1UL, 2UL, Some(3UL), Some(4UL), false, 3UL, 4UL),
  )
  assert_false(
    subscription_window_allows(1UL, 2UL, Some(3UL), Some(4UL), false, 3UL, 5UL),
  )
  assert_false(subscription_window_allows(1UL, 0UL, None, None, true, 5UL, 0UL))
}

///|
test "fill ranges convert inclusive ends and NextObject is empty" {
  let max = 0xffffffffffffffffUL
  let range = fill_range_from_inclusive_bounds(point(1UL, 2UL), point(1UL, max)).unwrap()
  assert_eq(range.start, point(1UL, 2UL))
  assert_eq(range.end, point(1UL, 0UL))

  assert_true(
    fill_range_from_inclusive_bounds(point(2UL, 0UL), point(1UL, max)) is None,
  )
  assert_true(next_object_fill_range(None) is None)
  assert_true(next_object_fill_range(Some(point(1UL, 2UL))) is None)
  assert_true(next_object_fill_range(Some(point(max, max))) is None)
}
