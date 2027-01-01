///|
fn point(group : UInt64, object : UInt64) -> @protocol.FetchLocation {
  { group, object, }
}

///|
test "NextObject carries at max object and is impossible at (max, max)" {
  let from_none = @protocol.next_object_start(None)
  assert_false(from_none.impossible)
  assert_eq(from_none.group, 0UL)
  assert_eq(from_none.object, 0UL)
  let carried = @protocol.next_object_start(
    Some(point(5UL, 0xffffffffffffffffUL)),
  )
  assert_false(carried.impossible)
  assert_eq(carried.group, 6UL)
  assert_eq(carried.object, 0UL)
  let next_object = @protocol.next_object_start(Some(point(5UL, 9UL)))
  assert_eq(next_object.group, 5UL)
  assert_eq(next_object.object, 10UL)
  let impossible = @protocol.next_object_start(
    Some(point(0xffffffffffffffffUL, 0xffffffffffffffffUL)),
  )
  assert_true(impossible.impossible)
}

///|
test "inclusive end at max object stays in the same group" {
  let max = 0xffffffffffffffffUL
  let end = @protocol.exclusive_end_point(point(3UL, max))
  assert_eq(end.group, 3UL)
  assert_eq(end.object, 0UL)
  let at_limit = @protocol.exclusive_end_point(point(max, max))
  assert_eq(at_limit.group, max)
  assert_eq(at_limit.object, 0UL)
  assert_eq(@protocol.exclusive_end_point(point(3UL, 4UL)), point(3UL, 5UL))
}

///|
test "fetch range validation and inclusive/exclusive bounds" {
  let max = 0xffffffffffffffffUL
  assert_false(@protocol.fetch_range_invalid(point(1UL, 5UL), point(1UL, 0UL)))
  assert_true(@protocol.fetch_range_invalid(point(1UL, 5UL), point(0UL, 0UL)))
  assert_true(@protocol.fetch_range_invalid(point(1UL, 5UL), point(1UL, 5UL)))
  assert_true(@protocol.fetch_range_invalid(point(1UL, 5UL), point(1UL, 2UL)))
  assert_eq(@protocol.previous_object(1UL), 0UL)

  assert_true(
    @protocol.fetch_location_in_range(
      point(1UL, 2UL),
      point(2UL, 0UL),
      point(2UL, max),
    ),
  )
  assert_true(
    @protocol.fetch_location_in_range(
      point(1UL, 2UL),
      point(2UL, 0UL),
      point(2UL, 0UL),
    ),
  )
  assert_false(
    @protocol.fetch_location_in_range(
      point(1UL, 2UL),
      point(2UL, 0UL),
      point(1UL, 1UL),
    ),
  )

  assert_true(
    @protocol.fetch_location_not_after(point(3UL, 9UL), point(3UL, 0UL)),
  )
  assert_false(
    @protocol.fetch_location_not_after(point(4UL, 0UL), point(3UL, 0UL)),
  )
  assert_false(
    @protocol.fetch_location_not_after(point(3UL, 0UL), point(3UL, 5UL)),
  )
  assert_true(
    @protocol.fetch_location_not_after(point(3UL, 5UL), point(3UL, 5UL)),
  )
}

///|
test "Absolute ranges and subscription windows use inclusive bounds" {
  let max = 0xffffffffffffffffUL
  assert_true(@protocol.absolute_group_range_invalid(5UL, 4UL))
  assert_false(@protocol.absolute_group_range_invalid(5UL, 5UL))
  assert_true(@protocol.absolute_range_invalid(5UL, 2UL, 5UL, 1UL))
  assert_false(@protocol.absolute_range_invalid(5UL, 2UL, 5UL, 2UL))
  assert_false(@protocol.absolute_range_invalid(5UL, 2UL, 6UL, 0UL))

  assert_true(
    @protocol.subscription_window_allows(5UL, 0UL, None, None, false, max, max),
  )
  assert_true(
    @protocol.subscription_window_allows(
      1UL,
      2UL,
      Some(3UL),
      None,
      false,
      3UL,
      max,
    ),
  )
  assert_false(
    @protocol.subscription_window_allows(
      1UL,
      2UL,
      Some(3UL),
      None,
      false,
      4UL,
      0UL,
    ),
  )
  assert_true(
    @protocol.subscription_window_allows(
      1UL,
      2UL,
      Some(3UL),
      Some(4UL),
      false,
      3UL,
      4UL,
    ),
  )
  assert_false(
    @protocol.subscription_window_allows(
      1UL,
      2UL,
      Some(3UL),
      Some(4UL),
      false,
      3UL,
      5UL,
    ),
  )
  assert_false(
    @protocol.subscription_window_allows(1UL, 0UL, None, None, true, 5UL, 0UL),
  )
}

///|
test "fill ranges convert inclusive ends" {
  let max = 0xffffffffffffffffUL
  let range = @protocol.fill_range_from_inclusive_bounds(
    point(1UL, 2UL),
    point(1UL, max),
  ).unwrap()
  assert_eq(range.start, point(1UL, 2UL))
  assert_eq(range.end, point(1UL, 0UL))

  assert_true(
    @protocol.fill_range_from_inclusive_bounds(point(2UL, 0UL), point(1UL, max))
    is None,
  )
}

///|
test "relative start clamps at both UInt64 boundaries" {
  assert_eq(
    @protocol.relative_start_group(0xffffffffffffffffUL, 0UL),
    0xffffffffffffffffUL,
  )
  assert_eq(
    @protocol.relative_start_group(0xffffffffffffffffUL, 1UL),
    0xffffffffffffffffUL,
  )
  assert_eq(
    @protocol.relative_start_group(0xffffffffffffffffUL, 2UL),
    0xfffffffffffffffeUL,
  )
  assert_eq(@protocol.relative_start_group(5UL, 10UL), 0UL)
  assert_eq(@protocol.relative_start_group(5UL, 0UL), 6UL)
}
