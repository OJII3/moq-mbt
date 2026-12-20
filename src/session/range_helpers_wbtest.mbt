///|
test "exclusive end at UInt64 max object stays in the same group" {
  let max = 0xffffffffffffffffUL
  let end = exclusive_end_from_inclusive({ group: 3UL, object: max, })
  assert_eq(end.group, 3UL)
  assert_eq(end.object, 0UL)
}

///|
test "NextObject fill fetch is empty at every largest boundary" {
  let max = 0xffffffffffffffffUL
  assert_eq(resolve_fill_range(NextObject, Some((1UL, max))), None)
  assert_eq(resolve_fill_range(NextObject, Some((max, max))), None)
  assert_eq(resolve_fill_range(NextObject, None), None)
}

///|
test "AbsoluteGroupRange fill ends at the requested end group" {
  let max = 0xffffffffffffffffUL
  let (start, end) = resolve_fill_range(
    AbsoluteGroupRange(1UL, 2UL, 3UL),
    Some((5UL, 0UL)),
  ).unwrap()
  assert_eq(start, { group: 1UL, object: 2UL, })
  assert_eq(end, { group: 3UL, object: 0UL, })
  // An inclusive MAX object end stays in that group.
  let (_, max_end) = resolve_fill_range(
    AbsoluteRange(1UL, 2UL, 3UL, max),
    Some((5UL, 0UL)),
  ).unwrap()
  assert_eq(max_end, { group: 3UL, object: 0UL, })
}
