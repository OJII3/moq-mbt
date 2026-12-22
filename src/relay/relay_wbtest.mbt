///|
test "canonical track keys preserve namespace fields and exact bytes" {
  let split_a = @protocol.TrackName::{
    namespace_fields: [b"ab", b"c"],
    name: b"x",
  }
  let split_b = @protocol.TrackName::{
    namespace_fields: [b"a", b"bc"],
    name: b"x",
  }
  let joined = @protocol.TrackName::{ namespace_fields: [b"ab/c"], name: b"x", }
  assert_true(track_key(split_a) != track_key(split_b))
  assert_true(track_key(split_a) != track_key(joined))
  let same = @protocol.TrackName::{
    namespace_fields: [b"ab", b"c"],
    name: b"x",
  }
  assert_eq(track_key(split_a), track_key(same))
  let binary = @protocol.TrackName::{
    namespace_fields: [b"\xff"],
    name: b"\x00",
  }
  assert_true(track_key(split_a) != track_key(binary))
}

///|
test "track cache deduplicates, tracks tail, and filters half-open ranges" {
  let cache = TrackCache::new()
  cache.put({
    group_id: 0UL,
    subgroup_id: 0UL,
    object_id: 0UL,
    publisher_priority: 128,
    properties: b"",
    payload: b"first",
  })
  cache.put({
    group_id: 0UL,
    subgroup_id: 0UL,
    object_id: 1UL,
    publisher_priority: 128,
    properties: b"",
    payload: b"second",
  })
  cache.put({
    group_id: 1UL,
    subgroup_id: 2UL,
    object_id: 0UL,
    publisher_priority: 64,
    properties: b"p",
    payload: b"third",
  })
  cache.put({
    group_id: 0UL,
    subgroup_id: 0UL,
    object_id: 0UL,
    publisher_priority: 128,
    properties: b"",
    payload: b"updated",
  })
  assert_eq(cache.objects.length(), 3)
  assert_eq(
    cache.objects.get(cache_object_key(0UL, 0UL)).unwrap().payload,
    b"updated",
  )
  assert_eq(cache.tail, Some((1UL, 0UL)))

  let start = @protocol.FetchLocation::{ group: 0UL, object: 0UL, }
  let end_of_group_zero = @protocol.FetchLocation::{ group: 0UL, object: 0UL, }
  let group_zero = cache.range_objects(start, end_of_group_zero, false)
  assert_eq(group_zero.map(fn(object) { object.object_id }), [0UL, 1UL])
  assert_eq(cache.max_location(start, end_of_group_zero), Some((0UL, 1UL)))

  let end_before_group_one = @protocol.FetchLocation::{
    group: 1UL,
    object: 1UL,
  }
  let all = cache.range_objects(start, end_before_group_one, true)
  assert_eq(all.map(fn(object) { (object.group_id, object.object_id) }), [
    (1UL, 0UL),
    (0UL, 0UL),
    (0UL, 1UL),
  ])

  let start_late = @protocol.FetchLocation::{ group: 0UL, object: 1UL, }
  let rest = cache.range_objects(start_late, end_before_group_one, false)
  assert_eq(rest.map(fn(object) { (object.group_id, object.object_id) }), [
    (0UL, 1UL),
    (1UL, 0UL),
  ])
  assert_eq(
    cache.max_location(start_late, end_before_group_one),
    Some((1UL, 0UL)),
  )
}

///|
test "parameter helpers decode fetch order, rendezvous timeout, and fill order" {
  let descending : Array[@protocol.MessageParameter] = [
    { kind: 0x22UL, value: Byte(2), },
  ]
  let ascending : Array[@protocol.MessageParameter] = [
    { kind: 0x22UL, value: Byte(1), },
  ]
  assert_true(fetch_group_order_descending(descending))
  assert_false(fetch_group_order_descending(ascending))
  let descending_fill : Array[@protocol.MessageParameter] = [
    { kind: 0x23UL, value: FillParameters(descending), },
  ]
  let ascending_fill : Array[@protocol.MessageParameter] = [
    { kind: 0x23UL, value: FillParameters(ascending), },
  ]
  assert_true(fill_descending_from_parameters(descending_fill))
  assert_false(fill_descending_from_parameters(ascending_fill))
  let rendezvous : Array[@protocol.MessageParameter] = [
    { kind: 0x04UL, value: VarInt(1500UL), },
  ]
  assert_eq(rendezvous_timeout_ms(rendezvous), Some(1500UL))
  assert_eq(rendezvous_timeout_ms(ascending), None)
}

///|
test "relay setup advertises the relay options in ascending order" {
  let setup = relay_setup()
  assert_eq(setup.options.length(), 2)
  assert_eq(setup.options[0].kind, 6UL)
  assert_eq(setup.options[0].value, Integer(64UL))
  assert_eq(setup.options[1].kind, 7UL)
  assert_eq(setup.options[1].value, Data(b"moq-mbt-relay/0.7.0"))
}
