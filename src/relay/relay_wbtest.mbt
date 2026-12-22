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

///|
test "canonical namespace keys preserve field splits and byte content" {
  let split_a = @protocol.TrackNamespace::{ fields: [b"ab", b"c"], }
  let split_b = @protocol.TrackNamespace::{ fields: [b"a", b"bc"], }
  let joined = @protocol.TrackNamespace::{ fields: [b"ab/c"], }
  assert_true(namespace_key(split_a) != namespace_key(split_b))
  assert_true(namespace_key(split_a) != namespace_key(joined))
  let same = @protocol.TrackNamespace::{ fields: [b"ab", b"c"], }
  assert_eq(namespace_key(split_a), namespace_key(same))
  let binary = @protocol.TrackNamespace::{ fields: [b"\xff", b"\x00"], }
  assert_true(namespace_key(split_a) != namespace_key(binary))
}

///|
test "namespace hub keeps a namespace until every publisher ref is removed" {
  let hub = HubNamespace::{
    track_namespace: { fields: [b"example", b"room"], },
    publishers: [],
  }
  hub.add_publisher(1L, RequestId(2UL))
  hub.add_publisher(2L, RequestId(4UL))
  hub.add_publisher(1L, RequestId(2UL))
  assert_eq(hub.publishers.length(), 2)
  assert_false(hub.remove_publisher(1L, RequestId(6UL)))
  assert_eq(hub.publishers.length(), 2)
  assert_true(hub.remove_publisher(1L, RequestId(2UL)))
  assert_eq(hub.publishers.length(), 1)
  assert_false(hub.publishers.is_empty())
  assert_true(hub.remove_publisher(2L, RequestId(4UL)))
  assert_true(hub.publishers.is_empty())
}

///|
test "namespace and track prefix matching preserve exact field boundaries" {
  let prefix = @protocol.TrackNamespace::{ fields: [b"moq-test", b"interop"], }
  let child = @protocol.TrackNamespace::{
    fields: [b"moq-test", b"interop", b"child"],
  }
  let sibling = @protocol.TrackNamespace::{ fields: [b"moq-test", b"other"], }
  let split_prefix = @protocol.TrackNamespace::{
    fields: [b"moq-test", b"inter", b"op"],
  }
  assert_true(namespace_has_prefix(child, prefix))
  assert_false(namespace_has_prefix(sibling, prefix))
  assert_false(namespace_has_prefix(child, split_prefix))
  assert_true(namespace_prefixes_overlap(child, prefix))
  assert_false(namespace_prefixes_overlap(child, sibling))
  let track = @protocol.TrackName::{
    namespace_fields: child.fields,
    name: b"track",
  }
  assert_true(track_has_namespace_prefix(track, prefix))
  assert_false(track_has_namespace_prefix(track, sibling))
}

///|
test "outgoing publish tracking deduplicates active publishes per track" {
  let publishes : Map[@session.RequestId, OutgoingPublish] = Map([])
  let state = OutgoingPublish::{
    track_key: "track-a",
    track: { namespace_fields: [b"demo"], name: b"video", },
    track_alias: TrackAlias(1UL),
    subscribe_tracks_request_id: RequestId(0UL),
    request_stream: None,
    accepted: false,
    link_created: false,
    link_id: None,
  }
  publishes[RequestId(1UL)] = state
  assert_true(outgoing_publish_map_has_track(publishes, "track-a"))
  assert_false(outgoing_publish_map_has_track(publishes, "track-b"))
  publishes.remove(RequestId(1UL))
  assert_false(outgoing_publish_map_has_track(publishes, "track-a"))
}

///|
test "relay excludes a track from subscribers that publish it themselves" {
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"camera",
  }
  let hub = HubTrack::{
    track,
    properties: b"",
    publishers: [],
    links: [],
    cache: TrackCache::new(),
  }
  assert_false(relay_track_can_be_pushed_to(hub, 1L))
  hub.publishers.push({ connection_id: 1L, request_id: RequestId(2UL), })
  assert_false(relay_track_can_be_pushed_to(hub, 1L))
  assert_true(relay_track_can_be_pushed_to(hub, 2L))
  hub.publishers.push({ connection_id: 2L, request_id: RequestId(4UL), })
  assert_false(relay_track_can_be_pushed_to(hub, 1L))
  assert_false(relay_track_can_be_pushed_to(hub, 2L))
}

///|
test "track status response reports track properties and cached tail" {
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let hub = HubTrack::{
    track,
    properties: b"\x01\x02",
    publishers: [],
    links: [],
    cache: TrackCache::new(),
  }
  let empty = track_status_response(hub)
  assert_true(empty.parameters.is_empty())
  assert_eq(empty.properties, b"\x01\x02")
  hub.cache.put({
    group_id: 2UL,
    subgroup_id: 0UL,
    object_id: 5UL,
    publisher_priority: 128,
    properties: b"",
    payload: b"object",
  })
  let response = track_status_response(hub)
  assert_eq(response.parameters, [{ kind: 0x09UL, value: Location(2UL, 5UL), }])
  assert_eq(response.properties, b"\x01\x02")
}

///|
test "accepted outgoing publish lookup ignores pending publishes" {
  let publishes : Map[@session.RequestId, OutgoingPublish] = Map([])
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  publishes[RequestId(1UL)] = {
    track_key: "track-a",
    track,
    track_alias: TrackAlias(1UL),
    subscribe_tracks_request_id: RequestId(0UL),
    request_stream: None,
    accepted: false,
    link_created: false,
    link_id: None,
  }
  assert_true(outgoing_publish_map_accepted(publishes, "track-a") is None)
  publishes[RequestId(1UL)].accepted = true
  assert_eq(
    outgoing_publish_map_accepted(publishes, "track-a"),
    Some((RequestId(1UL), TrackAlias(1UL))),
  )
  assert_true(outgoing_publish_map_accepted(publishes, "track-b") is None)
}
