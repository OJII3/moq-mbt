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
  let cache = TrackCache::with_limits(
    RelayConfig::default().max_cache_bytes_per_track,
    RelayConfig::default().max_cached_objects_per_track,
  )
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
  assert_eq(test_max_location(group_zero), Some((0UL, 1UL)))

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
  assert_eq(test_max_location(rest), Some((1UL, 0UL)))
}

///|
fn test_max_location(objects : Array[CachedObject]) -> (UInt64, UInt64)? {
  let mut result : (UInt64, UInt64)? = None
  for object in objects {
    result = match result {
      None => Some((object.group_id, object.object_id))
      Some((group_id, object_id)) =>
        if object.group_id > group_id ||
          (object.group_id == group_id && object.object_id > object_id) {
          Some((object.group_id, object.object_id))
        } else {
          Some((group_id, object_id))
        }
    }
  }
  result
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
  let setup = relay_setup(RelayConfig::default())
  assert_eq(setup.options.length(), 2)
  assert_eq(setup.options[0].kind, 6UL)
  assert_eq(setup.options[0].value, Integer(64UL))
  assert_eq(setup.options[1].kind, 7UL)
  assert_eq(
    setup.options[1].value,
    Data(@protocol.implementation_name_bytes("moq-mbt-relay")),
  )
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
    deadline_ms: None,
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
    creation_seq: 0UL,
    properties: b"",
    parameters: [],
    publishers: [],
    links: [],
    cache: TrackCache::with_limits(
      RelayConfig::default().max_cache_bytes_per_track,
      RelayConfig::default().max_cached_objects_per_track,
    ),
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
    creation_seq: 0UL,
    properties: b"\x01\x02",
    parameters: [],
    publishers: [],
    links: [],
    cache: TrackCache::with_limits(
      RelayConfig::default().max_cache_bytes_per_track,
      RelayConfig::default().max_cached_objects_per_track,
    ),
  }
  let empty = track_status_response(hub, [])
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
  let response = track_status_response(hub, [])
  assert_eq(response.parameters, [{ kind: 0x09UL, value: Location(2UL, 5UL), }])
  assert_eq(response.properties, b"\x01\x02")
  let hidden = track_status_response(hub, [{ kind: 0x35UL, value: Byte(0), }])
  assert_eq(hidden.parameters, [{ kind: 0x09UL, value: Location(2UL, 5UL), }])
  assert_eq(hidden.properties, b"")
  assert_eq(fetch_track_properties(hub, []), b"\x01\x02")
  assert_eq(
    fetch_track_properties(hub, [{ kind: 0x35UL, value: Byte(0), }]),
    b"",
  )
}

///|
fn cached_test_object(
  group_id : UInt64,
  object_id : UInt64,
  payload : Bytes,
) -> CachedObject {
  {
    group_id,
    subgroup_id: 0UL,
    object_id,
    publisher_priority: 128,
    properties: b"",
    payload,
  }
}

///|
test "relay config defaults and bounded cache limits" {
  let config = RelayConfig::default()
  assert_eq(config.max_cache_bytes_per_track, 67108864UL)
  assert_eq(config.max_cached_objects_per_track, 65536UL)
  assert_eq(config.max_tracks, 1024UL)
  assert_eq(config.max_pending_subscriptions, 256UL)
  assert_eq(config.max_rendezvous_timeout_ms, 60000UL)
  assert_eq(config.max_buffered_bytes_per_destination, 16777216UL)
  assert_eq(config.max_connections, 1024UL)
  assert_eq(config.max_namespaces, 1024UL)
  assert_eq(config.max_upstream_fetch_jobs, 256UL)
  assert_eq(config.max_request_wait_ms, 60000UL)

  let count_bounded = TrackCache::with_limits(1024UL, 2UL)
  count_bounded.put(cached_test_object(0UL, 0UL, b"a"))
  count_bounded.put(cached_test_object(0UL, 1UL, b"b"))
  count_bounded.put(cached_test_object(0UL, 2UL, b"c"))
  assert_eq(count_bounded.objects.length(), 2)
  assert_true(count_bounded.objects.get(cache_object_key(0UL, 0UL)) is None)
  assert_true(count_bounded.objects.get(cache_object_key(0UL, 1UL)) is Some(_))
  assert_true(count_bounded.objects.get(cache_object_key(0UL, 2UL)) is Some(_))
  assert_eq(count_bounded.tail, Some((0UL, 2UL)))
  count_bounded.put(cached_test_object(0UL, 1UL, b"updated"))
  assert_eq(count_bounded.objects.length(), 2)
  assert_eq(
    count_bounded.objects.get(cache_object_key(0UL, 1UL)).unwrap().payload,
    b"updated",
  )
  count_bounded.clear()
  assert_true(count_bounded.objects.is_empty())
  assert_eq(count_bounded.bytes, 0UL)
  assert_eq(count_bounded.tail, None)

  let byte_bounded = TrackCache::with_limits(140UL, 100UL)
  byte_bounded.put(cached_test_object(0UL, 0UL, b"1234"))
  byte_bounded.put(cached_test_object(0UL, 1UL, b"1234"))
  assert_eq(byte_bounded.objects.length(), 2)
  assert_true(byte_bounded.bytes <= 140UL)
  byte_bounded.put(cached_test_object(0UL, 2UL, b"1234"))
  assert_eq(byte_bounded.objects.length(), 2)
  assert_true(byte_bounded.bytes <= 140UL)
  assert_true(byte_bounded.objects.get(cache_object_key(0UL, 0UL)) is None)
  assert_true(byte_bounded.objects.get(cache_object_key(0UL, 1UL)) is Some(_))
  assert_true(byte_bounded.objects.get(cache_object_key(0UL, 2UL)) is Some(_))

  let oversized = TrackCache::with_limits(100UL, 10UL)
  oversized.put(cached_test_object(0UL, 0UL, b"1234"))
  assert_eq(oversized.objects.length(), 1)
  oversized.put(cached_test_object(0UL, 1UL, Bytes::make(100, b'x')))
  assert_eq(oversized.objects.length(), 1)
  assert_true(oversized.objects.get(cache_object_key(0UL, 0UL)) is Some(_))
  assert_true(oversized.objects.get(cache_object_key(0UL, 1UL)) is None)
  assert_eq(oversized.tail, Some((0UL, 1UL)))
}

///|
test "track cache treats an overwrite as the newest fifo entry" {
  let cache = TrackCache::with_limits(200UL, 100UL)
  cache.put(cached_test_object(0UL, 0UL, b"1234"))
  cache.put(cached_test_object(0UL, 1UL, b"1234"))
  assert_eq(cache.bytes, 136UL)
  cache.put(cached_test_object(0UL, 0UL, Bytes::make(100, b'x')))
  assert_eq(cache.objects.length(), 1)
  assert_true(cache.objects.get(cache_object_key(0UL, 0UL)) is Some(_))
  assert_true(cache.objects.get(cache_object_key(0UL, 1UL)) is None)
  assert_eq(cache.bytes, 164UL)
  assert_true(cache.bytes <= cache.max_bytes)
}

///|
test "hub track with a retained tail is not removable when empty" {
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let empty = HubTrack::{
    track,
    creation_seq: 0UL,
    properties: b"",
    parameters: [],
    publishers: [],
    links: [],
    cache: TrackCache::with_limits(
      RelayConfig::default().max_cache_bytes_per_track,
      RelayConfig::default().max_cached_objects_per_track,
    ),
  }
  assert_true(hub_track_is_removable(empty))

  let with_tail = HubTrack::{
    track,
    creation_seq: 0UL,
    properties: b"",
    parameters: [],
    publishers: [],
    links: [],
    cache: TrackCache::with_limits(0UL, 10UL),
  }
  with_tail.cache.put(cached_test_object(0UL, 0UL, b"latest"))
  assert_true(with_tail.cache.objects.is_empty())
  assert_eq(with_tail.cache.tail, Some((0UL, 0UL)))
  assert_false(hub_track_is_removable(with_tail))
}

///|
fn fetch_emission_test_repr(
  emission : FetchEmission,
) -> (Int32, UInt64, UInt64) {
  match emission {
    FetchEmissionObject(object) => (0, object.group_id, object.object_id)
    FetchEmissionRangeEnd(range) => (1, range.group_id, range.object_id)
  }
}

///|
test "fetch range plan emits unknown markers for ascending gaps" {
  let start = @protocol.FetchLocation::{ group: 0UL, object: 0UL, }
  let end = @protocol.FetchLocation::{ group: 1UL, object: 1UL, }
  let plan = plan_fetch_range(
    [
      cached_test_object(1UL, 0UL, b"one"),
      cached_test_object(0UL, 2UL, b"two"),
      cached_test_object(0UL, 0UL, b"zero"),
    ],
    start,
    end,
    false,
  )
  let expected : Array[(Int32, UInt64, UInt64)] = [
    (0, 0UL, 0UL),
    (1, 0UL, 1UL),
    (0, 0UL, 2UL),
    (1, 0UL, 0xffffffffffffffffUL),
    (0, 1UL, 0UL),
  ]
  assert_eq(plan.map(fetch_emission_test_repr), expected)
  match plan[1] {
    FetchEmissionRangeEnd(range) => assert_eq(range.kind, EndOfUnknownRange)
    _ => fail("expected an unknown range marker")
  }

  let partial = plan_fetch_range(
    [cached_test_object(0UL, 2UL, b"two")],
    start,
    { group: 0UL, object: 4UL, },
    false,
  )
  let partial_expected : Array[(Int32, UInt64, UInt64)] = [
    (1, 0UL, 1UL),
    (0, 0UL, 2UL),
    (1, 0UL, 3UL),
  ]
  assert_eq(partial.map(fetch_emission_test_repr), partial_expected)

  let empty = plan_fetch_range([], start, { group: 0UL, object: 2UL, }, false)
  let empty_expected : Array[(Int32, UInt64, UInt64)] = [(1, 0UL, 1UL)]
  assert_eq(empty.map(fetch_emission_test_repr), empty_expected)
}

///|
test "fetch range plan emits unknown markers for descending gaps" {
  let start = @protocol.FetchLocation::{ group: 0UL, object: 5UL, }
  let end = @protocol.FetchLocation::{ group: 2UL, object: 4UL, }
  let plan = plan_fetch_range(
    [
      cached_test_object(0UL, 5UL, b"zero-five"),
      cached_test_object(1UL, 0UL, b"one-zero"),
      cached_test_object(1UL, 7UL, b"one-seven"),
      cached_test_object(2UL, 1UL, b"two-one"),
    ],
    start,
    end,
    true,
  )
  let expected : Array[(Int32, UInt64, UInt64)] = [
    (1, 2UL, 0UL),
    (0, 2UL, 1UL),
    (1, 2UL, 3UL),
    (0, 1UL, 0UL),
    (1, 1UL, 6UL),
    (0, 1UL, 7UL),
    (1, 1UL, 0xffffffffffffffffUL),
    (0, 0UL, 5UL),
    (1, 0UL, 0xffffffffffffffffUL),
  ]
  assert_eq(plan.map(fetch_emission_test_repr), expected)

  let same_group = plan_fetch_range(
    [
      cached_test_object(0UL, 2UL, b"two"),
      cached_test_object(0UL, 4UL, b"four"),
    ],
    { group: 0UL, object: 2UL, },
    { group: 0UL, object: 5UL, },
    true,
  )
  let same_expected : Array[(Int32, UInt64, UInt64)] = [
    (0, 0UL, 2UL),
    (1, 0UL, 3UL),
    (0, 0UL, 4UL),
  ]
  assert_eq(same_group.map(fetch_emission_test_repr), same_expected)
}

///|
test "fetch end location clamps to the largest object" {
  let start = @protocol.FetchLocation::{ group: 0UL, object: 0UL, }
  let requested = @protocol.FetchLocation::{ group: 1UL, object: 2UL, }
  assert_eq(
    clamp_fetch_end_location(start, requested, Some((0UL, 1UL))),
    Some({ group: 0UL, object: 1UL, }),
  )
  assert_eq(
    clamp_fetch_end_location(start, requested, Some((2UL, 0UL))),
    Some({ group: 1UL, object: 1UL, }),
  )
  assert_eq(clamp_fetch_end_location(start, requested, None), None)
  assert_eq(
    clamp_fetch_end_location(
      { group: 1UL, object: 0UL, },
      requested,
      Some((0UL, 5UL)),
    ),
    None,
  )
  assert_eq(fetch_internal_end({ group: 1UL, object: 1UL, }), {
    group: 1UL,
    object: 2UL,
  })
  assert_eq(fetch_internal_end({ group: 1UL, object: 0xffffffffffffffffUL, }), {
    group: 1UL,
    object: 0UL,
  })
}

///|
test "publish scope filter keeps allowed parameters in order" {
  let parameters : Array[@protocol.MessageParameter] = [
    { kind: 0x02UL, value: VarInt(1UL), },
    { kind: 0x04UL, value: VarInt(500UL), },
    { kind: 0x06UL, value: VarInt(2UL), },
    { kind: 0x10UL, value: Byte(1), },
    { kind: 0x20UL, value: Byte(4), },
    { kind: 0x21UL, value: LocationFilter(Unfiltered), },
    { kind: 0x22UL, value: Byte(2), },
    { kind: 0x23UL, value: FillParameters([]), },
    { kind: 0x25UL, value: Byte(0), },
    { kind: 0x35UL, value: Byte(0), },
  ]
  assert_eq(
    publish_scope_parameters(parameters).map(fn(parameter) { parameter.kind }),
    [0x02UL, 0x06UL, 0x10UL, 0x20UL, 0x21UL, 0x22UL],
  )
}

///|
test "subscribe tracks publish filter strips authorization tokens" {
  let parameters : Array[@protocol.MessageParameter] = [
    { kind: 0x02UL, value: VarInt(1UL), },
    { kind: 0x03UL, value: Data(b"token"), },
    { kind: 0x06UL, value: VarInt(2UL), },
    { kind: 0x08UL, value: VarInt(3UL), },
    { kind: 0x09UL, value: Location(4UL, 5UL), },
    { kind: 0x10UL, value: Byte(1), },
    { kind: 0x20UL, value: Byte(4), },
    { kind: 0x21UL, value: LocationFilter(Unfiltered), },
    { kind: 0x22UL, value: Byte(2), },
    { kind: 0x25UL, value: Byte(0), },
  ]
  assert_eq(
    subscribe_tracks_publish_parameters(parameters).map(fn(parameter) {
      parameter.kind
    }),
    [0x02UL, 0x06UL, 0x08UL, 0x09UL, 0x10UL, 0x20UL, 0x21UL, 0x22UL],
  )
  assert_eq(
    publish_scope_parameters(parameters).map(fn(parameter) { parameter.kind }),
    [0x02UL, 0x03UL, 0x06UL, 0x08UL, 0x09UL, 0x10UL, 0x20UL, 0x21UL, 0x22UL],
  )
}

///|
test "hub track metadata replacement clears retained cache" {
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let old_parameter = @protocol.MessageParameter::{
    kind: 0x20UL,
    value: Byte(1),
  }
  let new_parameter = @protocol.MessageParameter::{
    kind: 0x06UL,
    value: VarInt(5UL),
  }
  let hub = HubTrack::{
    track,
    creation_seq: 0UL,
    properties: b"\x01\x02",
    parameters: [old_parameter],
    publishers: [],
    links: [],
    cache: TrackCache::with_limits(
      RelayConfig::default().max_cache_bytes_per_track,
      RelayConfig::default().max_cached_objects_per_track,
    ),
  }
  hub.cache.put(cached_test_object(0UL, 0UL, b"cached"))
  hub.set_published_metadata_and_clear_cache(b"\x02\x2a", [new_parameter])
  assert_eq(hub.properties, b"\x02\x2a")
  assert_eq(hub.parameters, [new_parameter])
  assert_true(hub.cache.objects.is_empty())
  assert_eq(hub.cache.tail, None)
}

///|
test "subscribe tracks registration carries include properties and push parameters" {
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let hidden = subscribe_tracks_registration(
    RequestId(0UL),
    StreamId(30),
    prefix,
    [
      { kind: 0x03UL, value: Data(b"token"), },
      { kind: 0x04UL, value: VarInt(100UL), },
      { kind: 0x06UL, value: VarInt(2UL), },
      { kind: 0x08UL, value: VarInt(3UL), },
      { kind: 0x09UL, value: Location(4UL, 5UL), },
      { kind: 0x10UL, value: Byte(1), },
      { kind: 0x21UL, value: LocationFilter(Unfiltered), },
      { kind: 0x22UL, value: Byte(2), },
      { kind: 0x20UL, value: Byte(4), },
      { kind: 0x23UL, value: FillParameters([]), },
      { kind: 0x35UL, value: Byte(0), },
    ],
  )
  assert_false(hidden.include_properties)
  assert_eq(
    outgoing_publish_parameters(hidden).map(fn(parameter) { parameter.kind }),
    [0x06UL, 0x08UL, 0x09UL, 0x10UL, 0x21UL, 0x22UL, 0x20UL],
  )
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let hub = HubTrack::{
    track,
    creation_seq: 0UL,
    properties: b"\x02\x2a",
    parameters: [],
    publishers: [],
    links: [],
    cache: TrackCache::with_limits(
      RelayConfig::default().max_cache_bytes_per_track,
      RelayConfig::default().max_cached_objects_per_track,
    ),
  }
  assert_eq(outgoing_publish_properties(hidden, hub), b"")
  let shown = subscribe_tracks_registration(
    RequestId(1UL),
    StreamId(32),
    prefix,
    [{ kind: 0x35UL, value: Byte(1), }],
  )
  assert_true(shown.include_properties)
  assert_eq(outgoing_publish_properties(shown, hub), b"\x02\x2a")
}

///|
test "direct subscription helpers detect links and pending requests" {
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let direct = SubscriberLink::{
    id: 1L,
    connection_id: 7L,
    subscription_stream: StreamId(40),
    track_key: "track-a",
    track_alias: TrackAlias(1UL),
    kind: RegisteredSubscription,
    stopping: false,
    retry_on_timer: false,
    retry_delay_ms: 0UL,
    retry_due_ms: 0UL,
    active: true,
    done_sent: false,
    active_targets: {},
    fill_pending: 0,
    pending_done: None,
  }
  let links : Map[Int64, SubscriberLink] = Map([])
  links[1L] = direct
  assert_true(links_hold_direct_subscription(links, "track-a"))
  assert_false(links_hold_direct_subscription(links, "track-b"))
  direct.active = false
  assert_false(links_hold_direct_subscription(links, "track-a"))
  direct.active = true
  direct.done_sent = true
  assert_false(links_hold_direct_subscription(links, "track-a"))
  direct.done_sent = false
  links[1L] = { ..direct, kind: OutgoingPublishSubscription(RequestId(2UL)), }
  assert_false(links_hold_direct_subscription(links, "track-a"))

  let pending = [
    PendingSubscription::{
      connection_id: 7L,
      token: @session.InboundRequest::new(1UL, 40),
      track,
      track_key: "track-a",
      deadline_ms: 0UL,
      fill_descending: false,
    },
  ]
  assert_true(pending_subscriptions_hold_track(pending, 7L, "track-a"))
  assert_false(pending_subscriptions_hold_track(pending, 8L, "track-a"))
  assert_false(pending_subscriptions_hold_track(pending, 7L, "track-b"))
}

///|
test "fetch update parameters accept only Draft 22 FetchUpdate kinds" {
  assert_true(fetch_update_parameters_supported([]))
  assert_true(
    fetch_update_parameters_supported([
      { kind: 0x03UL, value: Data(b"token"), },
      { kind: 0x20UL, value: Byte(4), },
    ]),
  )
  assert_false(
    fetch_update_parameters_supported([
      { kind: 0x21UL, value: LocationFilter(Unfiltered), },
    ]),
  )
}

///|
test "upstream fetch parameters preserve fetch scope and strip message-scoped kinds" {
  let parameters : Array[@protocol.MessageParameter] = [
    { kind: 0x02UL, value: VarInt(1UL), },
    { kind: 0x03UL, value: Data(b"token"), },
    { kind: 0x04UL, value: VarInt(100UL), },
    { kind: 0x0aUL, value: Byte(1), },
    { kind: 0x10UL, value: Byte(1), },
    { kind: 0x20UL, value: Byte(4), },
    { kind: 0x21UL, value: LocationFilter(Unfiltered), },
    { kind: 0x22UL, value: Byte(2), },
    { kind: 0x23UL, value: FillParameters([]), },
    { kind: 0x25UL, value: Byte(0), },
    { kind: 0x26UL, value: Byte(0), },
    { kind: 0x27UL, value: Byte(0), },
    { kind: 0x28UL, value: Byte(0), },
    { kind: 0x29UL, value: Byte(0), },
    { kind: 0x35UL, value: Byte(0), },
  ]
  assert_eq(
    upstream_fetch_parameters(parameters).map(fn(parameter) { parameter.kind }),
    [0x03UL, 0x0aUL, 0x20UL, 0x22UL, 0x25UL, 0x26UL, 0x27UL, 0x28UL, 0x35UL],
  )
}

///|
test "fetch upstream trigger prefers upstream only for uncovered ranges" {
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let hub = HubTrack::{
    track,
    creation_seq: 0UL,
    properties: b"",
    parameters: [],
    publishers: [],
    links: [],
    cache: TrackCache::with_limits(
      RelayConfig::default().max_cache_bytes_per_track,
      RelayConfig::default().max_cached_objects_per_track,
    ),
  }
  let start = @protocol.FetchLocation::{ group: 0UL, object: 0UL, }
  let end_before_tail = @protocol.FetchLocation::{ group: 0UL, object: 6UL, }
  let end_after_tail = @protocol.FetchLocation::{ group: 0UL, object: 7UL, }
  assert_true(fetch_request_needs_upstream(hub, start, end_after_tail, true))
  assert_false(fetch_request_needs_upstream(hub, start, end_after_tail, false))
  hub.cache.put(cached_test_object(0UL, 0UL, b"zero"))
  hub.cache.put(cached_test_object(0UL, 5UL, b"five"))
  assert_eq(hub.cache.oldest_location(), Some((0UL, 0UL)))
  assert_false(fetch_request_needs_upstream(hub, start, end_before_tail, true))
  assert_true(fetch_request_needs_upstream(hub, start, end_after_tail, true))
  let gap_start = @protocol.FetchLocation::{ group: 0UL, object: 1UL, }
  let gap_end = @protocol.FetchLocation::{ group: 0UL, object: 2UL, }
  assert_true(fetch_request_needs_upstream(hub, gap_start, gap_end, true))
  let early_hub = HubTrack::{
    track,
    creation_seq: 0UL,
    properties: b"",
    parameters: [],
    publishers: [],
    links: [],
    cache: TrackCache::with_limits(
      RelayConfig::default().max_cache_bytes_per_track,
      RelayConfig::default().max_cached_objects_per_track,
    ),
  }
  early_hub.cache.put(cached_test_object(1UL, 0UL, b"one-zero"))
  let before_start = @protocol.FetchLocation::{ group: 0UL, object: 5UL, }
  let before_end = @protocol.FetchLocation::{ group: 1UL, object: 1UL, }
  assert_true(
    fetch_request_needs_upstream(early_hub, before_start, before_end, true),
  )
  assert_false(
    fetch_request_needs_upstream(early_hub, before_start, before_end, false),
  )
}

///|
test "upstream fetch response preserves bounds and filters properties and end-of-track" {
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let hub = HubTrack::{
    track,
    creation_seq: 0UL,
    properties: b"\x01\x02",
    parameters: [],
    publishers: [],
    links: [],
    cache: TrackCache::with_limits(
      RelayConfig::default().max_cache_bytes_per_track,
      RelayConfig::default().max_cached_objects_per_track,
    ),
  }
  let response = @protocol.FetchOkMessage::{
    end_of_track: 1,
    end_location: { group: 0UL, object: 5UL, },
    parameters: [],
    track_properties: b"\x03\x04",
  }
  let shown = upstream_fetch_ok_for_downstream(response, [], hub)
  assert_eq(shown.end_location, { group: 0UL, object: 5UL, })
  assert_eq(shown.end_of_track, 1)
  assert_eq(shown.track_properties, b"\x03\x04")
  let hidden = upstream_fetch_ok_for_downstream(
    response,
    [{ kind: 0x35UL, value: Byte(0), }],
    hub,
  )
  assert_eq(hidden.end_location, response.end_location)
  assert_eq(hidden.track_properties, b"")
  hub.publishers.push({ connection_id: 1L, request_id: RequestId(2UL), })
  hub.publishers.push({ connection_id: 2L, request_id: RequestId(4UL), })
  let multi_publisher = upstream_fetch_ok_for_downstream(response, [], hub)
  assert_eq(multi_publisher.end_of_track, 0)
  hub.cache.put(cached_test_object(0UL, 6UL, b"later"))
  let inconsistent = upstream_fetch_ok_for_downstream(response, [], hub)
  assert_eq(inconsistent.end_of_track, 0)
  let not_end = upstream_fetch_ok_for_downstream(
    { ..response, end_of_track: 0, },
    [],
    hub,
  )
  assert_eq(not_end.end_of_track, 0)
}
