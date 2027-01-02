///|
fn only_track_link(track : HubTrack) -> SubscriberLink {
  let keys = sorted_int64_keys(track.links)
  track.links[keys[0]]
}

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
    subgroup_id: Some(0UL),
    object_id: 0UL,
    publisher_priority: 128,
    properties: b"",
    payload: b"first",
    expires_at_ms: None,
    datagram: false,
  })
  cache.put({
    group_id: 0UL,
    subgroup_id: Some(0UL),
    object_id: 1UL,
    publisher_priority: 128,
    properties: b"",
    payload: b"second",
    expires_at_ms: None,
    datagram: false,
  })
  cache.put({
    group_id: 1UL,
    subgroup_id: Some(2UL),
    object_id: 0UL,
    publisher_priority: 64,
    properties: b"p",
    payload: b"third",
    expires_at_ms: None,
    datagram: false,
  })
  cache.put({
    group_id: 0UL,
    subgroup_id: Some(0UL),
    object_id: 0UL,
    publisher_priority: 128,
    properties: b"",
    payload: b"updated",
    expires_at_ms: None,
    datagram: false,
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
  let descending : Array[@protocol.MessageParameter] = [GroupOrder(Descending)]
  let ascending : Array[@protocol.MessageParameter] = [GroupOrder(Ascending)]
  assert_true(fetch_group_order_descending(descending))
  assert_false(fetch_group_order_descending(ascending))
  let descending_fill : Array[@protocol.MessageParameter] = [
    FillParameters(descending),
  ]
  let ascending_fill : Array[@protocol.MessageParameter] = [
    FillParameters(ascending),
  ]
  assert_true(fill_descending_from_parameters(descending_fill, b""))
  assert_false(fill_descending_from_parameters(ascending_fill, b""))
  let rendezvous : Array[@protocol.MessageParameter] = [
    RendezvousTimeout(1500UL),
  ]
  assert_eq(rendezvous_timeout_ms(rendezvous), Some(1500UL))
  assert_eq(rendezvous_timeout_ms(ascending), None)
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
    subscriber_priority: 128,
    group_order: Ascending,
    forward: true,
    request_stream: None,
    accepted: false,
    link_created: false,
    link_id: None,
    deadline_ms: None,
    malformed: false,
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
    upstream_by_connection: {},
    largest_object: None,
    links: {},
    sorted_link_cache: None,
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
    upstream_by_connection: {},
    largest_object: None,
    links: {},
    sorted_link_cache: None,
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
    subgroup_id: Some(0UL),
    object_id: 5UL,
    publisher_priority: 128,
    properties: b"",
    payload: b"object",
    expires_at_ms: None,
    datagram: false,
  })
  ignore(hub.advance_largest_object(2UL, 5UL))
  let response = track_status_response(hub, [])
  assert_eq(response.parameters, [LargestObject(2UL, 5UL)])
  assert_eq(response.properties, b"\x01\x02")
  let hidden = track_status_response(hub, [IncludeProperties(false)])
  assert_eq(hidden.parameters, [LargestObject(2UL, 5UL)])
  assert_eq(hidden.properties, b"")
  assert_eq(fetch_track_properties(hub, []), b"\x01\x02")
  assert_eq(fetch_track_properties(hub, [IncludeProperties(false)]), b"")
}

///|
fn cached_test_object(
  group_id : UInt64,
  object_id : UInt64,
  payload : Bytes,
) -> CachedObject {
  {
    group_id,
    subgroup_id: Some(0UL),
    object_id,
    publisher_priority: 128,
    properties: b"",
    payload,
    expires_at_ms: None,
    datagram: false,
  }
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
    upstream_by_connection: {},
    largest_object: None,
    links: {},
    sorted_link_cache: None,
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
    upstream_by_connection: {},
    largest_object: None,
    links: {},
    sorted_link_cache: None,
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
    EndOfUnknownRange,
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
    EndOfUnknownRange,
  )
  let partial_expected : Array[(Int32, UInt64, UInt64)] = [
    (1, 0UL, 1UL),
    (0, 0UL, 2UL),
    (1, 0UL, 3UL),
  ]
  assert_eq(partial.map(fetch_emission_test_repr), partial_expected)

  let empty = plan_fetch_range(
    [],
    start,
    { group: 0UL, object: 2UL, },
    false,
    EndOfUnknownRange,
  )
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
    EndOfUnknownRange,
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
    EndOfUnknownRange,
  )
  let same_expected : Array[(Int32, UInt64, UInt64)] = [
    (0, 0UL, 2UL),
    (1, 0UL, 3UL),
    (0, 0UL, 4UL),
  ]
  assert_eq(same_group.map(fetch_emission_test_repr), same_expected)
}

///|
test "hub largest object advances only to a greater location" {
  let hub = HubTrack::{
    track: { namespace_fields: [b"demo"], name: b"video", },
    creation_seq: 0UL,
    properties: b"",
    parameters: [],
    publishers: [],
    upstream_by_connection: {},
    largest_object: None,
    links: {},
    sorted_link_cache: None,
    cache: TrackCache::with_limits(0UL, 0UL),
  }
  assert_true(hub.advance_largest_object(0UL, 0UL))
  assert_true(hub.advance_largest_object(2UL, 0UL))
  assert_true(hub.advance_largest_object(2UL, 1UL))
  assert_false(hub.advance_largest_object(2UL, 1UL))
  assert_false(hub.advance_largest_object(1UL, 9UL))
  assert_eq(hub.largest_object, Some((2UL, 1UL)))
}

///|
test "fetch end location clamps to the largest object" {
  let start = @protocol.FetchLocation::{ group: 0UL, object: 0UL, }
  let requested = @protocol.FetchLocation::{ group: 1UL, object: 2UL, }
  assert_eq(
    @protocol.fetch_clamped_end_location(
      start,
      requested,
      Some({ group: 0UL, object: 1UL, }),
    ),
    Some({ group: 0UL, object: 1UL, }),
  )
  assert_eq(
    @protocol.fetch_clamped_end_location(
      start,
      requested,
      Some({ group: 2UL, object: 0UL, }),
    ),
    Some({ group: 1UL, object: 1UL, }),
  )
  assert_eq(@protocol.fetch_clamped_end_location(start, requested, None), None)
  assert_eq(
    @protocol.fetch_clamped_end_location(
      { group: 1UL, object: 0UL, },
      requested,
      Some({ group: 0UL, object: 5UL, }),
    ),
    None,
  )
  assert_eq(@protocol.exclusive_end_point({ group: 1UL, object: 1UL, }), {
    group: 1UL,
    object: 2UL,
  })
  assert_eq(
    @protocol.exclusive_end_point({ group: 1UL, object: 0xffffffffffffffffUL, }),
    { group: 1UL, object: 0UL, },
  )
}

///|
test "publish scope filter keeps allowed parameters in order" {
  let parameters : Array[@protocol.MessageParameter] = [
    ObjectDeliveryTimeout(1UL),
    RendezvousTimeout(500UL),
    SubgroupDeliveryTimeout(2UL),
    Forward(true),
    SubscriberPriority(4),
    LocationFilter(Unfiltered),
    GroupOrder(Descending),
    FillParameters([]),
    SubgroupFilter(@protocol.RangeFilter::removal()),
    IncludeProperties(false),
  ]
  assert_eq(
    publish_scope_parameters(parameters).map(fn(parameter) { parameter.kind() }),
    [0x02UL, 0x06UL, 0x10UL, 0x20UL, 0x21UL, 0x22UL],
  )
}

///|
test "subscribe tracks publish filter strips authorization tokens" {
  let parameters : Array[@protocol.MessageParameter] = [
    ObjectDeliveryTimeout(1UL),
    AuthorizationToken(UseValue(7, b"token")),
    SubgroupDeliveryTimeout(2UL),
    Expires(3UL),
    LargestObject(4UL, 5UL),
    Forward(true),
    SubscriberPriority(4),
    LocationFilter(Unfiltered),
    GroupOrder(Descending),
    SubgroupFilter(@protocol.RangeFilter::removal()),
  ]
  assert_eq(
    subscribe_tracks_publish_parameters(parameters).map(fn(parameter) {
      parameter.kind()
    }),
    [0x02UL, 0x06UL, 0x08UL, 0x09UL, 0x10UL, 0x20UL, 0x21UL, 0x22UL],
  )
  assert_eq(
    publish_scope_parameters(parameters).map(fn(parameter) { parameter.kind() }),
    [0x02UL, 0x03UL, 0x06UL, 0x08UL, 0x09UL, 0x10UL, 0x20UL, 0x21UL, 0x22UL],
  )
}

///|
test "relay normalizes forwarded authorization tokens to use value" {
  let parameters : Array[@protocol.MessageParameter] = [
    AuthorizationToken(Register(1, 7, b"x")),
    AuthorizationToken(UseAlias(1)),
    AuthorizationToken(Delete(1)),
    AuthorizationToken(UseValue(7, b"y")),
  ]
  assert_eq(upstream_fetch_parameters(parameters), [
    AuthorizationToken(UseValue(7, b"x")),
    AuthorizationToken(UseValue(7, b"y")),
  ])
  assert_eq(publish_scope_parameters(parameters), [
    AuthorizationToken(UseValue(7, b"x")),
    AuthorizationToken(UseValue(7, b"y")),
  ])
}

///|
test "hub track metadata replacement clears retained cache" {
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let old_parameter = @protocol.SubscriberPriority(1)
  let new_parameter = @protocol.SubgroupDeliveryTimeout(5UL)
  let hub = HubTrack::{
    track,
    creation_seq: 0UL,
    properties: b"\x01\x02",
    parameters: [old_parameter],
    publishers: [],
    upstream_by_connection: {},
    largest_object: None,
    links: {},
    sorted_link_cache: None,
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
      AuthorizationToken(UseValue(7, b"token")),
      RendezvousTimeout(100UL),
      SubgroupDeliveryTimeout(2UL),
      Expires(3UL),
      LargestObject(4UL, 5UL),
      Forward(true),
      LocationFilter(Unfiltered),
      GroupOrder(Descending),
      SubscriberPriority(4),
      FillParameters([]),
      IncludeProperties(false),
    ],
  )
  assert_false(hidden.include_properties)
  assert_eq(
    outgoing_publish_parameters(hidden).map(fn(parameter) { parameter.kind() }),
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
    upstream_by_connection: {},
    largest_object: None,
    links: {},
    sorted_link_cache: None,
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
    [IncludeProperties(true)],
  )
  assert_true(shown.include_properties)
  assert_eq(outgoing_publish_properties(shown, hub), b"\x02\x2a")
}

///|
fn model_test_subscriber_link(id : Int64) -> SubscriberLink {
  {
    id,
    connection_id: 7L,
    subscription_stream: StreamId(40),
    track_key: "track-a",
    track_alias: TrackAlias(1UL),
    kind: RegisteredSubscription,
    subscriber_priority: 128,
    publisher_priority: 128,
    group_order: Ascending,
    forward: true,
    subscription_parameters: [],
    scheduler: LinkScheduler::new(id),
    stopping: false,
    retry_on_timer: false,
    retry_delay_ms: 0UL,
    retry_due_ms: 0UL,
    active: true,
    done_sent: false,
    queued_datagram_bytes: 0UL,
    active_targets: {},
    fill_pending: 0,
    pending_done: None,
    drain_deadline_ms: None,
  }
}

///|
test "sorted link ids cache rebuilds after link map mutations" {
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
    upstream_by_connection: {},
    largest_object: None,
    links: {},
    sorted_link_cache: None,
    cache: TrackCache::with_limits(
      RelayConfig::default().max_cache_bytes_per_track,
      RelayConfig::default().max_cached_objects_per_track,
    ),
  }
  hub.links[2L] = model_test_subscriber_link(2L)
  hub.links[1L] = model_test_subscriber_link(1L)
  assert_eq(hub.sorted_link_ids(), [1L, 2L])
  hub.links[0L] = model_test_subscriber_link(0L)
  assert_eq(hub.sorted_link_ids(), [0L, 1L, 2L])
  hub.links.remove(0L)
  hub.links[3L] = model_test_subscriber_link(3L)
  assert_eq(hub.sorted_link_ids(), [1L, 2L, 3L])
  hub.invalidate_sorted_link_ids()
  hub.links.remove(1L)
  hub.invalidate_sorted_link_ids()
  assert_eq(hub.sorted_link_ids(), [2L, 3L])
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
    subscriber_priority: 128,
    publisher_priority: 128,
    group_order: Ascending,
    forward: true,
    subscription_parameters: [],
    scheduler: LinkScheduler::new(1L),
    stopping: false,
    retry_on_timer: false,
    retry_delay_ms: 0UL,
    retry_due_ms: 0UL,
    active: true,
    done_sent: false,
    queued_datagram_bytes: 0UL,
    active_targets: {},
    fill_pending: 0,
    pending_done: None,
    drain_deadline_ms: None,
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
      parameters: [],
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
      AuthorizationToken(UseValue(7, b"token")),
      SubscriberPriority(4),
    ]),
  )
  assert_false(fetch_update_parameters_supported([LocationFilter(Unfiltered)]))
}

///|
test "upstream fetch parameters preserve fetch scope and strip message-scoped kinds" {
  let parameters : Array[@protocol.MessageParameter] = [
    ObjectDeliveryTimeout(1UL),
    AuthorizationToken(UseValue(7, b"token")),
    RendezvousTimeout(100UL),
    FillTimeout(1UL),
    Forward(true),
    SubscriberPriority(4),
    LocationFilter(Unfiltered),
    GroupOrder(Descending),
    FillParameters([]),
    SubgroupFilter(@protocol.RangeFilter::removal()),
    ObjectIdFilter(@protocol.RangeFilter::removal()),
    PriorityFilter(@protocol.RangeFilter::removal()),
    ObjectPropertyFilter(@protocol.RangeFilter::removal()),
    TrackPropertyFilter(@protocol.RangeFilter::removal()),
    IncludeProperties(false),
  ]
  assert_eq(
    upstream_fetch_parameters(parameters).map(fn(parameter) { parameter.kind() }),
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
    upstream_by_connection: {},
    largest_object: None,
    links: {},
    sorted_link_cache: None,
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
  ignore(hub.advance_largest_object(0UL, 5UL))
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
    upstream_by_connection: {},
    largest_object: None,
    links: {},
    sorted_link_cache: None,
    cache: TrackCache::with_limits(
      RelayConfig::default().max_cache_bytes_per_track,
      RelayConfig::default().max_cached_objects_per_track,
    ),
  }
  early_hub.cache.put(cached_test_object(1UL, 0UL, b"one-zero"))
  ignore(early_hub.advance_largest_object(1UL, 0UL))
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
    upstream_by_connection: {},
    largest_object: None,
    links: {},
    sorted_link_cache: None,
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
    [IncludeProperties(false)],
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
