///|
fn priority_publish(
  harness : RelayHarness,
  stream : Int64,
  request_id : UInt64,
  track : @protocol.TrackName,
  properties : Bytes,
) -> Unit {
  ignore(
    harness.driver.receive(
      InboundStreamStarted(StreamId(stream), Bidirectional),
    ),
  )
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(stream),
        @protocol.encode_publish({
          request_id,
          track,
          track_alias: 1UL,
          parameters: [],
          properties,
        }).unwrap(),
      ),
    ),
  )
}

///|
fn priority_feed_object_stream(
  harness : RelayHarness,
  stream : Int64,
  header : @protocol.SubgroupHeader,
  frames : Array[@protocol.SubgroupFrame],
) -> Unit {
  ignore(
    harness.driver.receive(
      InboundStreamStarted(StreamId(stream), Unidirectional),
    ),
  )
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(stream),
        @protocol.encode_subgroup_stream(header, frames).unwrap(),
      ),
    ),
  )
}

///|
fn priority_feed_next_frame(
  harness : RelayHarness,
  stream : Int64,
  header : @protocol.SubgroupHeader,
  previous : UInt64,
  frame : @protocol.SubgroupFrame,
) -> Unit {
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(stream),
        @protocol.encode_subgroup_frame(header, Some(previous), frame).unwrap(),
      ),
    ),
  )
}

///|
fn priority_complete_opens(harness : RelayHarness, start : Int64) -> Int64 {
  let mut next = start
  while harness.transport.complete_open(Opened(StreamId(next))) {
    next = next + 2L
  }
  next
}

///|
fn send_index_on(
  calls : Array[@test_support.TransportCall],
  stream : @session.StreamId,
) -> Int32 {
  for index = 0; index < calls.length(); index = index + 1 {
    match calls[index] {
      Send(candidate, _, _) => if candidate == stream { return index }
      _ => ()
    }
  }
  -1
}

///|
fn send_datagram_index(calls : Array[@test_support.TransportCall]) -> Int32 {
  for index = 0; index < calls.length(); index = index + 1 {
    match calls[index] {
      SendDatagram(_) => return index
      _ => ()
    }
  }
  -1
}

///|
fn priority_harness(
  max_pending_actions~ : Int32 = 1,
  priority_scheduling~ : Bool = true,
) -> RelayHarness raise {
  let config = {
    ..RelayConfig::default(),
    priority_scheduling,
    driver_config: {
      ..@driver.SessionDriverConfig::default(),
      max_pending_actions,
    },
  }
  let harness = RelayHarness::new(config~)
  harness.connect()
  harness
}

///|
/// Occupy the single pending slot with a retried send, then stage a second
/// send so the driver reports output backpressure.
fn trigger_relay_backpressure(
  harness : RelayHarness,
  track : @protocol.TrackName,
) -> Unit raise {
  harness.transport.set_send_acceptance(Retry)
  harness.peer_subscribe(45, 6UL, track)
  harness.core.cycle(0UL)
  harness.peer_subscribe(47, 8UL, track)
  harness.core.cycle(0UL)
  assert_true(harness.driver.backpressured())
}

///|
fn target_stream_for_link(
  conn : RelayConnection,
  link : SubscriberLink,
) -> @session.StreamId? {
  for target_id in sorted_int64_keys(link.active_targets) {
    match conn.targets.get(target_id) {
      Some(target) =>
        match target.stream {
          Some(stream) => return Some(stream)
          None => ()
        }
      None => ()
    }
  }
  None
}

///|
test "relay schedules higher subscriber priority first across links" {
  let harness = priority_harness()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  harness.peer_subscribe(41, 2UL, track, parameters=[SubscriberPriority(2)])
  harness.peer_subscribe(43, 4UL, track, parameters=[SubscriberPriority(1)])
  harness.core.cycle(0UL)
  priority_feed_object_stream(harness, 50, test_object_header(1UL, 0UL), [
    test_object_frame(0UL, b"a"),
  ])
  harness.core.cycle(0UL)
  ignore(priority_complete_opens(harness, 70L))
  harness.core.cycle(0UL)
  ignore(harness.transport.take_calls())
  trigger_relay_backpressure(harness, track)
  priority_feed_next_frame(
    harness,
    50,
    test_object_header(1UL, 0UL),
    0UL,
    test_object_frame(1UL, b"b"),
  )
  harness.core.cycle(0UL)
  let conn = harness.core.connections.get(harness.id).unwrap()
  let mut high_stream : @session.StreamId? = None
  let mut low_stream : @session.StreamId? = None
  for (_, link) in conn.links_by_id {
    let stream = target_stream_for_link(conn, link)
    if link.subscriber_priority == 1 {
      high_stream = stream
    } else if link.subscriber_priority == 2 {
      low_stream = stream
    }
  }
  assert_true(high_stream is Some(_))
  assert_true(low_stream is Some(_))
  harness.transport.set_send_acceptance(Accepted)
  harness.driver.pump()
  harness.core.cycle(0UL)
  let calls = harness.transport.take_calls()
  let high_index = send_index_on(calls, high_stream.unwrap())
  let low_index = send_index_on(calls, low_stream.unwrap())
  assert_true(high_index >= 0)
  assert_true(low_index >= 0)
  assert_true(high_index < low_index)
}

///|
test "relay schedules higher publisher priority first within a link" {
  let harness = priority_harness()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  harness.peer_subscribe(41, 2UL, track)
  harness.core.cycle(0UL)
  let low_priority_header = {
    ..test_object_header(1UL, 0UL),
    publisher_priority: Some(200),
  }
  let high_priority_header = {
    ..test_object_header(1UL, 1UL),
    publisher_priority: Some(50),
  }
  priority_feed_object_stream(harness, 50, low_priority_header, [
    test_object_frame(0UL, b"low"),
  ])
  priority_feed_object_stream(harness, 51, high_priority_header, [
    test_object_frame(0UL, b"high"),
  ])
  harness.core.cycle(0UL)
  ignore(priority_complete_opens(harness, 70L))
  harness.core.cycle(0UL)
  ignore(harness.transport.take_calls())
  trigger_relay_backpressure(harness, track)
  priority_feed_next_frame(
    harness,
    50,
    low_priority_header,
    0UL,
    test_object_frame(1UL, b"low2"),
  )
  priority_feed_next_frame(
    harness,
    51,
    high_priority_header,
    0UL,
    test_object_frame(1UL, b"high2"),
  )
  harness.core.cycle(0UL)
  let conn = harness.core.connections.get(harness.id).unwrap()
  let mut group_zero : @session.StreamId? = None
  let mut group_one : @session.StreamId? = None
  for (_, target) in conn.targets {
    if target.group_id == 0UL {
      group_zero = target.stream
    } else if target.group_id == 1UL {
      group_one = target.stream
    }
  }
  assert_true(group_zero is Some(_))
  assert_true(group_one is Some(_))
  harness.transport.set_send_acceptance(Accepted)
  harness.driver.pump()
  harness.core.cycle(0UL)
  let calls = harness.transport.take_calls()
  let low_index = send_index_on(calls, group_zero.unwrap())
  let high_index = send_index_on(calls, group_one.unwrap())
  assert_true(low_index >= 0)
  assert_true(high_index >= 0)
  assert_true(high_index < low_index)
}

///|
fn relay_group_order_case(
  properties : Bytes,
  parameters : Array[@protocol.MessageParameter],
  expected : @protocol.FetchGroupOrder,
  expected_first_group : UInt64,
) -> Unit raise {
  let harness = priority_harness()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  priority_publish(harness, 40, 0UL, track, properties)
  harness.core.cycle(0UL)
  harness.peer_subscribe(41, 2UL, track, parameters~)
  harness.core.cycle(0UL)
  priority_feed_object_stream(harness, 50, test_object_header(1UL, 0UL), [
    test_object_frame(0UL, b"zero"),
  ])
  priority_feed_object_stream(harness, 51, test_object_header(1UL, 1UL), [
    test_object_frame(0UL, b"one"),
  ])
  harness.core.cycle(0UL)
  ignore(priority_complete_opens(harness, 70L))
  harness.core.cycle(0UL)
  ignore(harness.transport.take_calls())
  trigger_relay_backpressure(harness, track)
  priority_feed_next_frame(
    harness,
    50,
    test_object_header(1UL, 0UL),
    0UL,
    test_object_frame(1UL, b"zero2"),
  )
  priority_feed_next_frame(
    harness,
    51,
    test_object_header(1UL, 1UL),
    0UL,
    test_object_frame(1UL, b"one2"),
  )
  harness.core.cycle(0UL)
  let conn = harness.core.connections.get(harness.id).unwrap()
  let link = conn.links_by_id.get(1L).unwrap()
  assert_eq(link.group_order, expected)
  let mut group_zero : @session.StreamId? = None
  let mut group_one : @session.StreamId? = None
  for (_, target) in conn.targets {
    if target.group_id == 0UL {
      group_zero = target.stream
    } else if target.group_id == 1UL {
      group_one = target.stream
    }
  }
  assert_true(group_zero is Some(_))
  assert_true(group_one is Some(_))
  harness.transport.set_send_acceptance(Accepted)
  harness.driver.pump()
  harness.core.cycle(0UL)
  let calls = harness.transport.take_calls()
  let zero_index = send_index_on(calls, group_zero.unwrap())
  let one_index = send_index_on(calls, group_one.unwrap())
  assert_true(zero_index >= 0)
  assert_true(one_index >= 0)
  if expected_first_group == 0UL {
    assert_true(zero_index < one_index)
  } else {
    assert_true(one_index < zero_index)
  }
}

///|
test "relay applies DEFAULT_PUBLISHER_GROUP_ORDER to subscription scheduling" {
  relay_group_order_case(
    @protocol.encode_vi64(
      @protocol.track_property_default_publisher_group_order,
    ) +
    @protocol.encode_vi64(2UL),
    [],
    Descending,
    1UL,
  )
  relay_group_order_case(
    @protocol.encode_vi64(
      @protocol.track_property_default_publisher_group_order,
    ) +
    @protocol.encode_vi64(2UL),
    [GroupOrder(Ascending)],
    Ascending,
    0UL,
  )
  relay_group_order_case(b"", [], Ascending, 0UL)
}

///|
test "relay delivers fill emissions before subscription objects in the same group" {
  let harness = priority_harness(max_pending_actions=2)
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  priority_feed_object_stream(harness, 60, test_object_header(1UL, 0UL), [
    test_object_frame(0UL, b"cached"),
  ])
  harness.core.cycle(0UL)
  ignore(harness.transport.take_calls())
  harness.transport.set_send_acceptance(Retry)
  harness.peer_subscribe(42, 2UL, track, parameters=[
    FillParameters([LocationFilter(AbsoluteStart(0UL, 0UL))]),
  ])
  harness.core.cycle(0UL)
  priority_feed_object_stream(harness, 50, test_object_header(1UL, 0UL), [
    test_object_frame(1UL, b"live"),
  ])
  harness.core.cycle(0UL)
  harness.peer_subscribe(45, 6UL, track)
  harness.core.cycle(0UL)
  harness.peer_subscribe(47, 8UL, track)
  harness.core.cycle(0UL)
  assert_true(harness.driver.backpressured())
  ignore(priority_complete_opens(harness, 70L))
  harness.core.cycle(0UL)
  let conn = harness.core.connections.get(harness.id).unwrap()
  let target = conn.targets.get(1L).unwrap()
  assert_true(target.stream is Some(_))
  let mut fetch_stream : @session.StreamId? = None
  for (stream, _) in conn.fill_stream_refs {
    fetch_stream = Some(stream)
  }
  assert_true(fetch_stream is Some(_))
  harness.transport.set_send_acceptance(Accepted)
  harness.driver.pump()
  harness.core.cycle(0UL)
  let calls = harness.transport.take_calls()
  let fill_index = send_index_on(calls, fetch_stream.unwrap())
  let subscription_index = send_index_on(calls, target.stream.unwrap())
  assert_true(fill_index >= 0)
  assert_true(subscription_index >= 0)
  assert_true(fill_index < subscription_index)
}

///|
test "relay schedules datagrams before queued subgroup objects" {
  let harness = priority_harness()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  harness.peer_subscribe(42, 2UL, track)
  harness.core.cycle(0UL)
  priority_feed_object_stream(harness, 50, test_object_header(1UL, 0UL), [
    test_object_frame(0UL, b"live"),
  ])
  harness.core.cycle(0UL)
  ignore(priority_complete_opens(harness, 70L))
  harness.core.cycle(0UL)
  ignore(harness.transport.take_calls())
  trigger_relay_backpressure(harness, track)
  priority_feed_next_frame(
    harness,
    50,
    test_object_header(1UL, 0UL),
    0UL,
    test_object_frame(1UL, b"live2"),
  )
  let datagram = @protocol.ObjectDatagram::{
    track_alias: 1UL,
    group_id: 0UL,
    object_id: 2UL,
    publisher_priority: None,
    end_of_group: false,
    properties: b"",
    status: Normal,
    payload: b"datagram",
  }
  ignore(
    harness.driver.receive(
      DatagramReceived(@protocol.encode_object_datagram(datagram).unwrap()),
    ),
  )
  harness.core.cycle(0UL)
  let conn = harness.core.connections.get(harness.id).unwrap()
  let target = conn.targets.get(1L).unwrap()
  assert_true(target.stream is Some(_))
  harness.transport.set_send_acceptance(Accepted)
  harness.driver.pump()
  harness.core.cycle(0UL)
  let calls = harness.transport.take_calls()
  let datagram_index = send_datagram_index(calls)
  let subgroup_index = send_index_on(calls, target.stream.unwrap())
  assert_true(datagram_index >= 0)
  assert_true(subgroup_index >= 0)
  assert_true(datagram_index < subgroup_index)
}

///|
test "relay drains queued objects FIFO when priority scheduling is disabled" {
  let harness = priority_harness(priority_scheduling=false)
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  harness.peer_subscribe(41, 2UL, track)
  harness.core.cycle(0UL)
  let low_priority_header = {
    ..test_object_header(1UL, 0UL),
    publisher_priority: Some(200),
  }
  let high_priority_header = {
    ..test_object_header(1UL, 1UL),
    publisher_priority: Some(50),
  }
  priority_feed_object_stream(harness, 50, low_priority_header, [
    test_object_frame(0UL, b"low"),
  ])
  priority_feed_object_stream(harness, 51, high_priority_header, [
    test_object_frame(0UL, b"high"),
  ])
  harness.core.cycle(0UL)
  ignore(priority_complete_opens(harness, 70L))
  harness.core.cycle(0UL)
  ignore(harness.transport.take_calls())
  trigger_relay_backpressure(harness, track)
  priority_feed_next_frame(
    harness,
    50,
    low_priority_header,
    0UL,
    test_object_frame(1UL, b"low2"),
  )
  priority_feed_next_frame(
    harness,
    51,
    high_priority_header,
    0UL,
    test_object_frame(1UL, b"high2"),
  )
  harness.core.cycle(0UL)
  let conn = harness.core.connections.get(harness.id).unwrap()
  let mut group_zero : @session.StreamId? = None
  let mut group_one : @session.StreamId? = None
  for (_, target) in conn.targets {
    if target.group_id == 0UL {
      group_zero = target.stream
    } else if target.group_id == 1UL {
      group_one = target.stream
    }
  }
  assert_true(group_zero is Some(_))
  assert_true(group_one is Some(_))
  harness.transport.set_send_acceptance(Accepted)
  harness.driver.pump()
  harness.core.cycle(0UL)
  let calls = harness.transport.take_calls()
  let low_index = send_index_on(calls, group_zero.unwrap())
  let high_index = send_index_on(calls, group_one.unwrap())
  assert_true(low_index >= 0)
  assert_true(high_index >= 0)
  assert_true(low_index < high_index)
}

///|
test "relay drops queued datagrams when the link datagram budget is exceeded" {
  let config = {
    ..RelayConfig::default(),
    max_link_queued_bytes: 32UL,
    driver_config: {
      ..@driver.SessionDriverConfig::default(),
      max_pending_actions: 1,
    },
  }
  let harness = RelayHarness::new(config~)
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  harness.peer_subscribe(41, 2UL, track)
  harness.core.cycle(0UL)
  ignore(harness.transport.take_calls())
  harness.transport.set_send_acceptance(Retry)
  harness.peer_subscribe(45, 6UL, track)
  harness.core.cycle(0UL)
  harness.peer_subscribe(47, 8UL, track)
  harness.core.cycle(0UL)
  assert_true(harness.driver.backpressured())
  let datagram = @protocol.ObjectDatagram::{
    track_alias: 1UL,
    group_id: 0UL,
    object_id: 0UL,
    publisher_priority: None,
    end_of_group: false,
    properties: b"",
    status: Normal,
    payload: b"1234567890",
  }
  for object_id in [0UL, 1UL] {
    let message = { ..datagram, object_id, }
    ignore(
      harness.driver.receive(
        DatagramReceived(@protocol.encode_object_datagram(message).unwrap()),
      ),
    )
  }
  harness.core.cycle(0UL)
  let conn = harness.core.connections.get(harness.id).unwrap()
  let link_count = conn.links_by_id.length().to_uint64()
  assert_true(link_count > 0UL)
  for (_, link) in conn.links_by_id {
    assert_eq(link.queued_datagram_bytes, 26UL)
    assert_true(link.queued_datagram_bytes <= config.max_link_queued_bytes)
    let mut datagram_items = 0
    for item in link.scheduler.items {
      if item.kind is DatagramItem {
        datagram_items = datagram_items + 1
      }
    }
    assert_eq(datagram_items, 1)
  }
  let stats = harness.core.stats()
  assert_eq(stats.dropped_datagrams, link_count)
  assert_eq(stats.link_overflows, link_count)
  assert_eq(stats.buffered_bytes, link_count * 26UL)
  let retired = conn.links_by_id.get(1L).unwrap()
  harness.core.retire_subscription_link(conn, retired)
  assert_eq(retired.queued_datagram_bytes, 0UL)
  assert_eq(harness.core.stats().buffered_bytes, (link_count - 1UL) * 26UL)
  let mut retired_datagrams = 0
  for item in retired.scheduler.items {
    if item.kind is DatagramItem {
      retired_datagrams = retired_datagrams + 1
    }
  }
  assert_eq(retired_datagrams, 0)
  harness.core.transport_closed(harness.id)
  harness.core.cycle(0UL)
  assert_eq(harness.core.stats().buffered_bytes, 0UL)
}
