///|
test "REQUEST_UPDATE omitting FORWARD preserves pause and merges parameters" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(
    41,
    0UL,
    track,
    properties=track_properties_varint(0x30UL, 1UL),
  )
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track, parameters=[
    Forward(false),
    SubscriberPriority(10),
    GroupOrder(Descending),
    NewGroupRequest(1UL),
  ])
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  let hub = core.tracks[track_key(track)]
  let link = only_track_link(hub)
  assert_false(link.forward)
  assert_eq(link.subscriber_priority, 10)
  assert_true(link.group_order == Descending)
  sub.request_update(42, 4UL, [SubscriberPriority(20)])
  core.cycle(0UL)
  assert_false(link.forward)
  assert_eq(link.subscriber_priority, 20)
  assert_true(link.group_order == Descending)
  assert_true(link.subscription_parameters.contains(Forward(false)))
  assert_true(link.subscription_parameters.contains(GroupOrder(Descending)))
  assert_true(link.subscription_parameters.contains(NewGroupRequest(1UL)))
  assert_true(link.subscription_parameters.contains(SubscriberPriority(20)))
  assert_false(link.subscription_parameters.contains(SubscriberPriority(10)))
  assert_true(
    transport_request_updates(publisher.transport.take_calls(), 41).is_empty(),
  )
  feed_test_object(publisher, 60, 0UL, 0UL, b"paused")
  core.cycle(0UL)
  assert_eq(core.connections.get(sub.id).unwrap().targets.length(), 0)
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "request GOAWAY on upstream SUBSCRIBE cancels it and ends links with GOING_AWAY" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish_namespace(40, 0UL, prefix)
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  open_relay_request_stream(publisher, 60)
  core.cycle(0UL)
  publisher.subscribe_ok(60, 1UL)
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  let publisher_conn = core.connections.get(publisher.id).unwrap()
  assert_eq(publisher_conn.upstream_subscriptions.length(), 1)
  ignore(
    publisher.driver.receive(
      StreamData(
        StreamId(60),
        @protocol.encode_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap(),
      ),
    ),
  )
  core.cycle(0UL)
  assert_true(publisher_conn.upstream_subscriptions.is_empty())
  let publisher_calls = publisher.transport.take_calls()
  assert_true(
    transport_has_abort_on(publisher_calls, 60) ||
    transport_fin_count(publisher_calls, 60) > 0,
  )
  let sub_calls = sub.transport.take_calls()
  assert_eq(
    transport_publish_done_code(sub_calls, 42),
    Some(@protocol.publish_done_going_away),
  )
  assert_true(core.tracks.get(track_key(track)) is None)
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "closing downstream connection cancels upstream SUBSCRIBE without demand" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish_namespace(40, 0UL, prefix)
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  open_relay_request_stream(publisher, 60)
  core.cycle(0UL)
  let publisher_conn = core.connections.get(publisher.id).unwrap()
  assert_eq(publisher_conn.upstream_subscriptions.length(), 1)
  assert_eq(core.pending_subscriptions.length(), 1)
  ignore(publisher.transport.take_calls())
  core.transport_closed(sub.id)
  core.cycle(0UL)
  assert_eq(core.pending_subscriptions.length(), 0)
  assert_true(publisher_conn.upstream_subscriptions.is_empty())
  let publisher_calls = publisher.transport.take_calls()
  assert_true(
    transport_has_abort_on(publisher_calls, 60) ||
    transport_fin_count(publisher_calls, 60) > 0,
  )
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "peer cancel of pending SUBSCRIBE cancels upstream SUBSCRIBE" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish_namespace(40, 0UL, prefix)
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  open_relay_request_stream(publisher, 60)
  core.cycle(0UL)
  let publisher_conn = core.connections.get(publisher.id).unwrap()
  assert_eq(publisher_conn.upstream_subscriptions.length(), 1)
  ignore(publisher.transport.take_calls())
  ignore(sub.driver.receive(StreamReset(StreamId(42), 1UL)))
  core.cycle(0UL)
  assert_eq(core.pending_subscriptions.length(), 0)
  assert_true(publisher_conn.upstream_subscriptions.is_empty())
  let publisher_calls = publisher.transport.take_calls()
  assert_true(
    transport_has_abort_on(publisher_calls, 60) ||
    transport_fin_count(publisher_calls, 60) > 0,
  )
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "pending upstream subscription keeps hub and restores upstream_by_connection" {
  let core = RelayCore::new(RelayConfig::default())
  let first = RelayPeer::new(core)
  let second = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  first.connect()
  second.connect()
  sub.connect()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  first.publish_namespace(40, 0UL, prefix)
  second.publish_namespace(40, 0UL, prefix)
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  open_relay_request_stream(first, 60)
  open_relay_request_stream(second, 60)
  core.cycle(0UL)
  ignore(first.transport.take_calls())
  ignore(second.transport.take_calls())
  ignore(sub.transport.take_calls())
  first.request_error(60, @protocol.request_error_does_not_exist)
  core.cycle(0UL)
  assert_true(core.tracks.contains(track_key(track)))
  assert_eq(core.pending_subscriptions.length(), 1)
  let second_conn = core.connections.get(second.id).unwrap()
  let request_id = sorted_request_id_keys(second_conn.upstream_subscriptions)[0]
  second.subscribe_ok(60, 1UL)
  core.cycle(0UL)
  assert_eq(core.pending_subscriptions.length(), 0)
  let hub = core.tracks[track_key(track)]
  assert_eq(hub.upstream_by_connection.get(second.id), Some(request_id))
  assert_true(transport_subscribe_ok(sub.transport.take_calls(), 42) is Some(_))
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "malformed duplicate cancels the offending publisher request" {
  let core = RelayCore::new(RelayConfig::default())
  let first = RelayPeer::new(core)
  let second = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  first.connect()
  second.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  first.publish(41, 0UL, track)
  second.publish(41, 0UL, track)
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  feed_test_object(first, 60, 0UL, 0UL, b"a")
  core.cycle(0UL)
  ignore(first.transport.take_calls())
  ignore(second.transport.take_calls())
  ignore(sub.transport.take_calls())
  feed_test_object(second, 60, 0UL, 0UL, b"b")
  core.cycle(0UL)
  let second_conn = core.connections.get(second.id).unwrap()
  assert_true(second_conn.publishers.is_empty())
  let second_calls = second.transport.take_calls()
  assert_true(
    transport_has_abort_on(second_calls, 41) ||
    transport_fin_count(second_calls, 41) > 0,
  )
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "malformed track cancels a namespace-routed upstream subscription" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish_namespace(40, 0UL, prefix)
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  open_relay_request_stream(publisher, 60)
  core.cycle(0UL)
  publisher.subscribe_ok(60, 1UL)
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  let publisher_conn = core.connections.get(publisher.id).unwrap()
  let request_id = sorted_request_id_keys(publisher_conn.upstream_subscriptions)[0]
  core.handle_malformed_track_source(
    publisher_conn,
    request_id,
    track_key(track),
  )
  assert_true(publisher_conn.upstream_subscriptions.is_empty())
  let publisher_calls = publisher.transport.take_calls()
  assert_true(
    transport_has_abort_on(publisher_calls, 60) ||
    transport_fin_count(publisher_calls, 60) > 0,
  )
  let sub_calls = sub.transport.take_calls()
  assert_eq(
    transport_publish_done_code(sub_calls, 42),
    Some(@protocol.publish_done_malformed_track),
  )
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "inbound PUBLISH replaces an established namespace-routed upstream SUBSCRIBE" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish_namespace(40, 0UL, prefix)
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  open_relay_request_stream(publisher, 60)
  core.cycle(0UL)
  publisher.subscribe_ok(60, 1UL)
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  publisher.publish(41, 2UL, track, track_alias=2UL)
  core.cycle(0UL)
  assert_eq(core.stats().driver_failures, 0UL)
  assert_eq(core.stats().unexpected_session_errors, 0UL)
  assert_true(core.connection_exists(publisher.id))
  let publisher_conn = core.connections.get(publisher.id).unwrap()
  assert_true(publisher_conn.upstream_subscriptions.is_empty())
  let hub = core.tracks[track_key(track)]
  assert_eq(hub.publishers.length(), 1)
  assert_eq(hub.publishers[0].request_id, RequestId(2UL))
  assert_true(
    core.connections.get(sub.id).unwrap().links_by_stream.contains(StreamId(42)),
  )
  let sub_calls = sub.transport.take_calls()
  assert_eq(transport_publish_done_code(sub_calls, 42), None)
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "descending FETCH FILL_TIMEOUT expiry emits the timed-out marker at the traversal end" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  sub.fetch_with_parameters(50, 2UL, track, [
    FillTimeout(1000UL),
    LocationFilter(AbsoluteGroupRange(2UL, 0UL, 5UL)),
    GroupOrder(Descending),
  ])
  core.cycle(0UL)
  assert_true(publisher.transport.complete_open(Opened(StreamId(60))))
  core.cycle(0UL)
  let sub_conn = core.connections.get(sub.id).unwrap()
  let publisher_conn = core.connections.get(publisher.id).unwrap()
  let job_id = sub_conn.downstream_fetch_jobs.get(RequestId(2UL)).unwrap()
  let job = core.upstream_fetches.get(job_id).unwrap()
  assert_eq(job.downstream_start.group, 2UL)
  core.handle_upstream_fetch_response(publisher_conn, job.upstream_request_id, {
    end_of_track: 0,
    end_location: { group: 5UL, object: 0UL, },
    parameters: [],
    track_properties: b"",
  })
  core.cycle(0UL)
  assert_true(sub.transport.complete_open(Opened(StreamId(70))))
  core.cycle(0UL)
  core.handle_upstream_fetch_object(publisher_conn, job.upstream_request_id, {
    group_id: 5UL,
    subgroup_id: Some(0UL),
    object_id: 0UL,
    publisher_priority: 0,
    datagram_forwarding: false,
    properties: b"",
    payload: b"first",
  })
  core.cycle(0UL)
  let mut stream_bytes = transport_stream_bytes_including_fin(
    sub.transport.take_calls(),
    70,
  )
  core.cycle(1001UL)
  assert_eq(core.upstream_fetches.length(), 0)
  stream_bytes = stream_bytes +
    transport_stream_bytes_including_fin(sub.transport.take_calls(), 70)
  let frames = decode_fetch_data_frames(stream_bytes)
  assert_eq(frames.length(), 2)
  match frames[0] {
    FetchDataObject(object) => {
      assert_eq(object.group_id, 5UL)
      assert_eq(object.object_id, 0UL)
    }
    _ => fail("expected the delivered fetch object")
  }
  match frames[1] {
    FetchDataRangeEnd(range_end) => {
      assert_eq(range_end.group_id, 2UL)
      assert_eq(range_end.object_id, 0xffffffffffffffffUL)
      assert_eq(range_end.kind, EndOfTimedOutRange)
    }
    _ => fail("expected a timed-out range marker")
  }
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "initial SUBSCRIBE NEW_GROUP_REQUEST forwards to an established publisher" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(
    41,
    0UL,
    track,
    properties=track_properties_varint(0x30UL, 1UL),
  )
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track, parameters=[NewGroupRequest(2UL)])
  core.cycle(0UL)
  let updates = transport_request_updates(publisher.transport.take_calls(), 41)
  assert_eq(updates.length(), 1)
  assert_true(updates[0].parameters.contains(NewGroupRequest(2UL)))
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "rendezvous pending SUBSCRIBE forwards NEW_GROUP_REQUEST when PUBLISH fulfills it" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  sub.subscribe(42, 2UL, track, parameters=[
    RendezvousTimeout(5000UL),
    NewGroupRequest(2UL),
  ])
  core.cycle(0UL)
  assert_eq(core.pending_subscriptions.length(), 1)
  publisher.publish(
    41,
    0UL,
    track,
    properties=track_properties_varint(0x30UL, 1UL),
  )
  core.cycle(0UL)
  assert_eq(core.pending_subscriptions.length(), 0)
  let updates = transport_request_updates(publisher.transport.take_calls(), 41)
  assert_eq(updates.length(), 1)
  assert_true(updates[0].parameters.contains(NewGroupRequest(2UL)))
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "NEW_GROUP_REQUEST pending keeps the larger value while outstanding" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(
    41,
    0UL,
    track,
    properties=track_properties_varint(0x30UL, 1UL),
  )
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  sub.request_update(42, 4UL, [NewGroupRequest(3UL)])
  core.cycle(0UL)
  let first_updates = transport_request_updates(
    publisher.transport.take_calls(),
    41,
  )
  assert_eq(first_updates.length(), 1)
  assert_true(first_updates[0].parameters.contains(NewGroupRequest(3UL)))
  sub.request_update(42, 6UL, [NewGroupRequest(5UL)])
  core.cycle(0UL)
  sub.request_update(42, 8UL, [NewGroupRequest(4UL)])
  core.cycle(0UL)
  assert_true(
    transport_request_updates(publisher.transport.take_calls(), 41).is_empty(),
  )
  publisher.request_ok(41)
  core.cycle(0UL)
  let flushed = transport_request_updates(publisher.transport.take_calls(), 41)
  assert_eq(flushed.length(), 1)
  assert_true(flushed[0].parameters.contains(NewGroupRequest(5UL)))
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "initial upstream SUBSCRIBE NEW_GROUP_REQUEST stays outstanding until largest group grows" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish_namespace(40, 0UL, prefix)
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track, parameters=[NewGroupRequest(3UL)])
  core.cycle(0UL)
  open_relay_request_stream(publisher, 60)
  core.cycle(0UL)
  let subscribe_calls = publisher.transport.take_calls()
  match transport_subscribe_request(subscribe_calls, 60) {
    Some(message) =>
      assert_true(message.parameters.contains(NewGroupRequest(3UL)))
    None => fail("expected upstream SUBSCRIBE")
  }
  publisher.subscribe_ok(
    60,
    1UL,
    properties=track_properties_varint(0x30UL, 1UL),
  )
  core.cycle(0UL)
  assert_true(
    transport_request_updates(publisher.transport.take_calls(), 60).is_empty(),
  )
  sub.request_update(42, 4UL, [NewGroupRequest(2UL)])
  core.cycle(0UL)
  assert_true(
    transport_request_updates(publisher.transport.take_calls(), 60).is_empty(),
  )
  publisher.publish_state_notify(60, [LargestObject(1UL, 0UL)])
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  sub.request_update(42, 6UL, [NewGroupRequest(2UL)])
  core.cycle(0UL)
  let updates = transport_request_updates(publisher.transport.take_calls(), 60)
  assert_eq(updates.length(), 1)
  assert_true(updates[0].parameters.contains(NewGroupRequest(2UL)))
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "upstream subscription without pending downstream times out and is cancelled" {
  let core = RelayCore::new(RelayConfig::default())
  let namespace_publisher = RelayPeer::new(core)
  let inbound_publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  namespace_publisher.connect()
  inbound_publisher.connect()
  sub.connect()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  namespace_publisher.publish_namespace(40, 0UL, prefix)
  inbound_publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  let namespace_conn = core.connections.get(namespace_publisher.id).unwrap()
  assert_eq(namespace_conn.upstream_subscriptions.length(), 1)
  assert_eq(core.pending_subscriptions.length(), 0)
  assert_true(
    transport_open_count(namespace_publisher.transport.take_calls()) >= 1,
  )
  assert_true(namespace_publisher.transport.complete_open(Opened(StreamId(60))))
  core.cycle(0UL)
  ignore(namespace_publisher.transport.take_calls())
  core.cycle(60000UL)
  assert_true(namespace_conn.upstream_subscriptions.is_empty())
  let namespace_calls = namespace_publisher.transport.take_calls()
  assert_true(
    transport_has_abort_on(namespace_calls, 60) ||
    transport_fin_count(namespace_calls, 60) > 0,
  )
  let hub = core.tracks[track_key(track)]
  assert_eq(hub.publishers.length(), 1)
  assert_true(
    core.connections.get(sub.id).unwrap().links_by_stream.contains(StreamId(42)),
  )
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "rejected downstream subscription does not start an upstream SUBSCRIBE" {
  let core = RelayCore::new(RelayConfig::default())
  let namespace_publisher = RelayPeer::new(core)
  let inbound_publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  namespace_publisher.connect()
  inbound_publisher.connect()
  sub.connect()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  namespace_publisher.publish_namespace(40, 0UL, prefix)
  inbound_publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  core.tracks[track_key(track)].properties = mandatory_properties_for_relay()
  ignore(namespace_publisher.transport.take_calls())
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  let sub_calls = sub.transport.take_calls()
  assert_true(
    transport_has_request_error(
      sub_calls, 42, @protocol.request_error_unsupported_extension,
    ),
  )
  let namespace_calls = namespace_publisher.transport.take_calls()
  assert_eq(transport_open_count(namespace_calls), 0)
  assert_true(
    core.connections.get(namespace_publisher.id).unwrap().upstream_subscriptions.is_empty(),
  )
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "RENDEZVOUS_TIMEOUT zero on the namespace-pending path expires immediately" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish_namespace(40, 0UL, prefix)
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track, parameters=[RendezvousTimeout(0UL)])
  core.cycle(0UL)
  assert_eq(core.pending_subscriptions.length(), 0)
  let sub_calls = sub.transport.take_calls()
  assert_true(
    transport_has_request_error(sub_calls, 42, @protocol.request_error_timeout),
  )
  assert_true(
    core.connections.get(publisher.id).unwrap().upstream_subscriptions.is_empty(),
  )
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "malformed track terminates a pending SUBSCRIBE_TRACKS outgoing PUBLISH with MALFORMED_TRACK" {
  let core = RelayCore::new(RelayConfig::default())
  let first = RelayPeer::new(core)
  let second = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  first.connect()
  second.connect()
  sub.connect()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  sub.subscribe_tracks(40, 0UL, prefix)
  core.cycle(0UL)
  first.publish(41, 0UL, track)
  core.cycle(0UL)
  assert_true(transport_open_count(sub.transport.take_calls()) >= 1)
  assert_true(sub.transport.complete_open(Opened(StreamId(20))))
  core.cycle(0UL)
  let sub_conn = core.connections.get(sub.id).unwrap()
  assert_eq(sub_conn.outgoing_publishes.length(), 1)
  second.publish(41, 0UL, track)
  core.cycle(0UL)
  feed_test_object(first, 60, 0UL, 0UL, b"a")
  core.cycle(0UL)
  feed_test_object(second, 60, 0UL, 0UL, b"b")
  core.cycle(0UL)
  assert_eq(sub_conn.outgoing_publishes.length(), 1)
  let outgoing_request_id = sorted_request_id_keys(sub_conn.outgoing_publishes)[0]
  assert_true(
    sub_conn.outgoing_publishes.get(outgoing_request_id).unwrap().malformed,
  )
  peer_accept_local_publish(sub, 20)
  core.cycle(0UL)
  let sub_calls = sub.transport.take_calls()
  assert_eq(
    transport_publish_done_code(sub_calls, 20),
    Some(@protocol.publish_done_malformed_track),
  )
  assert_true(sub_conn.outgoing_publishes.is_empty())
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "cache duplicate after expiry still reports malformed" {
  let core = RelayCore::new(RelayConfig::default())
  let first = RelayPeer::new(core)
  let second = RelayPeer::new(core)
  first.connect()
  second.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  first.publish(
    41,
    0UL,
    track,
    properties=track_properties_varint(0x04UL, 10UL),
  )
  second.publish(
    41,
    0UL,
    track,
    properties=track_properties_varint(0x04UL, 10UL),
  )
  core.cycle(0UL)
  feed_test_object(first, 60, 0UL, 0UL, b"a")
  core.cycle(0UL)
  let hub = core.tracks[track_key(track)]
  assert_eq(hub.cache.objects.length(), 1)
  ignore(first.transport.take_calls())
  ignore(second.transport.take_calls())
  feed_test_object(second, 60, 0UL, 0UL, b"b")
  core.cycle(11UL)
  assert_eq(hub.cache.objects.length(), 0)
  let second_conn = core.connections.get(second.id).unwrap()
  assert_true(second_conn.publishers.is_empty())
  let second_calls = second.transport.take_calls()
  assert_true(
    transport_has_abort_on(second_calls, 41) ||
    transport_fin_count(second_calls, 41) > 0,
  )
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "closing the last namespace publisher rejects pending subscriptions" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish_namespace(40, 0UL, prefix)
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track, parameters=[RendezvousTimeout(5000UL)])
  core.cycle(0UL)
  assert_eq(core.pending_subscriptions.length(), 1)
  ignore(sub.transport.take_calls())
  core.transport_closed(publisher.id)
  core.cycle(0UL)
  assert_eq(core.pending_subscriptions.length(), 0)
  let sub_calls = sub.transport.take_calls()
  assert_true(
    transport_has_request_error(
      sub_calls, 42, @protocol.request_error_does_not_exist,
    ),
  )
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "rejected REQUEST_UPDATE reverts optimistic publisher pause" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track, parameters=[Forward(false)])
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  let publisher_conn = core.connections.get(publisher.id).unwrap()
  assert_true(
    publisher_conn.publishers.get(RequestId(0UL)).unwrap().source.forward,
  )
  publisher.request_error(41, 0x1UL)
  core.cycle(0UL)
  assert_false(
    publisher_conn.publishers.get(RequestId(0UL)).unwrap().source.forward,
  )
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "rejected REQUEST_UPDATE reverts optimistic upstream subscription pause" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish_namespace(40, 0UL, prefix)
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  open_relay_request_stream(publisher, 60)
  core.cycle(0UL)
  let publisher_conn = core.connections.get(publisher.id).unwrap()
  let request_id = sorted_request_id_keys(publisher_conn.upstream_subscriptions)[0]
  let subscription = publisher_conn.upstream_subscriptions
    .get(request_id)
    .unwrap()
  publisher.subscribe_ok(60, 1UL)
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  publisher.publish_state_notify(60, [Forward(false)])
  core.cycle(0UL)
  assert_true(subscription.source.forward)
  publisher.request_error(60, 0x1UL)
  core.cycle(0UL)
  assert_false(subscription.source.forward)
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "NEW_GROUP_REQUEST forwards per-source dynamic groups" {
  let core = RelayCore::new(RelayConfig::default())
  let first = RelayPeer::new(core)
  let second = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  first.connect()
  second.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  first.publish(41, 0UL, track)
  second.publish(
    41,
    0UL,
    track,
    properties=track_properties_varint(0x30UL, 1UL),
  )
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  ignore(first.transport.take_calls())
  ignore(second.transport.take_calls())
  sub.request_update(42, 4UL, [NewGroupRequest(0UL)])
  core.cycle(0UL)
  assert_true(
    transport_request_updates(first.transport.take_calls(), 41).is_empty(),
  )
  let updates = transport_request_updates(second.transport.take_calls(), 41)
  assert_eq(updates.length(), 1)
  assert_true(updates[0].parameters.contains(NewGroupRequest(0UL)))
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "identical duplicate object is not malformed at the relay" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  ignore(sub.transport.take_calls())
  feed_test_object(publisher, 60, 0UL, 0UL, b"same")
  core.cycle(0UL)
  feed_test_object(publisher, 61, 0UL, 0UL, b"same")
  core.cycle(0UL)
  let hub = core.tracks[track_key(track)]
  assert_eq(hub.cache.objects.length(), 1)
  assert_eq(hub.links.length(), 1)
  let sub_calls = sub.transport.take_calls()
  assert_eq(transport_publish_done_code(sub_calls, 42), None)
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "upstream SUBSCRIBE_OK LARGEST_OBJECT merges with received objects" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish_namespace(40, 0UL, prefix)
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  open_relay_request_stream(publisher, 60)
  core.cycle(0UL)
  publisher.subscribe_ok(60, 1UL, parameters=[LargestObject(4UL, 5UL)])
  core.cycle(0UL)
  let hub = core.tracks[track_key(track)]
  assert_eq(hub.largest_object, Some((4UL, 5UL)))
  feed_test_object(publisher, 61, 4UL, 2UL, b"a")
  core.cycle(0UL)
  assert_eq(hub.largest_object, Some((4UL, 5UL)))
  feed_test_object(publisher, 62, 5UL, 0UL, b"b")
  core.cycle(0UL)
  assert_eq(hub.largest_object, Some((5UL, 0UL)))
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "REQUEST_UPDATE_OK LARGEST_OBJECT advances the hub largest object" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track, parameters=[Forward(false)])
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  ignore(
    publisher.driver.receive(
      StreamData(
        StreamId(41),
        @protocol.encode_request_ok(
          { parameters: [LargestObject(3UL, 4UL)], properties: b"", },
          RequestUpdate,
        ).unwrap(),
      ),
    ),
  )
  core.cycle(0UL)
  let hub = core.tracks[track_key(track)]
  assert_eq(hub.largest_object, Some((3UL, 4UL)))
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "multiple publishers report the maximum largest object" {
  let core = RelayCore::new(RelayConfig::default())
  let first = RelayPeer::new(core)
  let second = RelayPeer::new(core)
  first.connect()
  second.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  first.publish(41, 0UL, track, parameters=[LargestObject(2UL, 0UL)])
  second.publish(41, 0UL, track, parameters=[LargestObject(5UL, 0UL)])
  core.cycle(0UL)
  let hub = core.tracks[track_key(track)]
  assert_eq(hub.largest_object, Some((5UL, 0UL)))
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "new publisher resets metadata and largest object" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  publisher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track, parameters=[LargestObject(5UL, 0UL)])
  core.cycle(0UL)
  let hub = core.tracks[track_key(track)]
  assert_eq(hub.largest_object, Some((5UL, 0UL)))
  ignore(
    publisher.driver.receive(
      StreamData(
        StreamId(41),
        @protocol.encode_publish_done({
          code: 0UL,
          stream_count: 0UL,
          reason: b"",
        }).unwrap(),
      ),
    ),
  )
  core.cycle(0UL)
  assert_true(core.tracks.contains(track_key(track)))
  let second = RelayPeer::new(core)
  second.connect()
  second.publish(41, 0UL, track)
  core.cycle(0UL)
  let updated = core.tracks[track_key(track)]
  assert_true(updated.largest_object is None)
  assert_eq(updated.publishers.length(), 1)
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "malformed track terminates every downstream link" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let first = RelayPeer::new(core)
  let second = RelayPeer::new(core)
  publisher.connect()
  first.connect()
  second.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  first.subscribe(42, 2UL, track)
  second.subscribe(43, 4UL, track)
  core.cycle(0UL)
  let hub = core.tracks[track_key(track)]
  assert_eq(hub.links.length(), 2)
  ignore(first.transport.take_calls())
  ignore(second.transport.take_calls())
  feed_test_object(publisher, 60, 0UL, 0UL, b"a")
  core.cycle(0UL)
  assert_true(first.transport.complete_open(Opened(StreamId(70))))
  assert_true(second.transport.complete_open(Opened(StreamId(70))))
  core.cycle(0UL)
  ignore(first.transport.take_calls())
  ignore(second.transport.take_calls())
  let second_header = {
    ..test_object_header(1UL, 0UL),
    subgroup_id_mode: Explicit(1UL),
  }
  ignore(
    publisher.driver.receive(InboundStreamStarted(StreamId(61), Unidirectional)),
  )
  ignore(
    publisher.driver.receive(
      StreamData(
        StreamId(61),
        @protocol.encode_subgroup_stream(second_header, [
          test_object_frame(0UL, b"b"),
        ]).unwrap(),
      ),
    ),
  )
  core.cycle(0UL)
  assert_eq(hub.links.length(), 0)
  assert_eq(
    transport_publish_done_code(first.transport.take_calls(), 42),
    Some(@protocol.publish_done_malformed_track),
  )
  assert_eq(
    transport_publish_done_code(second.transport.take_calls(), 43),
    Some(@protocol.publish_done_malformed_track),
  )
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "upstream FETCH_OK track properties set cache duration" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  sub.fetch_with_parameters(50, 2UL, track, [
    LocationFilter(AbsoluteRange(0UL, 0UL, 0UL, 4UL)),
  ])
  core.cycle(0UL)
  assert_true(publisher.transport.complete_open(Opened(StreamId(60))))
  core.cycle(0UL)
  let sub_conn = core.connections.get(sub.id).unwrap()
  let publisher_conn = core.connections.get(publisher.id).unwrap()
  let job_id = sub_conn.downstream_fetch_jobs.get(RequestId(2UL)).unwrap()
  let job = core.upstream_fetches.get(job_id).unwrap()
  core.handle_upstream_fetch_response(publisher_conn, job.upstream_request_id, {
    end_of_track: 0,
    end_location: { group: 0UL, object: 4UL, },
    parameters: [],
    track_properties: track_properties_varint(0x04UL, 10UL),
  })
  core.cycle(0UL)
  assert_true(sub.transport.complete_open(Opened(StreamId(70))))
  core.cycle(0UL)
  assert_eq(job.cache_duration_ms, Some(10UL))
  core.handle_upstream_fetch_object(publisher_conn, job.upstream_request_id, {
    group_id: 0UL,
    subgroup_id: Some(0UL),
    object_id: 0UL,
    publisher_priority: 0,
    datagram_forwarding: false,
    properties: b"",
    payload: b"cached",
  })
  core.cycle(0UL)
  let hub = core.tracks[track_key(track)]
  assert_eq(hub.cache.objects.length(), 1)
  core.cycle(11UL)
  assert_eq(hub.cache.objects.length(), 0)
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "multiple publishers keep per-source cache durations" {
  let core = RelayCore::new(RelayConfig::default())
  let first = RelayPeer::new(core)
  let second = RelayPeer::new(core)
  first.connect()
  second.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  first.publish(
    41,
    0UL,
    track,
    properties=track_properties_varint(0x04UL, 100UL),
  )
  second.publish(
    41,
    0UL,
    track,
    properties=track_properties_varint(0x04UL, 10UL),
  )
  core.cycle(0UL)
  feed_test_object(first, 60, 0UL, 0UL, b"long")
  feed_test_object(second, 61, 1UL, 0UL, b"short")
  core.cycle(0UL)
  let hub = core.tracks[track_key(track)]
  assert_eq(hub.cache.objects.length(), 2)
  core.cycle(11UL)
  assert_eq(hub.cache.objects.length(), 1)
  assert_true(hub.cache.objects.contains(cache_object_key(0UL, 0UL)))
  assert_false(hub.cache.objects.contains(cache_object_key(1UL, 0UL)))
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}
