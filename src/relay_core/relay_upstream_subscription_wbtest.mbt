///|
fn open_relay_request_stream(peer : RelayPeer, stream : Int64) -> Unit raise {
  assert_true(peer.transport.complete_open(Opened(StreamId(stream))))
}

///|
test "PUBLISH_NAMESPACE routes downstream SUBSCRIBE upstream" {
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
  assert_true(transport_open_count(publisher.transport.take_calls()) >= 1)
  open_relay_request_stream(publisher, 60)
  core.cycle(0UL)
  let calls = publisher.transport.take_calls()
  match transport_subscribe_request(calls, 60) {
    Some(message) => assert_eq(message.track, track)
    None => fail("expected upstream SUBSCRIBE")
  }
  assert_true(transport_subscribe_ok(sub.transport.take_calls(), 42) is None)
  publisher.subscribe_ok(60, 1UL, parameters=[LargestObject(4UL, 5UL)])
  core.cycle(0UL)
  let sub_calls = sub.transport.take_calls()
  match transport_subscribe_ok(sub_calls, 42) {
    Some(response) => assert_eq(response.parameters, [LargestObject(4UL, 5UL)])
    None => fail("expected downstream SUBSCRIBE_OK")
  }
  let hub = core.tracks[track_key(track)]
  assert_eq(hub.largest_object, Some((4UL, 5UL)))
  assert_eq(hub.publishers.length(), 1)
  let publisher_conn = core.connections.get(publisher.id).unwrap()
  assert_eq(publisher_conn.upstream_subscriptions.length(), 1)
  ignore(sub.transport.take_calls())
  feed_test_object(publisher, 61, 0UL, 0UL, b"a")
  core.cycle(0UL)
  let sub_conn = core.connections.get(sub.id).unwrap()
  assert_eq(sub_conn.targets.length(), 1)
  assert_true(sub.transport.complete_open(Opened(StreamId(70))))
  core.cycle(0UL)
  let data_calls = sub.transport.take_calls()
  assert_true(transport_stream_bytes(data_calls, 70).length() > 0)
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "PUBLISH_NAMESPACE arriving after pending SUBSCRIBE triggers upstream SUBSCRIBE" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  sub.subscribe(42, 2UL, track, parameters=[
    RendezvousTimeout(5000UL),
    NewGroupRequest(3UL),
  ])
  core.cycle(0UL)
  assert_eq(core.pending_subscriptions.length(), 1)
  assert_true(transport_subscribe_ok(sub.transport.take_calls(), 42) is None)
  publisher.publish_namespace(40, 0UL, prefix)
  core.cycle(0UL)
  assert_true(transport_open_count(publisher.transport.take_calls()) >= 1)
  open_relay_request_stream(publisher, 60)
  core.cycle(0UL)
  let calls = publisher.transport.take_calls()
  match transport_subscribe_request(calls, 60) {
    Some(message) =>
      assert_true(message.parameters.contains(NewGroupRequest(3UL)))
    None => fail("expected upstream SUBSCRIBE")
  }
  publisher.subscribe_ok(60, 1UL)
  core.cycle(0UL)
  assert_eq(core.pending_subscriptions.length(), 0)
  assert_true(transport_subscribe_ok(sub.transport.take_calls(), 42) is Some(_))
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "all matching namespace publishers receive SUBSCRIBE" {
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
  assert_true(transport_open_count(first.transport.take_calls()) >= 1)
  assert_true(transport_open_count(second.transport.take_calls()) >= 1)
  open_relay_request_stream(first, 60)
  open_relay_request_stream(second, 60)
  core.cycle(0UL)
  assert_true(
    transport_subscribe_request(first.transport.take_calls(), 60) is Some(_),
  )
  assert_true(
    transport_subscribe_request(second.transport.take_calls(), 60) is Some(_),
  )
  first.subscribe_ok(60, 1UL)
  core.cycle(0UL)
  second.subscribe_ok(60, 1UL)
  core.cycle(0UL)
  let hub = core.tracks[track_key(track)]
  assert_eq(hub.publishers.length(), 2)
  assert_true(transport_subscribe_ok(sub.transport.take_calls(), 42) is Some(_))
  ignore(sub.transport.take_calls())
  feed_test_object(second, 61, 0UL, 0UL, b"b")
  core.cycle(0UL)
  assert_eq(hub.cache.objects.length(), 1)
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "upstream SUBSCRIBE rejection rejects pending downstream subscription" {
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
  ignore(publisher.transport.take_calls())
  open_relay_request_stream(publisher, 60)
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  publisher.request_error(60, @protocol.request_error_does_not_exist)
  core.cycle(0UL)
  let calls = sub.transport.take_calls()
  assert_true(
    transport_has_request_error(
      calls, 42, @protocol.request_error_does_not_exist,
    ),
  )
  assert_true(core.tracks.get(track_key(track)) is None)
  assert_eq(core.pending_subscriptions.length(), 0)
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "paused PUBLISH resumes via upstream REQUEST_UPDATE" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track, parameters=[Forward(false)])
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  let calls = publisher.transport.take_calls()
  let updates = transport_request_updates(calls, 41)
  assert_eq(updates.length(), 1)
  assert_true(updates[0].parameters.contains(Forward(true)))
  publisher.request_ok(41)
  core.cycle(0UL)
  let publisher_conn = core.connections.get(publisher.id).unwrap()
  assert_true(
    publisher_conn.publishers.get(RequestId(0UL)).unwrap().source.forward,
  )
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "PUBLISH_STATE_NOTIFY FORWARD zero resumes when downstream unpaused" {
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
  ignore(publisher.transport.take_calls())
  publisher.publish_state_notify(41, [Forward(false)])
  core.cycle(0UL)
  let calls = publisher.transport.take_calls()
  let updates = transport_request_updates(calls, 41)
  assert_eq(updates.length(), 1)
  assert_true(updates[0].parameters.contains(Forward(true)))
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "downstream unpause resumes paused upstream" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track, parameters=[Forward(false)])
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track, parameters=[Forward(false)])
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  sub.request_update(42, 4UL, [Forward(true)])
  core.cycle(0UL)
  let calls = publisher.transport.take_calls()
  let updates = transport_request_updates(calls, 41)
  assert_eq(updates.length(), 1)
  assert_true(updates[0].parameters.contains(Forward(true)))
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "NEW_GROUP_REQUEST forwards upstream with dynamic groups" {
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
  sub.request_update(42, 4UL, [NewGroupRequest(0UL)])
  core.cycle(0UL)
  let calls = publisher.transport.take_calls()
  let updates = transport_request_updates(calls, 41)
  assert_eq(updates.length(), 1)
  assert_true(updates[0].parameters.contains(NewGroupRequest(0UL)))
  publisher.request_ok(41)
  core.cycle(0UL)
  publisher.publish_state_notify(41, [LargestObject(2UL, 0UL)])
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  sub.request_update(42, 6UL, [NewGroupRequest(2UL)])
  core.cycle(0UL)
  assert_true(
    transport_request_updates(publisher.transport.take_calls(), 41).is_empty(),
  )
  sub.request_update(42, 8UL, [NewGroupRequest(5UL)])
  core.cycle(0UL)
  let calls = publisher.transport.take_calls()
  let updates = transport_request_updates(calls, 41)
  assert_eq(updates.length(), 1)
  assert_true(updates[0].parameters.contains(NewGroupRequest(5UL)))
  publisher.request_ok(41)
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  sub.request_update(42, 10UL, [NewGroupRequest(4UL)])
  core.cycle(0UL)
  assert_true(
    transport_request_updates(publisher.transport.take_calls(), 41).is_empty(),
  )
  publisher.publish_state_notify(41, [LargestObject(3UL, 0UL)])
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  sub.request_update(42, 12UL, [NewGroupRequest(4UL)])
  core.cycle(0UL)
  let calls = publisher.transport.take_calls()
  let updates = transport_request_updates(calls, 41)
  assert_eq(updates.length(), 1)
  assert_true(updates[0].parameters.contains(NewGroupRequest(4UL)))
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "NEW_GROUP_REQUEST is not forwarded without dynamic groups" {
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
  ignore(publisher.transport.take_calls())
  sub.request_update(42, 4UL, [NewGroupRequest(0UL)])
  core.cycle(0UL)
  assert_true(
    transport_request_updates(publisher.transport.take_calls(), 41).is_empty(),
  )
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "NEW_GROUP_REQUEST coalesces while an upstream update is pending" {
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
  sub.request_update(42, 4UL, [NewGroupRequest(0UL)])
  core.cycle(0UL)
  sub.request_update(42, 6UL, [NewGroupRequest(1UL)])
  core.cycle(0UL)
  let calls = publisher.transport.take_calls()
  let updates = transport_request_updates(calls, 41)
  assert_eq(updates.length(), 1)
  assert_true(updates[0].parameters.contains(NewGroupRequest(0UL)))
  publisher.request_ok(41)
  core.cycle(0UL)
  let flush_calls = publisher.transport.take_calls()
  let flushed = transport_request_updates(flush_calls, 41)
  assert_eq(flushed.length(), 1)
  assert_true(flushed[0].parameters.contains(NewGroupRequest(1UL)))
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "namespace-routed subscription forwards NEW_GROUP_REQUEST upstream" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish_namespace(40, 0UL, prefix)
  core.cycle(0UL)
  sub.subscribe(42, 2UL, track, parameters=[NewGroupRequest(2UL)])
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  open_relay_request_stream(publisher, 60)
  core.cycle(0UL)
  let calls = publisher.transport.take_calls()
  match transport_subscribe_request(calls, 60) {
    Some(message) =>
      assert_true(message.parameters.contains(NewGroupRequest(2UL)))
    None => fail("expected upstream SUBSCRIBE")
  }
  publisher.subscribe_ok(
    60,
    1UL,
    properties=track_properties_varint(0x30UL, 1UL),
  )
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  sub.request_update(42, 4UL, [NewGroupRequest(3UL)])
  core.cycle(0UL)
  let update_calls = publisher.transport.take_calls()
  let updates = transport_request_updates(update_calls, 60)
  assert_eq(updates.length(), 1)
  assert_true(updates[0].parameters.contains(NewGroupRequest(3UL)))
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "namespace withdrawal cancels upstream SUBSCRIBE" {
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
  ignore(publisher.transport.take_calls())
  open_relay_request_stream(publisher, 60)
  core.cycle(0UL)
  publisher.subscribe_ok(60, 1UL)
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  ignore(publisher.driver.receive(StreamReset(StreamId(40), 1UL)))
  core.cycle(0UL)
  let publisher_calls = publisher.transport.take_calls()
  assert_true(transport_has_abort_on(publisher_calls, 60))
  let sub_calls = sub.transport.take_calls()
  assert_eq(
    transport_publish_done_code(sub_calls, 42),
    Some(@protocol.publish_done_track_ended),
  )
  let hub = core.tracks.get(track_key(track))
  match hub {
    Some(value) => assert_true(value.publishers.is_empty())
    None => ()
  }
  let publisher_conn = core.connections.get(publisher.id).unwrap()
  assert_true(publisher_conn.upstream_subscriptions.is_empty())
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "inbound PUBLISH cancels duplicate namespace-routed upstream SUBSCRIBE" {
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
  ignore(publisher.transport.take_calls())
  open_relay_request_stream(publisher, 60)
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  publisher.publish(41, 2UL, track)
  core.cycle(0UL)
  let publisher_calls = publisher.transport.take_calls()
  assert_true(
    transport_has_abort_on(publisher_calls, 60) ||
    transport_fin_count(publisher_calls, 60) > 0,
  )
  let publisher_conn = core.connections.get(publisher.id).unwrap()
  assert_true(publisher_conn.upstream_subscriptions.is_empty())
  let hub = core.tracks[track_key(track)]
  assert_eq(hub.publishers.length(), 1)
  assert_eq(hub.publishers[0].request_id, RequestId(2UL))
  assert_true(transport_subscribe_ok(sub.transport.take_calls(), 42) is Some(_))
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "upstream PUBLISH_DONE propagates downstream" {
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
  ignore(publisher.transport.take_calls())
  open_relay_request_stream(publisher, 60)
  core.cycle(0UL)
  publisher.subscribe_ok(60, 1UL)
  core.cycle(0UL)
  ignore(publisher.transport.take_calls())
  ignore(sub.transport.take_calls())
  ignore(
    publisher.driver.receive(
      StreamData(
        StreamId(60),
        @protocol.encode_publish_done({
          code: @protocol.publish_done_track_ended,
          stream_count: 0UL,
          reason: b"",
        }).unwrap(),
      ),
    ),
  )
  core.cycle(0UL)
  let sub_calls = sub.transport.take_calls()
  assert_eq(
    transport_publish_done_code(sub_calls, 42),
    Some(@protocol.publish_done_track_ended),
  )
  let publisher_conn = core.connections.get(publisher.id).unwrap()
  assert_true(publisher_conn.upstream_subscriptions.is_empty())
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}
