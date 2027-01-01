///|
test "PUBLISH LargestObject seeds SUBSCRIBE_OK and track status" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track, parameters=[LargestObject(5UL, 10UL)])
  core.cycle(0UL)
  let hub = core.tracks[track_key(track)]
  assert_eq(hub.largest_object, Some((5UL, 10UL)))
  assert_true(hub.cache.tail is None)
  assert_eq(track_status_response(hub, []).parameters, [
    LargestObject(5UL, 10UL),
  ])
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  let calls = sub.transport.take_calls()
  match transport_subscribe_ok(calls, 42) {
    Some(response) => assert_eq(response.parameters, [LargestObject(5UL, 10UL)])
    None => fail("expected SUBSCRIBE_OK")
  }
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "received object advances largest object beyond upstream LargestObject" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  let sub = RelayPeer::new(core)
  publisher.connect()
  sub.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track, parameters=[LargestObject(1UL, 0UL)])
  core.cycle(0UL)
  feed_test_object(publisher, 60, 2UL, 3UL, b"x")
  core.cycle(0UL)
  let hub = core.tracks[track_key(track)]
  assert_eq(hub.largest_object, Some((2UL, 3UL)))
  assert_eq(hub.cache.tail, Some((2UL, 3UL)))
  sub.subscribe(42, 2UL, track)
  core.cycle(0UL)
  ignore(sub.transport.take_calls())
  sub.request_update(42, 4UL, [])
  core.cycle(0UL)
  let calls = sub.transport.take_calls()
  match transport_request_ok(calls, 42) {
    Some(response) => assert_eq(response.parameters, [LargestObject(2UL, 3UL)])
    None => fail("expected REQUEST_UPDATE_OK")
  }
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "datagram object advances largest object" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  publisher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track)
  core.cycle(0UL)
  let datagram = @protocol.ObjectDatagram::{
    track_alias: 1UL,
    group_id: 3UL,
    object_id: 4UL,
    publisher_priority: None,
    end_of_group: false,
    properties: b"",
    status: Normal,
    payload: b"datagram",
  }
  ignore(
    publisher.driver.receive(
      DatagramReceived(@protocol.encode_object_datagram(datagram).unwrap()),
    ),
  )
  core.cycle(0UL)
  let hub = core.tracks[track_key(track)]
  assert_eq(hub.largest_object, Some((3UL, 4UL)))
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}

///|
test "PUBLISH_STATE_NOTIFY LargestObject advances largest object" {
  let core = RelayCore::new(RelayConfig::default())
  let publisher = RelayPeer::new(core)
  publisher.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  publisher.publish(41, 0UL, track, parameters=[LargestObject(1UL, 0UL)])
  core.cycle(0UL)
  publisher.publish_state_notify(41, [LargestObject(4UL, 5UL)])
  core.cycle(0UL)
  let hub = core.tracks[track_key(track)]
  assert_eq(hub.largest_object, Some((4UL, 5UL)))
  assert_eq(core.stats().unexpected_session_errors, 0UL)
}
