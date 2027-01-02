///|
test "datagram length overflow is recorded for the publisher side" {
  let harness = RelayHarness::new()
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  harness.peer_subscribe(41, 2UL, track)
  harness.core.cycle(0UL)
  ignore(
    harness.driver.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=0),
    ),
  )
  let datagram = @protocol.ObjectDatagram::{
    track_alias: 1UL,
    group_id: 0UL,
    object_id: 0UL,
    publisher_priority: None,
    end_of_group: false,
    properties: b"",
    status: Normal,
    payload: b"x",
  }
  ignore(
    harness.driver.receive(
      DatagramReceived(@protocol.encode_object_datagram(datagram).unwrap()),
    ),
  )
  harness.core.cycle(0UL)
  let stats = harness.core.stats()
  assert_eq(stats.dropped_datagrams, 1UL)
  let failures = harness.core.take_failures()
  assert_eq(failures.length(), 1)
  assert_true(failures[0] is DroppedDatagram(_, _, DatagramTooLarge(_, _)))
  assert_true(harness.core.connection_active(harness.id))
}

///|
test "session error classification separates stale and unexpected failures" {
  let harness = RelayHarness::new()
  harness.connect()
  harness.core.record_session_error(harness.id, SubscriptionNotAccepted)
  assert_eq(harness.core.stats().stale_session_errors, 1UL)
  assert_eq(harness.core.stats().unexpected_session_errors, 0UL)
  assert_true(harness.core.take_failures().is_empty())
  harness.core.record_session_error(harness.id, DatagramTooLarge(4, 2))
  assert_eq(harness.core.stats().unexpected_session_errors, 1UL)
  let failures = harness.core.take_failures()
  assert_eq(failures.length(), 1)
  assert_true(failures[0] is UnexpectedSessionError(_, DatagramTooLarge(_, _)))
}

///|
test "failed driver notices are discarded and counted as a driver failure" {
  let harness = RelayHarness::new()
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  ignore(harness.driver.receive(TransportFailed(Unavailable)))
  harness.core.cycle(0UL)
  assert_false(harness.core.tracks.contains(track_key(track)))
  assert_false(harness.core.connection_exists(harness.id))
  assert_true(harness.closed.val)
  assert_true(harness.driver.take_notices().is_empty())
  let stats = harness.core.stats()
  assert_eq(stats.driver_failures, 1UL)
  let failures = harness.core.take_failures()
  assert_eq(failures.length(), 1)
  assert_true(failures[0] is DriverFailed(_, _))
}

///|
test "fatal transport send fails the driver and is reported by the relay" {
  let harness = RelayHarness::new()
  harness.connect()
  let track = @protocol.TrackName::from_utf8_field("demo", "video")
  harness.peer_publish(40, 0UL, track)
  harness.core.cycle(0UL)
  harness.peer_subscribe(41, 2UL, track)
  harness.core.cycle(0UL)
  let header = test_object_header(1UL, 0UL)
  ignore(
    harness.driver.receive(InboundStreamStarted(StreamId(50), Unidirectional)),
  )
  ignore(
    harness.driver.receive(
      StreamData(
        StreamId(50),
        @protocol.encode_subgroup_stream(header, [test_object_frame(0UL, b"a")]).unwrap(),
      ),
    ),
  )
  harness.core.cycle(0UL)
  assert_true(harness.transport.complete_open(Opened(StreamId(70))))
  harness.transport.script_send(Fatal(Unavailable))
  harness.core.cycle(0UL)
  assert_true(harness.driver.failed())
  assert_false(harness.core.connection_exists(harness.id))
  assert_eq(harness.core.stats().driver_failures, 1UL)
  let failures = harness.core.take_failures()
  assert_true(failures[0] is DriverFailed(_, _))
}

///|
test "driver failure records the driver failure reason" {
  let harness = RelayHarness::new()
  harness.connect()
  ignore(harness.driver.receive(TransportFailed(Unavailable)))
  harness.core.cycle(0UL)
  let failures = harness.core.take_failures()
  assert_eq(failures.length(), 1)
  assert_eq(failures[0], DriverFailed(harness.id, Some(Transport(Unavailable))))
}
