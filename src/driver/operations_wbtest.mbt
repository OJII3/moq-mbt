///|
fn operations_demo_track() -> @protocol.TrackName {
  { namespace_fields: [b"demo"], name: b"video", }
}

///|
test "driver operations route actions and notices while returning results" {
  let transport = FakeTransport::new()
  let session = driver_ready_session()
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  let ops = driver.operations()
  let track = operations_demo_track()
  let request_id = ops.publish_track(track, TrackAlias(1UL)).unwrap()
  assert_eq(request_id, RequestId(0UL))
  assert_eq(transport.opens.length(), 1)
  assert_eq(transport.opens[0].0, Bidirectional)
  assert_eq(transport.opens[0].1, Request(request_id))
  assert_eq(driver.take_notices(), [])
  assert_eq(ops.close(1UL, b"bye"), Ok(()))
  assert_eq(transport.closes, [(1UL, b"bye")])
  assert_eq(driver.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(1UL, b"bye"))),
  ])
}

///|
test "driver operations map session errors while preserving notices" {
  let transport = FakeTransport::new()
  let session = driver_session()
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  let ops = driver.operations()
  assert_eq(ops.start(), Ok(()))
  assert_eq(transport.opens.length(), 1)
  assert_eq(ops.start(), Err(Session(UnexpectedMessage)))
  assert_false(driver.failed())
  let effects = session
    .receive_effects(DatagramSendFailed(DatagramToken(1UL), Unavailable))
    .unwrap()
  route_session_notices(driver, effects)
  assert_eq(effects.actions(), [])
  assert_eq(ops.start(), Err(Session(UnexpectedMessage)))
  assert_false(driver.failed())
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(1UL), Unavailable)),
  ])
}

///|
test "driver operations reject after driver failure without mutating session" {
  let track = operations_demo_track()
  let session = @session.Session::new(Client, Draft22, { options: [], }, desired_subscriptions=[
    { track, parameters: [], },
  ]).unwrap()
  let transport = FakeTransport::new()
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  let ops = driver.operations()
  ignore(driver.receive(TransportFailed(Backend(-12L))))
  assert_true(driver.failed())
  assert_true(driver.is_closed())
  assert_true(ops.is_closed())
  assert_true(ops.failed())
  assert_eq(driver.next_deadline_ms(), None)
  assert_eq(
    ops.forget_desired_subscriptions(track),
    Err(Driver(Transport(Backend(-12L)))),
  )
  let desired = ops.desired_subscriptions()
  assert_eq(desired.length(), 1)
  assert_eq(desired[0].track, track)
  assert_eq(ops.start(), Err(Driver(Transport(Backend(-12L)))))
  assert_true(transport.opens.is_empty())
}

///|
test "driver operations report pending overflow in FailSession mode" {
  let transport = FakeTransport::new()
  let session = driver_timed_publisher()
  let driver = SessionDriver::new(transport, session, {
    ..driver_config(8, 8, 8),
    max_pending_bytes: 4L,
    pending_overflow: FailSession,
  })
  let ops = driver.operations()
  driver.set_now_ms(100UL)
  let result = ops.send_object_datagram(StreamId(40L), {
    track_alias: 1UL,
    group_id: 0UL,
    object_id: 0UL,
    publisher_priority: None,
    end_of_group: false,
    properties: b"",
    status: Normal,
    payload: b"payload",
  })
  assert_eq(result, Err(Driver(PendingOverflow)))
  assert_true(driver.failed())
  assert_eq(driver.failure(), Some(PendingOverflow))
  assert_eq(transport.closes, [(1UL, b"driver pending queue overflow")])
  assert_eq(driver.take_notices(), [
    Datagram(DatagramQueuedNotice(DatagramToken(0UL))),
  ])
}

///|
test "driver operations stage actions under backpressure and keep order" {
  let transport = FakeTransport::new()
  transport.datagram_acceptance = Retry
  let session = driver_timed_publisher()
  let driver = SessionDriver::new(transport, session, {
    ..driver_config(8, 8, 8),
    max_pending_actions: 1,
  })
  let ops = driver.operations()
  driver.set_now_ms(100UL)
  let datagram = @protocol.ObjectDatagram::{
    track_alias: 1UL,
    group_id: 0UL,
    object_id: 0UL,
    publisher_priority: None,
    end_of_group: false,
    properties: b"",
    status: Normal,
    payload: b"payload",
  }
  assert_eq(
    ops.send_object_datagram(StreamId(40L), datagram),
    Ok(DatagramToken(0UL)),
  )
  assert_eq(driver.pending_action_count(), 1)
  assert_false(driver.backpressured())
  assert_eq(
    ops.send_object_datagram(StreamId(40L), { ..datagram, object_id: 1UL, }),
    Ok(DatagramToken(1UL)),
  )
  assert_eq(driver.pending_action_count(), 1)
  assert_true(driver.backpressured())
  assert_true(ops.backpressured())
  assert_false(driver.failed())
  assert_eq(driver.take_notices(), [
    Datagram(DatagramQueuedNotice(DatagramToken(0UL))),
    Datagram(DatagramQueuedNotice(DatagramToken(1UL))),
  ])
  transport.datagram_acceptance = Accepted
  driver.pump()
  assert_eq(driver.pending_action_count(), 0)
  assert_false(driver.backpressured())
  assert_eq(transport.datagram_callbacks.length(), 2)
}

///|
test "driver operations map transport failure during pump" {
  let transport = FakeTransport::new()
  transport.datagram_acceptance = Fatal(Backend(-9L))
  let session = driver_timed_publisher()
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  let ops = driver.operations()
  driver.set_now_ms(100UL)
  let result = ops.send_object_datagram(StreamId(40L), {
    track_alias: 1UL,
    group_id: 0UL,
    object_id: 0UL,
    publisher_priority: None,
    end_of_group: false,
    properties: b"",
    status: Normal,
    payload: b"payload",
  })
  assert_eq(result, Err(Driver(Transport(Backend(-9L)))))
  assert_true(driver.failed())
  assert_eq(driver.failure(), Some(Transport(Backend(-9L))))
}

///|
test "driver object writer handles route actions through the driver" {
  let transport = FakeTransport::new()
  let session = driver_timed_publisher()
  let driver = SessionDriver::new(transport, session, driver_config(16, 16, 16))
  let ops = driver.operations()
  driver.set_now_ms(100UL)
  let group = ops.open_object_group(StreamId(40L), 0UL).unwrap()
  let first_token = group.token()
  assert_eq(transport.opens.length(), 1)
  assert_eq(transport.opens[0].1, Object(first_token))
  transport.complete_open(Opened(StreamId(50L)))
  assert_eq(driver.take_opened_streams(), [(Object(first_token), StreamId(50L))])
  assert_eq(transport.sends.length(), 1)
  let sends_before_objects = transport.sends.length()
  assert_eq(group.send(b"one"), Ok(()))
  assert_eq(transport.sends.length(), sends_before_objects + 1)
  assert_eq(transport.sends[sends_before_objects].0, StreamId(50L))
  assert_eq(
    group.send_frame({
      object_id: 1UL,
      status: Normal,
      properties: b"",
      payload: b"two",
    }),
    Ok(()),
  )
  assert_eq(transport.sends.length(), sends_before_objects + 2)
  let object = group.begin_object(4UL).unwrap()
  assert_eq(transport.sends.length(), sends_before_objects + 3)
  let _ = driver.operations()
  driver.set_now_ms(110UL)
  assert_eq(object.write(b"da"), Ok(()))
  assert_eq(transport.sends.length(), sends_before_objects + 4)
  assert_eq(object.write(b"ta"), Ok(()))
  assert_eq(transport.sends.length(), sends_before_objects + 5)
  assert_eq(object.finish(), Ok(()))
  assert_eq(transport.sends.length(), sends_before_objects + 5)
  assert_eq(group.rotate(), Ok(()))
  let second_token = group.token()
  assert_false(second_token == first_token)
  assert_eq(transport.sends.length(), sends_before_objects + 6)
  assert_eq(transport.sends[sends_before_objects + 5].0, StreamId(50L))
  assert_eq(transport.sends[sends_before_objects + 5].2, true)
  assert_eq(transport.opens.length(), 2)
  assert_eq(transport.opens[1].1, Object(second_token))
  transport.complete_open(Opened(StreamId(51L)))
  assert_eq(transport.sends.length(), sends_before_objects + 7)
  assert_eq(group.finish(), Ok(()))
  assert_eq(transport.sends.length(), sends_before_objects + 8)
  assert_eq(transport.sends[sends_before_objects + 7].0, StreamId(51L))
  assert_eq(group.abort(7UL), Ok(()))
  assert_eq(transport.aborts, [(StreamId(51L), 7UL)])
}

///|
test "driver operations forward session queries and desired subscriptions" {
  let session = driver_timed_publisher()
  let driver = SessionDriver::new(
    FakeTransport::new(),
    session,
    driver_config(8, 8, 8),
  )
  let ops = driver.operations()
  let track = operations_demo_track()
  assert_eq(ops.state(), Active)
  assert_eq(ops.max_datagram_length(), 65535)
  assert_eq(ops.track_for_request(RequestId(0UL)), Some(track))
  assert_eq(ops.track_alias_for_request(RequestId(0UL)), Some(TrackAlias(1UL)))
  assert_eq(ops.subscription_track(StreamId(40L)), Some(track))
  assert_eq(ops.desired_subscriptions(), [])
  let other_track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"audio",
  }
  let request_id = ops.subscribe_track(other_track).unwrap()
  assert_eq(ops.track_for_request(request_id), Some(other_track))
  assert_eq(ops.track_alias_for_request(request_id), None)
  let desired = ops.desired_subscriptions()
  assert_eq(desired.length(), 1)
  assert_eq(desired[0].track, other_track)
  assert_eq(ops.forget_desired_subscriptions(other_track), Ok(()))
  assert_eq(ops.desired_subscriptions(), [])
  assert_eq(
    ops.subscribe_tracks_allows_track(RequestId(99UL), b""),
    Err(Session(UnknownRequest)),
  )
}

///|
test "driver operation error message and Show agree" {
  let pending : SessionOperationError = Driver(PendingOverflow)
  assert_eq(pending.message(), "Driver pending queue overflow")
  assert_eq(pending.to_string(), "Driver pending queue overflow")
  let closed : SessionOperationError = Session(SessionClosed)
  assert_eq(closed.message(), "Session is closed")
  assert_eq(closed.to_string(), "Session is closed")
  let transport_failed : SessionOperationError = Driver(Transport(Backend(-7L)))
  assert_eq(transport_failed.message(), "Transport backend failed with code -7")
  assert_eq(transport_failed.to_string(), transport_failed.message())
}

///|
test "driver operations send PUBLISH_STATE_NOTIFY on an accepted subscription" {
  let transport = FakeTransport::new()
  let session = driver_timed_publisher()
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  let ops = driver.operations()
  let parameters : Array[@protocol.MessageParameter] = [Forward(false)]
  assert_eq(ops.publish_state_notify(StreamId(40), parameters), Ok(()))
  assert_eq(transport.sends.length(), 1)
  assert_eq(transport.sends[0].0, StreamId(40L))
  match @protocol.decode_control(transport.sends[0].1) {
    Complete(PublishStateNotify(message), _) =>
      assert_eq(message.parameters, parameters)
    _ => fail("expected PUBLISH_STATE_NOTIFY")
  }
  assert_eq(driver.take_notices(), [])
  assert_false(driver.failed())
  assert_eq(
    ops.publish_state_notify(StreamId(99), []),
    Err(Session(UnknownStream)),
  )
  assert_false(driver.failed())
}

///|
test "driver operations expose the peer MAX_REQUEST_UPDATES limit" {
  let transport = FakeTransport::new()
  let session = @session.Session::new(Client, Draft22, { options: [], }).unwrap()
  session.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  let ops = driver.operations()
  assert_eq(ops.peer_max_request_updates(), 0UL)
  assert_eq(ops.start(), Ok(()))
  assert_eq(driver.receive(StreamOpened(Control, StreamId(10))), Accepted)
  assert_eq(
    driver.receive(InboundStreamStarted(StreamId(11), Unidirectional)),
    Accepted,
  )
  let setup = @protocol.encode_setup({
    options: [{ kind: 8, value: Integer(7), }],
  }).unwrap()
  assert_eq(driver.receive(StreamData(StreamId(11), setup)), Accepted)
  assert_eq(ops.peer_max_request_updates(), 7UL)
}

///|
test "direct operations are pure reads without clock advance or notices" {
  let transport = FakeTransport::new()
  let session = driver_timed_publisher()
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  let now = Ref(100UL)
  driver.set_clock(fn() { now.val })
  let ops = driver.operations()
  assert_eq(ops.state(), Active)
  assert_eq(ops.track_for_request(RequestId(99UL)), None)
  assert_eq(driver.last_clock_ms, None)
  assert_eq(driver.take_notices(), [])
  assert_eq(driver.pending_action_count(), 0)
  assert_false(driver.failed())
  assert_eq(driver.last_clock_ms, None)
}

///|
test "driver failure reasons expose user-facing messages" {
  assert_eq(
    SessionDriverFailureReason::SessionError(UnexpectedMessage).message(),
    "Message or operation is unexpected in the current state",
  )
  assert_eq(
    SessionDriverFailureReason::Transport(Backend(-12L)).message(),
    "Transport backend failed with code -12",
  )
  assert_eq(
    SessionDriverFailureReason::PendingOverflow.message(),
    "Driver pending queue overflow",
  )
  assert_eq(
    SessionDriverFailureReason::PendingOverflow.to_string(),
    "Driver pending queue overflow",
  )
}
