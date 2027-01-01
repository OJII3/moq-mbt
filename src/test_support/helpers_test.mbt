///|
test "fake clock is monotonic and injectable" {
  let clock = @test_support.FakeClock::new(now_ms=10UL)
  assert_eq(clock.now(), 10UL)
  assert_eq(clock.advance(5UL), 15UL)
  assert_eq(clock.set(3UL), 15UL)
  assert_eq(clock.set(40UL), 40UL)
  let source = clock.clock()
  assert_eq(source(), 40UL)
  ignore(clock.advance(2UL))
  assert_eq(source(), 42UL)
}

///|
test "session helpers create client and server Draft 22 sessions" {
  let client = @test_support.client_session()
  assert_eq(client.start_effects().unwrap().actions(), [
    OpenStream(Unidirectional, Control),
  ])
  let server = @test_support.server_session()
  assert_eq(server.start_effects().unwrap().actions(), [
    OpenStream(Unidirectional, Control),
  ])
}

///|
test "session_driver helper dispatches start effects and reports peer close" {
  let session = @test_support.client_session()
  let transport = @test_support.ScriptedTransport::new()
  let driver = @test_support.session_driver(transport, session)
  assert_eq(driver.dispatch(session.start_effects().unwrap()), Accepted)
  assert_eq(transport.take_calls(), [OpenStream(Unidirectional, Control)])
  assert_true(transport.complete_open(Opened(StreamId(10L))))
  let setup_writes = transport.take_calls()
  assert_true(setup_writes.length() > 0)
  assert_true(transport.complete_send(StreamId(10L), Written))
  ignore(driver.take_notices())
  assert_eq(driver.receive(PeerClosed(0UL)), Closed)
  assert_eq(driver.take_notices(), [Lifecycle(SessionEndedNotice(Peer(0UL)))])
  assert_true(driver.is_closed())
}

///|
test "session driver helper installs the fake clock" {
  let clock = @test_support.FakeClock::new(now_ms=100UL)
  let transport = @test_support.ScriptedTransport::new()
  let session = @test_support.client_session()
  let driver = @test_support.session_driver_with_clock(
    transport,
    session,
    clock.clock(),
  )
  assert_eq(driver.dispatch(session.start_effects().unwrap()), Accepted)
  ignore(clock.advance(50UL))
  driver.pump()
  assert_false(driver.failed())
  assert_true(transport.complete_open(Opened(StreamId(10L))))
  assert_true(transport.take_calls().length() > 0)
}

///|
test "scripted transport retries sends in order" {
  let transport = @test_support.ScriptedTransport::new()
  transport.script_sends([Retry, Accepted])
  let session = @test_support.client_session()
  let driver = @test_support.session_driver(transport, session)
  assert_eq(
    driver.dispatch({
      actions: [SendChunk(StreamId(10L), b"first")],
      notices: [],
    }),
    Accepted,
  )
  assert_eq(driver.pending_action_count(), 1)
  let first_calls = transport.take_calls()
  assert_eq(first_calls.length(), 1)
  driver.pump()
  assert_eq(driver.pending_action_count(), 0)
  let retried_calls = transport.take_calls()
  assert_eq(retried_calls.length(), 1)
  assert_true(retried_calls[0] is Send(StreamId(10L), b"first", false))
}

///|
test "set_send_acceptance changes the default for unscripted sends" {
  let transport = @test_support.ScriptedTransport::new()
  transport.set_send_acceptance(Retry)
  let session = @test_support.client_session()
  let driver = @test_support.session_driver(transport, session)
  assert_eq(
    driver.dispatch({
      actions: [SendChunk(StreamId(10L), b"first")],
      notices: [],
    }),
    Accepted,
  )
  assert_eq(driver.pending_action_count(), 1)
  assert_eq(transport.take_calls().length(), 1)
  driver.pump()
  assert_eq(driver.pending_action_count(), 1)
  assert_eq(transport.take_calls().length(), 1)
  transport.set_send_acceptance(Accepted)
  driver.pump()
  assert_eq(driver.pending_action_count(), 0)
  assert_eq(transport.take_calls().length(), 1)
}

///|
test "scripted transport Fatal fails the driver" {
  let transport = @test_support.ScriptedTransport::new()
  transport.script_sends([Fatal(Unavailable)])
  let session = @test_support.client_session()
  let driver = @test_support.session_driver(transport, session)
  ignore(
    driver.dispatch({
      actions: [SendChunk(StreamId(10L), b"first")],
      notices: [],
    }),
  )
  assert_true(driver.failed())
  assert_true(driver.is_closed())
  assert_eq(driver.failure(), Some(Transport(Unavailable)))
  assert_eq(driver.take_notices(), [
    Lifecycle(SessionEndedNotice(Transport(Unavailable))),
  ])
}

///|
test "scripted transport exposes pending limits and TooLarge" {
  let transport = @test_support.ScriptedTransport::new()
  transport.script_sends([Retry])
  let session = @test_support.client_session()
  let driver = @test_support.session_driver(transport, session, config={
    ..@driver.SessionDriverConfig::default(),
    max_pending_actions: 1,
    max_pending_bytes: 4L,
  })
  assert_eq(
    driver.dispatch({ actions: [SendChunk(StreamId(10L), b"ab")], notices: [], }),
    Accepted,
  )
  assert_eq(
    driver.dispatch({ actions: [SendChunk(StreamId(10L), b"cd")], notices: [], }),
    QueueFull,
  )
  assert_eq(
    driver.dispatch({
      actions: [SendChunk(StreamId(10L), b"abcde")],
      notices: [],
    }),
    TooLarge,
  )
  driver.pump()
  assert_eq(driver.pending_action_count(), 0)
}

///|
test "scripted transport reports notice overflow as backpressure" {
  let transport = @test_support.ScriptedTransport::new()
  let session = @test_support.client_session()
  let driver = @test_support.session_driver(transport, session, config={
    ..@driver.SessionDriverConfig::default(),
    max_pending_notices: 1,
  })
  assert_eq(
    driver.receive(DatagramSendFailed(DatagramToken(1UL), Unavailable)),
    Accepted,
  )
  assert_eq(
    driver.receive(DatagramSendFailed(DatagramToken(2UL), Unavailable)),
    Backpressure,
  )
  assert_true(driver.backpressured())
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(1UL), Unavailable)),
  ])
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(2UL), Unavailable)),
  ])
  assert_false(driver.backpressured())
}

///|
test "scripted transport notice overflow can fail terminally" {
  let transport = @test_support.ScriptedTransport::new()
  let session = @test_support.client_session()
  let driver = @test_support.session_driver(transport, session, config={
    ..@driver.SessionDriverConfig::default(),
    max_pending_notices: 1,
    pending_overflow: FailSession,
  })
  assert_eq(
    driver.receive(DatagramSendFailed(DatagramToken(1UL), Unavailable)),
    Accepted,
  )
  assert_eq(
    driver.receive(DatagramSendFailed(DatagramToken(2UL), Unavailable)),
    DriverFailed,
  )
  assert_eq(driver.failure(), Some(PendingOverflow))
  assert_true(
    transport.take_calls()
    is [CloseConnection(1UL, b"driver pending queue overflow")],
  )
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(1UL), Unavailable)),
  ])
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(2UL), Unavailable)),
  ])
}

///|
test "bulk scripted acceptance helpers append FIFO results" {
  let transport = @test_support.ScriptedTransport::new()
  transport.script_opens([Retry, Accepted])
  transport.script_sends([Accepted])
  transport.script_datagrams([Retry, Accepted])
  let session = @test_support.client_session()
  let driver = @test_support.session_driver(transport, session)
  assert_eq(driver.dispatch(session.start_effects().unwrap()), Accepted)
  assert_eq(transport.take_calls(), [OpenStream(Unidirectional, Control)])
  driver.pump()
  assert_eq(transport.take_calls(), [OpenStream(Unidirectional, Control)])
  assert_true(transport.complete_open(Opened(StreamId(10L))))
  ignore(transport.take_calls())
  assert_eq(
    driver.dispatch({
      actions: [SendDatagram(DatagramToken(0UL), b"d")],
      notices: [],
    }),
    Accepted,
  )
  assert_eq(transport.take_calls().length(), 1)
  driver.pump()
  assert_eq(transport.take_calls().length(), 1)
}
