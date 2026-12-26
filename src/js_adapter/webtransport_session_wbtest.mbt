///|
extern "js" fn test_fake_transport_raw() -> @js.Any =
  #| () => ({ close() {} })

///|
extern "js" fn test_datagram_stream_raw() -> @js.Any =
  #| () => {
  #|   let controller;
  #|   const readable = new ReadableStream({
  #|     start(c) { controller = c; },
  #|   });
  #|   const writable = new WritableStream({ write() {} });
  #|   return {
  #|     datagrams: { maxDatagramSize: 1024, readable, writable },
  #|     push(count, size) {
  #|       for (let i = 0; i < count; i++) {
  #|         controller.enqueue(new Uint8Array(size));
  #|       }
  #|     },
  #|   };
  #| }

///|
extern "js" fn test_push_datagrams(
  raw : @js.Any,
  count : Int32,
  size : Int32,
) -> Unit =
  #| (raw, count, size) => { raw.push(count, size); }

///|
fn test_connection_with_send_budget() -> WebTransportConnection {
  let closed : @js.Promise[WebTransportClose] = @js.Promise::resolve(LocalClose)
  test_connection_with_closed(closed)
}

///|
fn test_connection_with_closed(
  closed : @js.Promise[WebTransportClose],
) -> WebTransportConnection {
  let locally_closed = Ref(false)
  let ready : @js.Promise[Result[String, WebTransportFailure]] = @js.Promise::resolve(
    Ok("moqt-22"),
  )
  {
    raw: test_fake_transport_raw(),
    ready,
    closed,
    locally_closed,
    negotiated_version: Ref(Some(Draft22)),
    stream_manager: {
      raw: @js.undefined(),
      locally_closed,
      streams: Map([]),
      active_incoming: 0,
      active_outgoing: 0,
      events: @deque.from_array([]),
      event_waiters: @deque.from_array([]),
      next_stream_ref: Ref(1L),
      pending_stream_opens: Ref(0),
      send_budget: SendQueueBudget::new(
        max_pending_stream_sends, max_pending_stream_send_bytes,
      ),
      pending_event_bytes: Ref(0),
      connection_ended: Ref(false),
      final_close: Ref(None),
      read_paused: Ref(false),
      read_resume_waiters: @deque.from_array([]),
      event_queue_count_overflows: 0,
      event_queue_byte_overflows: 0,
      active_stream_limit_overflows: 0,
      last_overflow: None,
    },
    datagram_manager: {
      reader: None,
      writer: None,
      datagrams: @js.undefined(),
      queue: @deque.from_array([]),
      waiters: @deque.from_array([]),
      send_budget: SendQueueBudget::new(
        max_pending_datagram_sends, max_pending_datagram_send_bytes,
      ),
      pending_receive_bytes: Ref(0),
      receive_queue_full: Ref(false),
      receive_failure: Ref(None),
      ended: Ref(false),
      read_paused: Ref(false),
      read_resume_waiters: @deque.from_array([]),
    },
  }
}

///|
async test "web transport stream reader stops on connection close without masking the close cause" {
  let closed : @js.Promise[WebTransportClose] = @js.Promise::resolve(
    PeerClose({ close_code: 37L, reason: "peer done", }),
  )
  let connection = test_connection_with_closed(closed)
  let session = @session.Session::new(Client, Draft22, { options: [], }).unwrap()
  let driver = WebTransportSessionDriver::new(connection, session)
  driver.active = true
  connection.stream_manager.enqueue_stream_event(
    ConnectionClosed(PeerClose({ close_code: 37L, reason: "peer done", })),
  )
  driver.ensure_stream_reading()
  @js.sleep(1)
  assert_true(driver.receiving_stopped)
  assert_true(driver.active)
  assert_false(driver.driver.failed())
  match connection.closed().wait() {
    PeerClose(info) => assert_eq(info.close_code, 37L)
    _ => fail("the close cause was not reported by closed()")
  }
}

///|
async test "web transport paused datagram reader keeps the receive queue bounded" {
  let raw = test_datagram_stream_raw()
  let manager = WebTransportDatagramManager::new(raw)
  manager.pause_reading()
  manager.start_reading()
  test_push_datagrams(raw, 300, 1)
  @js.sleep(1)
  assert_eq(manager.queue.length(), 0)
  assert_true(manager.read_paused.val)
  manager.resume_reading()
  @js.sleep(1)
  assert_eq(manager.queue.length(), max_pending_datagram_receives)
  assert_true(manager.receive_queue_full.val)
  for _ in 0..<max_pending_datagram_receives {
    assert_true(manager.next_datagram().wait() is DatagramReceived(_))
  }
  assert_true(manager.next_datagram().wait() is DatagramReceiveQueueFull)
}

///|
async test "web transport datagram receive queue enforces its byte bound" {
  let raw = test_datagram_stream_raw()
  let manager = WebTransportDatagramManager::new(raw)
  manager.start_reading()
  test_push_datagrams(raw, 2, 600 * 1024)
  @js.sleep(1)
  assert_eq(manager.queue.length(), 1)
  assert_true(manager.receive_queue_full.val)
}

///|
test "web transport write failure classification separates connection and stream errors" {
  let reset = WebTransportFailure::{
    name: "WebTransportError",
    message: "reset",
    source: Some("stream"),
    stream_error_code: Some(7L),
  }
  assert_eq(write_failure_outcome(reset), WriteReset(7UL))
  let queue_full = WebTransportFailure::{
    name: "QuotaExceededError",
    message: "stream send queue is full",
    source: Some("stream"),
    stream_error_code: None,
  }
  assert_eq(write_failure_outcome(queue_full), WriteCanceled)
  let stream_local = WebTransportFailure::{
    name: "InvalidStateError",
    message: "unknown stream",
    source: Some("stream"),
    stream_error_code: None,
  }
  assert_eq(write_failure_outcome(stream_local), WriteCanceled)
  let closed = WebTransportFailure::{
    name: "InvalidStateError",
    message: "connection is closed",
    source: Some("session"),
    stream_error_code: None,
  }
  assert_eq(write_failure_outcome(closed), WriteFailed(Closed))
  let transport_fail = WebTransportFailure::{
    name: "NetworkError",
    message: "connection failed",
    source: Some("session"),
    stream_error_code: None,
  }
  assert_eq(write_failure_outcome(transport_fail), WriteFailed(Closed))
}

///|
test "web transport failure normalizes nullish and primitive reasons" {
  let nullish = webtransport_failure(@js.null())
  assert_eq(nullish.name, "Error")
  assert_eq(nullish.message, "unknown WebTransport error")
  assert_eq(nullish.source, None)
  assert_eq(nullish.stream_error_code, None)
  let text = webtransport_failure(@js.any("boom"))
  assert_eq(text.name, "Error")
  assert_eq(text.message, "boom")
  let number = webtransport_failure(@js.any(42))
  assert_eq(number.name, "Error")
  assert_eq(number.message, "42")
  let moonbit_error = fail("moonbit boom") catch {
    error => webtransport_failure(@js.any(error))
  }
  assert_eq(moonbit_error.name, "Error")
  assert_true(moonbit_error.message.contains("moonbit boom"))
}

///|
async test "web transport datagram close clears pending failure and queue state" {
  let connection = test_connection_with_send_budget()
  connection.datagram_manager.receive_failure.val = Some({
    name: "NetworkError",
    message: "read failed",
    source: None,
    stream_error_code: None,
  })
  connection.datagram_manager.receive_queue_full.val = true
  connection.datagram_manager.connection_closed()
  assert_true(connection.next_datagram().wait() is DatagramsClosed)
}

///|
async test "web transport datagram receive failure is delivered to next reader" {
  let connection = test_connection_with_send_budget()
  let failure = WebTransportFailure::{
    name: "NetworkError",
    message: "read failed",
    source: None,
    stream_error_code: None,
  }
  connection.datagram_manager.receive_failure.val = Some(failure)
  match connection.next_datagram().wait() {
    DatagramReceiveFailed(actual) => assert_eq(actual.message, "read failed")
    _ => fail("datagram receive failure was not delivered")
  }
  assert_true(connection.next_datagram().wait() is DatagramsClosed)
}

///|
async test "web transport send returns retry when local send budget is full" {
  let connection = test_connection_with_send_budget()
  let reservation = connection.stream_manager.send_budget
    .try_acquire(1024 * 1024)
    .unwrap()
  let transport = WebTransportTransport::{ connection, }
  let outcomes : Array[@driver.TransportWriteOutcome] = []
  assert_eq(
    @driver.SessionTransport::send(transport, StreamId(4L), b"x", false, fn(
      outcome,
    ) {
      outcomes.push(outcome)
    }),
    Retry,
  )
  assert_true(outcomes.is_empty())
  reservation.release()
  assert_eq(
    @driver.SessionTransport::send(transport, StreamId(4L), b"x", false, fn(
      outcome,
    ) {
      outcomes.push(outcome)
    }),
    Accepted,
  )
  @js.sleep(1)
  assert_eq(outcomes, [WriteCanceled])
}

///|
async test "web transport driver retries after local send budget frees without failing" {
  let connection = test_connection_with_send_budget()
  let session = @session.Session::new(Client, Draft22, { options: [], }).unwrap()
  let driver = @driver.SessionDriver::new(
    WebTransportTransport::{ connection, },
    session,
    @driver.SessionDriverConfig::default(),
  )
  let reservation = connection.stream_manager.send_budget
    .try_acquire(1024 * 1024)
    .unwrap()
  assert_eq(driver.dispatch([SendChunk(StreamId(4L), b"x")]), Accepted)
  assert_eq(driver.pending_action_count(), 1)
  assert_false(driver.failed())
  reservation.release()
  driver.pump()
  @js.sleep(1)
  assert_eq(driver.pending_action_count(), 0)
  assert_false(driver.failed())
  assert_eq(driver.take_notices(), [
    Stream(StreamSendFinishedNotice(StreamId(4L), Reset)),
  ])
}

///|
async test "web transport stream-local write errors stay stream-scoped" {
  let connection = test_connection_with_send_budget()
  let session = @session.Session::new(Client, Draft22, { options: [], }).unwrap()
  let driver = @driver.SessionDriver::new(
    WebTransportTransport::{ connection, },
    session,
    @driver.SessionDriverConfig::default(),
  )
  assert_eq(driver.dispatch([SendChunk(StreamId(4L), b"x")]), Accepted)
  @js.sleep(1)
  assert_false(driver.failed())
  assert_eq(driver.failure(), None)
  assert_eq(driver.pending_action_count(), 0)
  assert_eq(driver.take_notices(), [
    Stream(StreamSendFinishedNotice(StreamId(4L), Reset)),
  ])
}

///|
test "web transport receive gate pauses only for notice backpressure" {
  let connection = test_connection_with_send_budget()
  let session = @session.Session::new(Client, Draft22, { options: [], }).unwrap()
  let driver = WebTransportSessionDriver::new(connection, session, driver_config={
    ..@driver.SessionDriverConfig::default(),
    max_pending_actions: 1,
    max_pending_notices: 1,
  })
  driver.active = true
  ignore(connection.stream_manager.send_budget.try_acquire(1024 * 1024))
  assert_eq(driver.driver.dispatch([SendChunk(StreamId(4L), b"x")]), Accepted)
  assert_true(driver.operations().start() is Ok(_))
  assert_true(driver.backpressured())
  assert_false(driver.input_backpressured())
  driver.update_receive_pause()
  assert_false(connection.receiving_paused())
  assert_eq(
    driver.driver.receive(DatagramSendFailed(DatagramToken(1UL), Unavailable)),
    Accepted,
  )
  assert_eq(
    driver.driver.receive(DatagramSendFailed(DatagramToken(2UL), Unavailable)),
    Backpressure,
  )
  assert_true(driver.input_backpressured())
  driver.update_receive_pause()
  assert_true(connection.receiving_paused())
  driver.finish()
}

///|
async test "web transport session driver drains notices FIFO before none" {
  let connection = test_connection_with_send_budget()
  let session = @session.Session::new(Client, Draft22, { options: [], }).unwrap()
  let driver = WebTransportSessionDriver::with_config(
    connection,
    session,
    @driver.SessionDriverConfig::default(),
  )
  assert_eq(
    session.receive(DatagramSendFailed(DatagramToken(1UL), Unavailable)),
    Ok([]),
  )
  assert_eq(
    session.receive(DatagramSendFailed(DatagramToken(2UL), Unavailable)),
    Ok([]),
  )
  match driver.next_notice().wait() {
    Some(
      Datagram(DatagramLocalWriteFailedNotice(DatagramToken(1UL), Unavailable)),
    ) => ()
    Some(_) => fail("unexpected first notice")
    None => fail("missing first notice")
  }
  match driver.next_notice().wait() {
    Some(
      Datagram(DatagramLocalWriteFailedNotice(DatagramToken(2UL), Unavailable)),
    ) => ()
    Some(_) => fail("unexpected second notice")
    None => fail("missing second notice")
  }
  assert_true(driver.next_notice().wait() is None)
}

///|
async test "web transport session driver fails on bounded notice overflow" {
  let connection = test_connection_with_send_budget()
  let session = @session.Session::new(Client, Draft22, { options: [], }).unwrap()
  let driver = WebTransportSessionDriver::new(connection, session, driver_config={
    ..@driver.SessionDriverConfig::default(),
    max_pending_notices: 1,
    pending_overflow: FailSession,
  })
  assert_eq(
    session.receive(DatagramSendFailed(DatagramToken(1UL), Unavailable)),
    Ok([]),
  )
  assert_eq(
    session.receive(DatagramSendFailed(DatagramToken(2UL), Unavailable)),
    Ok([]),
  )
  match driver.next_notice().wait() {
    Some(
      Datagram(DatagramLocalWriteFailedNotice(DatagramToken(1UL), Unavailable)),
    ) => ()
    Some(_) => fail("unexpected first notice")
    None => fail("missing admitted notice")
  }
  assert_true(driver.driver.failed())
  assert_eq(driver.driver.failure(), Some(PendingOverflow))
  assert_true(connection.locally_closed.val)
  match driver.next_notice().wait() {
    Some(
      Datagram(DatagramLocalWriteFailedNotice(DatagramToken(2UL), Unavailable)),
    ) => ()
    Some(_) => fail("unexpected second notice")
    None => fail("missing overflowed notice")
  }
  assert_true(driver.next_notice().wait() is None)
}

///|
test "web transport open stream returns retry when local stream capacity is full" {
  let connection = test_connection_with_send_budget()
  connection.stream_manager.pending_stream_opens.val = max_pending_stream_opens
  let transport = WebTransportTransport::{ connection, }
  let outcomes : Array[@driver.TransportOpenOutcome] = []
  assert_eq(
    @driver.SessionTransport::open_stream(transport, Unidirectional, Control, fn(
      outcome,
    ) {
      outcomes.push(outcome)
    }),
    Retry,
  )
  assert_true(outcomes.is_empty())
}

///|
fn test_ready_session_for_timer() -> @session.Session {
  let session = @session.Session::new(Client, Draft22, { options: [], }).unwrap()
  ignore(
    session.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=65535),
    ),
  )
  ignore(session.start())
  ignore(session.receive(StreamOpened(Control, StreamId(10))))
  ignore(session.receive(InboundStreamStarted(StreamId(11), Unidirectional)))
  ignore(session.receive(StreamData(StreamId(11), b"\xaf\x00\x00\x00")))
  ignore(session.receive(SendCompleted(StreamId(10), Sent)))
  ignore(session.take_notices())
  session
}

///|
test "web transport clock timer is rescheduled only when the deadline changes" {
  let connection = test_connection_with_send_budget()
  let session = test_ready_session_for_timer()
  let driver = WebTransportSessionDriver::with_config(
    connection,
    session,
    @driver.SessionDriverConfig::default(),
  )
  driver.active = true
  driver.schedule_clock()
  let fallback_timer = driver.clock_timer.unwrap()
  assert_eq(driver.clock_scheduled_deadline, None)
  driver.schedule_clock()
  assert_eq(driver.clock_timer, Some(fallback_timer))
  assert_true(driver.driver.operations().send_goaway(5000UL) is Ok(_))
  assert_true(driver.clock_timer != Some(fallback_timer))
  assert_true(driver.clock_scheduled_deadline is Some(_))
  driver.finish()
  assert_eq(driver.clock_timer, None)
  assert_eq(driver.clock_scheduled_deadline, None)
}

///|
test "web transport timer falls back after expired GOAWAY with only pending sends" {
  let connection = test_connection_with_send_budget()
  ignore(connection.stream_manager.send_budget.try_acquire(1024 * 1024))
  let session = test_ready_session_for_timer()
  let driver = WebTransportSessionDriver::with_config(
    connection,
    session,
    @driver.SessionDriverConfig::default(),
  )
  let now = Ref(100UL)
  driver.driver.set_clock(fn() { now.val })
  assert_true(driver.driver.operations().send_goaway(5UL) is Ok(_))
  assert_eq(driver.driver.next_deadline_ms(), Some(105UL))
  now.val = 110UL
  driver.driver.tick()
  assert_eq(driver.driver.next_deadline_ms(), None)
  assert_eq(driver.next_clock_delay_ms(), liveness_clock_poll_interval_ms)
  assert_eq(driver.driver.operations().state(), Draining)
}

///|
async test "web transport read gate waits for resume" {
  let connection = test_connection_with_send_budget()
  connection.pause_receiving()
  assert_true(connection.receiving_paused())
  let resumed = Ref(false)
  ignore(
    connection.stream_manager
    .wait_for_read_resume()
    .then(fn(_) {
      resumed.val = true
      @js.Promise::resolve(())
    }),
  )
  @js.sleep(1)
  assert_false(resumed.val)
  connection.resume_receiving()
  @js.sleep(1)
  assert_true(resumed.val)
  assert_false(connection.receiving_paused())
}

///|
test "web transport session facade exposes connection read accessors" {
  let connection = test_connection_with_send_budget()
  let session = @session.Session::new(Client, Draft22, { options: [], }).unwrap()
  let driver = WebTransportSessionDriver::new(connection, session)
  assert_eq(driver.negotiated_version(), Some(Draft22))
  assert_eq(driver.offered_version(), Draft22)
  assert_false(driver.was_closed_locally())
  assert_false(driver.receiving_paused())
}

///|
test "web transport stream event outcomes separate accept failure from connection close" {
  let failure = WebTransportFailure::{
    name: "Error",
    message: "accept failed",
    source: Some("stream"),
    stream_error_code: None,
  }
  assert_true(
    stream_event_outcome(StreamAcceptFailed(failure))
    is StopReadingAndFailUnavailable,
  )
  assert_true(
    stream_event_outcome(ConnectionClosed(LocalClose))
    is StopReadingForConnectionClose,
  )
  assert_true(stream_event_outcome(StreamFinished(1L)) is KeepReading)
}
