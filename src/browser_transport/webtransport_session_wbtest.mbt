///|
extern "js" fn test_fake_transport_raw() -> @js.Any =
  #| () => ({ lastClose: null, close(info) { this.lastClose = info; } })

///|
extern "js" fn test_fake_close_code(raw : @js.Any) -> Int64 =
  #| (raw) => BigInt(raw.lastClose.closeCode)

///|
extern "js" fn test_fake_close_reason(raw : @js.Any) -> String =
  #| (raw) => String(raw.lastClose.reason)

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
    config: WebTransportConfig::default(),
    ready,
    closed,
    locally_closed,
    negotiated_version: Ref(Some(Draft22)),
    stream_manager: {
      raw: @js.undefined(),
      config: WebTransportConfig::default(),
      locally_closed,
      streams: Map([]),
      active_incoming: 0,
      active_outgoing: 0,
      events: @deque.from_array([]),
      event_waiters: @deque.from_array([]),
      next_stream_ref: Ref(1L),
      pending_stream_opens: Ref(0),
      send_budget: SendQueueBudget::new(
        WebTransportConfig::default().max_pending_stream_sends,
        WebTransportConfig::default().max_pending_stream_send_bytes,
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
      config: WebTransportConfig::default(),
      reader: None,
      writer: None,
      datagrams: @js.undefined(),
      queue: @deque.from_array([]),
      waiters: @deque.from_array([]),
      send_budget: SendQueueBudget::new(
        WebTransportConfig::default().max_pending_datagram_sends,
        WebTransportConfig::default().max_pending_datagram_send_bytes,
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
fn test_connection_with_config(
  config : WebTransportConfig,
) -> WebTransportConnection {
  let base = test_connection_with_send_budget()
  {
    ..base,
    config,
    stream_manager: {
      ..base.stream_manager,
      config,
      send_budget: SendQueueBudget::new(
        config.max_pending_stream_sends,
        config.max_pending_stream_send_bytes,
      ),
    },
    datagram_manager: {
      ..base.datagram_manager,
      config,
      send_budget: SendQueueBudget::new(
        config.max_pending_datagram_sends,
        config.max_pending_datagram_send_bytes,
      ),
    },
  }
}

///|
fn test_connection_with_datagrams() -> WebTransportConnection {
  let closed : @js.Promise[WebTransportClose] = @js.Promise::resolve(LocalClose)
  let base = test_connection_with_closed(closed)
  {
    ..base,
    datagram_manager: WebTransportDatagramManager::new(
      test_datagram_stream_raw(),
      WebTransportConfig::default(),
    ),
  }
}

///|
async fn wait_until(condition : () -> Bool, message : String) -> Unit {
  let mut remaining = 1000
  while !condition() && remaining > 0 {
    @js.sleep(0)
    remaining -= 1
  }
  guard condition() else { fail(message) }
}

///|
async fn yield_js_event_loop() -> Unit {
  @js.sleep(0)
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
  wait_until(
    fn() { driver.receiving_stopped },
    "stream reader did not stop after the connection closed",
  )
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
  let manager = WebTransportDatagramManager::new(
    raw,
    WebTransportConfig::default(),
  )
  manager.pause_reading()
  manager.start_reading()
  test_push_datagrams(raw, 300, 1)
  yield_js_event_loop()
  assert_eq(manager.queue.length(), 0)
  assert_true(manager.read_paused.val)
  manager.resume_reading()
  wait_until(
    fn() { manager.receive_queue_full.val },
    "paused datagram reader did not fill its bounded queue after resume",
  )
  assert_eq(
    manager.queue.length(),
    WebTransportConfig::default().max_pending_datagram_receives,
  )
  assert_true(manager.receive_queue_full.val)
  for _ in 0..<WebTransportConfig::default().max_pending_datagram_receives {
    assert_true(manager.next_datagram().wait() is DatagramReceived(_))
  }
  assert_true(manager.next_datagram().wait() is DatagramReceiveQueueFull)
}

///|
async test "web transport zero datagram receive limits stop on the first datagram" {
  let raw = test_datagram_stream_raw()
  let zero = {
    ..WebTransportConfig::default(),
    max_pending_datagram_receives: 0,
    max_pending_datagram_receive_bytes: 0,
  }
  let manager = WebTransportDatagramManager::new(raw, zero)
  manager.start_reading()
  test_push_datagrams(raw, 1, 1)
  wait_until(
    fn() { manager.receive_queue_full.val },
    "zero datagram receive limit did not stop the reader",
  )
  assert_eq(manager.queue.length(), 0)
  assert_true(manager.receive_queue_full.val)
  match manager.next_datagram().wait() {
    DatagramReceiveQueueFull => ()
    _ => fail("zero datagram receive limit did not report a full queue")
  }
}

///|
async test "web transport datagram receive queue enforces its byte bound" {
  let raw = test_datagram_stream_raw()
  let manager = WebTransportDatagramManager::new(
    raw,
    WebTransportConfig::default(),
  )
  manager.start_reading()
  test_push_datagrams(raw, 2, 600 * 1024)
  wait_until(
    fn() { manager.receive_queue_full.val },
    "datagram reader did not enforce the receive byte bound",
  )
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
  wait_until(
    fn() { outcomes.length() == 1 },
    "send completion was not delivered after the send budget freed",
  )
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
  assert_eq(
    driver.dispatch({ actions: [SendChunk(StreamId(4L), b"x")], notices: [], }),
    Accepted,
  )
  assert_eq(driver.pending_action_count(), 1)
  assert_false(driver.failed())
  reservation.release()
  driver.pump()
  wait_until(
    fn() {
      driver.pending_action_count() == 0 &&
      !driver.has_pending_sends(StreamId(4L))
    },
    "driver did not retry the pending send after the budget freed",
  )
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
  assert_eq(
    driver.dispatch({ actions: [SendChunk(StreamId(4L), b"x")], notices: [], }),
    Accepted,
  )
  wait_until(
    fn() {
      driver.pending_action_count() == 0 &&
      !driver.has_pending_sends(StreamId(4L))
    },
    "stream-local send error did not settle the pending action",
  )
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
  assert_eq(
    driver.driver.dispatch({
      actions: [SendChunk(StreamId(4L), b"x")],
      notices: [],
    }),
    Accepted,
  )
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
  driver.active = true
  ignore(
    driver.receive_event(DatagramSendFailed(DatagramToken(1UL), Unavailable)),
  )
  ignore(
    driver.receive_event(DatagramSendFailed(DatagramToken(2UL), Unavailable)),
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
  driver.finish()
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
  driver.active = true
  ignore(
    driver.receive_event(DatagramSendFailed(DatagramToken(1UL), Unavailable)),
  )
  ignore(
    driver.receive_event(DatagramSendFailed(DatagramToken(2UL), Unavailable)),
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
  connection.stream_manager.pending_stream_opens.val = WebTransportConfig::default().max_pending_stream_opens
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
    session.receive_effects(
      DatagramSendCapabilityChanged(enabled=true, max_length=65535),
    ),
  )
  ignore(session.start_effects())
  ignore(session.receive_effects(StreamOpened(Control, StreamId(10))))
  ignore(
    session.receive_effects(InboundStreamStarted(StreamId(11), Unidirectional)),
  )
  ignore(session.receive_effects(StreamData(StreamId(11), b"\xaf\x00\x00\x00")))
  ignore(session.receive_effects(SendCompleted(StreamId(10), Sent)))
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
  assert_eq(driver.clock_timer, None)
  assert_eq(driver.clock_scheduled_deadline, None)
  driver.schedule_clock()
  assert_eq(driver.clock_timer, None)
  assert_true(
    driver.driver.operations().send_goaway({ uri: b"", timeout_ms: 5000UL, })
    is Ok(_),
  )
  let timer = driver.clock_timer.unwrap()
  driver.schedule_clock()
  assert_eq(driver.clock_timer, Some(timer))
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
  assert_true(
    driver.driver.operations().send_goaway({ uri: b"", timeout_ms: 5UL, })
    is Ok(_),
  )
  assert_eq(driver.driver.next_deadline_ms(), Some(105UL))
  now.val = 110UL
  driver.driver.tick()
  assert_eq(driver.driver.next_deadline_ms(), None)
  assert_eq(driver.next_clock_delay_ms(), None)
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
  yield_js_event_loop()
  assert_false(resumed.val)
  connection.resume_receiving()
  wait_until(
    fn() { resumed.val },
    "read resume waiter did not resolve after resuming",
  )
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

///|
test "web transport close arguments preserve the code and truncate only the reason" {
  let (code, reason) = webtransport_close_code_and_truncated_reason(
    7UL, b"done",
  )
  assert_eq(code, 7L)
  assert_eq(reason, "done")
  let long = Bytes::make(2000, b'a')
  let (truncated_code, truncated_reason) = webtransport_close_code_and_truncated_reason(
    0x1_0000_0000UL, long,
  )
  assert_eq(truncated_code, 1L)
  let encoded = @utf8.encode(truncated_reason)
  assert_eq(encoded.length(), 1024)
  assert_true(encoded.length() <= @http3.max_close_reason_bytes)
  let mut multibyte = b""
  for _ in 0..<500 {
    multibyte = multibyte + @utf8.encode("あ")
  }
  let (multibyte_code, multibyte_reason) = webtransport_close_code_and_truncated_reason(
    3UL, multibyte,
  )
  assert_eq(multibyte_code, 3L)
  assert_eq(@utf8.encode(multibyte_reason).length(), 1023)
}

///|
test "web transport datagram write failures map to explicit transport outcomes" {
  assert_eq(
    datagram_write_failure_outcome(DatagramUnavailable),
    WriteFailed(Unavailable),
  )
  assert_eq(
    datagram_write_failure_outcome(DatagramTooLarge(9, 7)),
    WriteFailed(Internal),
  )
  assert_eq(
    datagram_write_failure_outcome(DatagramQueueFull),
    WriteFailed(Unavailable),
  )
  assert_eq(
    datagram_write_failure_outcome(DatagramConnectionClosed),
    WriteFailed(Closed),
  )
  let session_failure = WebTransportFailure::{
    name: "InvalidStateError",
    message: "connection is closed",
    source: Some("session"),
    stream_error_code: None,
  }
  assert_eq(
    datagram_write_failure_outcome(DatagramWriteFailed(session_failure)),
    WriteFailed(Closed),
  )
  let local_failure = WebTransportFailure::{
    name: "NetworkError",
    message: "write failed",
    source: None,
    stream_error_code: None,
  }
  assert_eq(
    datagram_write_failure_outcome(DatagramWriteFailed(local_failure)),
    WriteFailed(Unavailable),
  )
}

///|
test "web transport datagram send preflight reports capacity and failure classes" {
  let config = WebTransportConfig::default()
  let manager = WebTransportDatagramManager::new(
    test_datagram_stream_raw(),
    config,
  )
  assert_true(manager.has_send_capacity(1))
  match manager.preflight_send(1025) {
    Some(DatagramTooLarge(actual, maximum)) => {
      assert_eq(actual, 1025)
      assert_eq(maximum, 1024)
    }
    _ => fail("an oversized datagram was not reported as too large")
  }
  let reservation = manager.send_budget
    .try_acquire(config.max_pending_datagram_send_bytes)
    .unwrap()
  match manager.preflight_send(1) {
    Some(DatagramQueueFull) => ()
    _ => fail("a full datagram send budget was not reported as queue full")
  }
  reservation.release()
  assert_true(manager.has_send_capacity(1))
  manager.ended.val = true
  match manager.preflight_send(1) {
    Some(DatagramConnectionClosed) => ()
    _ => fail("a closed datagram connection was not reported")
  }
  manager.ended.val = false
  manager.writer = None
  match manager.preflight_send(1) {
    Some(DatagramUnavailable) => ()
    _ => fail("an unavailable datagram writer was not reported")
  }
}

///|
async test "web transport datagram transport maps budget to retry and other failures to fatal" {
  let connection = test_connection_with_datagrams()
  let transport = WebTransportTransport::{ connection, }
  let outcomes : Array[@driver.TransportWriteOutcome] = []
  let reservation = connection.datagram_manager.send_budget
    .try_acquire(connection.config.max_pending_datagram_send_bytes)
    .unwrap()
  assert_eq(
    @driver.SessionTransport::send_datagram(transport, b"x", fn(outcome) {
      outcomes.push(outcome)
    }),
    Retry,
  )
  assert_true(outcomes.is_empty())
  reservation.release()
  assert_eq(
    @driver.SessionTransport::send_datagram(transport, b"x", fn(outcome) {
      outcomes.push(outcome)
    }),
    Accepted,
  )
  wait_until(
    fn() { outcomes.length() == 1 },
    "datagram send completion was not delivered",
  )
  assert_eq(outcomes, [Written])
  assert_eq(
    @driver.SessionTransport::send_datagram(
      transport,
      Bytes::make(1025, b'a'),
      fn(outcome) { outcomes.push(outcome) },
    ),
    Accepted,
  )
  assert_eq(outcomes, [Written, WriteFailed(Internal)])
  let unavailable = test_connection_with_send_budget()
  let unavailable_transport = WebTransportTransport::{
    connection: unavailable,
  }
  assert_eq(
    @driver.SessionTransport::send_datagram(unavailable_transport, b"x", fn(
      outcome,
    ) {
      outcomes.push(outcome)
    }),
    Fatal(Unavailable),
  )
}

///|
test "web transport config defaults match the documented limits" {
  let config = WebTransportConfig::default()
  assert_eq(config.max_stream_events, 256)
  assert_eq(config.max_stream_event_bytes, 1024 * 1024)
  assert_eq(config.max_pending_stream_opens, 64)
  assert_eq(config.max_active_incoming_streams, 64)
  assert_eq(config.max_active_outgoing_streams, 64)
  assert_eq(config.max_pending_stream_sends, 256)
  assert_eq(config.max_pending_stream_send_bytes, 1024 * 1024)
  assert_eq(config.max_pending_datagram_sends, 64)
  assert_eq(config.max_pending_datagram_send_bytes, 1024 * 1024)
  assert_eq(config.max_pending_datagram_receives, 256)
  assert_eq(config.max_pending_datagram_receive_bytes, 1024 * 1024)
  assert_eq(config.handshake_timeout_ms, 10000)
}

///|
test "web transport config sanitized normalizes negative limits to zero" {
  let defaults = WebTransportConfig::default()
  assert_eq(defaults.sanitized(), defaults)
  let zero = WebTransportConfig::{
    max_stream_events: 0,
    max_stream_event_bytes: 0,
    max_pending_stream_opens: 0,
    max_active_incoming_streams: 0,
    max_active_outgoing_streams: 0,
    max_pending_stream_sends: 0,
    max_pending_stream_send_bytes: 0,
    max_pending_datagram_sends: 0,
    max_pending_datagram_send_bytes: 0,
    max_pending_datagram_receives: 0,
    max_pending_datagram_receive_bytes: 0,
    handshake_timeout_ms: 0,
  }
  assert_eq(zero.sanitized(), zero)
  let negative = WebTransportConfig::{
    max_stream_events: -1,
    max_stream_event_bytes: -2,
    max_pending_stream_opens: -3,
    max_active_incoming_streams: -4,
    max_active_outgoing_streams: -5,
    max_pending_stream_sends: -6,
    max_pending_stream_send_bytes: -7,
    max_pending_datagram_sends: -8,
    max_pending_datagram_send_bytes: -9,
    max_pending_datagram_receives: -10,
    max_pending_datagram_receive_bytes: -11,
    handshake_timeout_ms: -12,
  }
  assert_eq(negative.sanitized(), zero)
  let mixed = { ..defaults, max_stream_events: -5, handshake_timeout_ms: -1, }
  let sanitized = mixed.sanitized()
  assert_eq(sanitized.max_stream_events, 0)
  assert_eq(sanitized.handshake_timeout_ms, 0)
  assert_eq(sanitized.max_stream_event_bytes, defaults.max_stream_event_bytes)
  assert_eq(
    sanitized.max_pending_datagram_sends,
    defaults.max_pending_datagram_sends,
  )
}

///|
test "web transport zero limits reject events, opens, and sends" {
  let zero = WebTransportConfig::{
    max_stream_events: 0,
    max_stream_event_bytes: 0,
    max_pending_stream_opens: 0,
    max_active_incoming_streams: 0,
    max_active_outgoing_streams: 0,
    max_pending_stream_sends: 0,
    max_pending_stream_send_bytes: 0,
    max_pending_datagram_sends: 0,
    max_pending_datagram_send_bytes: 0,
    max_pending_datagram_receives: 0,
    max_pending_datagram_receive_bytes: 0,
    handshake_timeout_ms: 0,
  }
  let connection = test_connection_with_config(zero)
  let datagram_connection = {
    ..connection,
    datagram_manager: WebTransportDatagramManager::new(
      test_datagram_stream_raw(),
      zero,
    ),
  }
  assert_false(connection.has_outgoing_stream_capacity())
  assert_false(connection.has_stream_send_capacity(0))
  assert_false(datagram_connection.has_datagram_send_capacity(0))
  connection.stream_manager.enqueue_stream_event(StreamData(1L, b"x"))
  assert_eq(connection.stream_statistics().event_queue_byte_overflows, 1)
  assert_true(
    connection.stream_statistics().last_overflow
    is Some({ reason: EventQueueBytes, .. }),
  )
  connection.stream_manager.enqueue_stream_event(StreamFinished(2L))
  assert_eq(connection.stream_statistics().event_queue_count_overflows, 1)
  assert_true(
    connection.stream_statistics().last_overflow
    is Some({ reason: EventQueueCount, .. }),
  )
  // A zero byte limit still allows an empty send when the count limit is not
  // zero; zeroing only the count rejects every send.
  let byte_zero = {
    ..WebTransportConfig::default(),
    max_pending_stream_send_bytes: 0,
    max_pending_datagram_send_bytes: 0,
  }
  let byte_zero_connection = test_connection_with_config(byte_zero)
  let byte_zero_datagram_connection = {
    ..byte_zero_connection,
    datagram_manager: WebTransportDatagramManager::new(
      test_datagram_stream_raw(),
      byte_zero,
    ),
  }
  assert_true(byte_zero_connection.has_stream_send_capacity(0))
  assert_false(byte_zero_connection.has_stream_send_capacity(1))
  assert_true(byte_zero_datagram_connection.has_datagram_send_capacity(0))
  assert_false(byte_zero_datagram_connection.has_datagram_send_capacity(1))
}

///|
test "web transport transport close preserves the code and truncates the reason" {
  let connection = test_connection_with_send_budget()
  let transport = WebTransportTransport::{ connection, }
  @driver.SessionTransport::close_connection(
    transport,
    0x1_0000_0000UL,
    Bytes::make(2000, b'a'),
  )
  assert_eq(test_fake_close_code(connection.raw), 1L)
  assert_eq(test_fake_close_reason(connection.raw).length(), 1024)
  let second = test_connection_with_send_budget()
  let second_transport = WebTransportTransport::{ connection: second, }
  @driver.SessionTransport::close_connection(second_transport, 42UL, b"bye")
  assert_eq(test_fake_close_code(second.raw), 42L)
  assert_eq(test_fake_close_reason(second.raw), "bye")
}

///|
test "web transport local open limits are retryable and connection errors are fatal" {
  let quota = WebTransportFailure::{
    name: "QuotaExceededError",
    message: "active stream limit reached",
    source: Some("stream"),
    stream_error_code: None,
  }
  assert_eq(open_outcome_from_failure(quota), OpenRetry)
  let queue_full = WebTransportFailure::{
    name: "QuotaExceededError",
    message: "stream open queue is full",
    source: Some("stream"),
    stream_error_code: None,
  }
  assert_eq(open_outcome_from_failure(queue_full), OpenRetry)
  let closed = WebTransportFailure::{
    name: "InvalidStateError",
    message: "connection is closed",
    source: Some("session"),
    stream_error_code: None,
  }
  assert_eq(open_outcome_from_failure(closed), OpenFailed(Closed))
  let network = WebTransportFailure::{
    name: "NetworkError",
    message: "connection failed",
    source: Some("session"),
    stream_error_code: None,
  }
  assert_eq(open_outcome_from_failure(network), OpenFailed(Closed))
}

///|
async test "web transport oversized datagram is a datagram-local failure" {
  let connection = test_connection_with_datagrams()
  let transport = WebTransportTransport::{ connection, }
  let outcomes : Array[@driver.TransportWriteOutcome] = []
  assert_eq(
    @driver.SessionTransport::send_datagram(
      transport,
      Bytes::make(2000, b'a'),
      fn(outcome) { outcomes.push(outcome) },
    ),
    Accepted,
  )
  assert_eq(outcomes, [WriteFailed(Internal)])
}
