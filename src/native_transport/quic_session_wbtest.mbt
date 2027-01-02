///|
priv struct FakeConnection {
  mut capacity : Bool
  mut open_error : TransportError?
  mut send_error : TransportError?
  mut datagram_error : TransportError?
  mut next_open : Int64
  mut next_datagram : Int64
  mut closed_code : Int64?
  mut close_clock_calls : Int32
  mut close_clock_value : UInt64?
  mut close_polls : Int32
  mut close_polls_until_done : Int32
  mut close_done : Bool
  poll_timeouts : Array[UInt64]
  aborts : Array[(Int64, Int64)]
  stops : Array[(Int64, Int64)]
  sends : Array[(Int64, Bytes, Bool)]
  datagrams : Array[Bytes]
  events : Array[Event]
  mut negotiated_alpn : Bytes?
  mut negotiated_version : @protocol.Version?
  offered_version : @protocol.Version
  datagram_capability : DatagramSendCapability
  mut close_observers : Array[() -> Unit]
}

///|
fn FakeConnection::new() -> FakeConnection {
  {
    capacity: true,
    open_error: None,
    send_error: None,
    datagram_error: None,
    next_open: 1L,
    next_datagram: 1L,
    closed_code: None,
    close_clock_calls: 0,
    close_clock_value: None,
    close_polls: 0,
    close_polls_until_done: 1,
    close_done: false,
    poll_timeouts: [],
    aborts: [],
    stops: [],
    sends: [],
    datagrams: [],
    events: [],
    negotiated_alpn: Some(b"moqt-22"),
    negotiated_version: None,
    offered_version: Draft22,
    datagram_capability: { enabled: true, max_length: 1200, },
    close_observers: [],
  }
}

///|
impl ConnectionOps for FakeConnection with fn stream_capacity(self) {
  self.capacity
}

///|
impl ConnectionOps for FakeConnection with fn open_uni_stream(self) {
  match self.open_error {
    Some(error) => raise error
    None => {
      let id = self.next_open
      self.next_open += 4L
      id
    }
  }
}

///|
impl ConnectionOps for FakeConnection with fn open_bidi_stream(self) {
  match self.open_error {
    Some(error) => raise error
    None => {
      let id = self.next_open
      self.next_open += 4L
      id
    }
  }
}

///|
impl ConnectionOps for FakeConnection with fn send_bytes(
  self,
  stream,
  bytes,
  fin,
) {
  match self.send_error {
    Some(error) => raise error
    None => self.sends.push((stream, bytes, fin))
  }
}

///|
impl ConnectionOps for FakeConnection with fn send_datagram_bytes(self, bytes) {
  match self.datagram_error {
    Some(error) => raise error
    None => {
      let id = self.next_datagram
      self.next_datagram += 1L
      self.datagrams.push(bytes)
      DatagramSendId(id)
    }
  }
}

///|
impl ConnectionOps for FakeConnection with fn abort_send_stream(
  self,
  stream,
  code,
) {
  self.aborts.push((stream, code))
}

///|
impl ConnectionOps for FakeConnection with fn stop_receiving_stream(
  self,
  stream,
  code,
) {
  self.stops.push((stream, code))
}

///|
impl ConnectionOps for FakeConnection with fn close_connection(self, code) {
  if self.closed_code is None {
    self.closed_code = Some(code)
    let observers = self.close_observers
    self.close_observers = []
    for observer in observers {
      observer()
    }
  }
}

///|
impl ConnectionOps for FakeConnection with fn poll_close_connection(
  self,
  _now_ms,
  timeout_ms,
) {
  self.close_polls += 1
  self.poll_timeouts.push(timeout_ms)
  if self.close_polls >= self.close_polls_until_done {
    self.close_done = true
  }
  self.close_done
}

///|
impl ConnectionOps for FakeConnection with fn on_close(self, observer) {
  self.close_observers.push(observer)
}

///|
fn transport_ready_session() -> @session.Session {
  let session = @session.Session::new(Client, Draft22, { options: [], }).unwrap()
  session.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  ignore(
    session.receive_effects(
      DatagramSendCapabilityChanged(enabled=true, max_length=65535),
    ),
  )
  ignore(session.start_effects().unwrap())
  ignore(session.receive_effects(StreamOpened(Control, StreamId(10))))
  ignore(
    session.receive_effects(InboundStreamStarted(StreamId(11), Unidirectional)),
  )
  ignore(session.receive_effects(StreamData(StreamId(11), b"\xaf\x00\x00\x00")))
  ignore(session.receive_effects(SendCompleted(StreamId(10), Sent)))
  session
}

///|
test "transport errors map to typed session failures" {
  assert_eq(transport_failure_from_error(DatagramSendFailed(-7)), Backend(-7L))
  assert_eq(transport_failure_from_error(ConnectionClosed), Closed)
  assert_eq(transport_failure_from_error(ServerClosed), Closed)
  assert_eq(transport_failure_from_error(SendQueueFull), Unavailable)
  assert_eq(transport_failure_from_error(StreamLimitReached), Unavailable)
  assert_eq(transport_failure_from_error(DatagramSendUnavailable), Unavailable)
  assert_eq(
    transport_failure_from_error(DatagramSendAllocationFailed),
    Unavailable,
  )
  assert_eq(transport_failure_from_error(TransportError("failed")), Unavailable)
  assert_eq(transport_failure_from_error(SendTooLarge(4, 2)), Internal)
  assert_eq(transport_failure_from_error(DatagramTooLarge(4, 2)), Internal)
}

///|
test "transport events translate to session events" {
  assert_eq(
    session_event_from_transport_event(
      StreamStarted(StreamId(4L), Unidirectional),
    ),
    Some(InboundStreamStarted(StreamId(4L), Unidirectional)),
  )
  assert_eq(
    session_event_from_transport_event(
      StreamStarted(StreamId(6L), Bidirectional),
    ),
    Some(InboundStreamStarted(StreamId(6L), Bidirectional)),
  )
  assert_eq(
    session_event_from_transport_event(StreamData(StreamId(4L), b"bytes")),
    Some(StreamData(StreamId(4L), b"bytes")),
  )
  assert_eq(
    session_event_from_transport_event(Datagram(b"datagram")),
    Some(DatagramReceived(b"datagram")),
  )
  assert_eq(
    session_event_from_transport_event(
      DatagramSendCapabilityChanged({ enabled: true, max_length: 1200, }),
    ),
    Some(DatagramSendCapabilityChanged(enabled=true, max_length=1200)),
  )
  assert_eq(
    session_event_from_transport_event(StreamFinished(StreamId(4L))),
    Some(InboundStreamFinished(StreamId(4L))),
  )
  assert_eq(
    session_event_from_transport_event(
      StreamDropped(StreamId(4L), ActiveStreamLimit),
    ),
    Some(StreamDropped(StreamId(4L), ActiveStreamLimit)),
  )
  assert_eq(
    session_event_from_transport_event(
      StreamDropped(StreamId(5L), EventQueueCount),
    ),
    Some(StreamDropped(StreamId(5L), EventQueueCount)),
  )
  assert_eq(
    session_event_from_transport_event(StreamReset(StreamId(4L), 7L)),
    Some(StreamReset(StreamId(4L), 7UL)),
  )
  assert_eq(
    session_event_from_transport_event(SendStopped(StreamId(4L), 8L)),
    Some(SendStopped(StreamId(4L), 8UL)),
  )
  assert_eq(
    session_event_from_transport_event(PeerClosed(9L)),
    Some(PeerClosed(9UL)),
  )
  assert_eq(
    session_event_from_transport_event(TransportClosed(-10)),
    Some(TransportFailed(Backend(-10L))),
  )
  assert_eq(
    session_event_from_transport_event(AllocationFailed),
    Some(TransportFailed(Internal)),
  )
  assert_eq(
    session_event_from_transport_event(TransportFailed(TransportError("boom"))),
    Some(TransportFailed(Unavailable)),
  )
}

///|
test "completion and timeout events are handled by the driver facade" {
  assert_eq(session_event_from_transport_event(Connected), None)
  assert_eq(
    session_event_from_transport_event(StreamClosed(StreamId(4L))),
    None,
  )
  assert_eq(
    session_event_from_transport_event(SendCompleted(StreamId(4L), true)),
    None,
  )
  assert_eq(
    session_event_from_transport_event(
      DatagramSendStateChanged(DatagramSendId(1L), Acknowledged),
    ),
    None,
  )
  assert_eq(
    session_event_from_transport_event(StreamDataCommitted(StreamId(4L))),
    None,
  )
  assert_eq(session_event_from_transport_event(ShutdownComplete), None)
  assert_eq(session_event_from_transport_event(Timeout), None)
}

///|
test "closing the wrapped connection directly abandons transport waiters" {
  let fake = FakeConnection::new()
  let transport = QuicSessionTransport::new(fake)
  let outcomes : Array[@driver.TransportWriteOutcome] = []
  transport.waiters.send_waiters[StreamId(4L)] = [
    fn(outcome) { outcomes.push(outcome) },
  ]
  transport.waiters.datagram_waiters[DatagramSendId(9L)] = fn(outcome) {
    outcomes.push(outcome)
  }
  ConnectionOps::close_connection(fake, 5)
  assert_eq(fake.closed_code, Some(5L))
  assert_eq(outcomes, [Abandoned, Abandoned])
  assert_true(transport.waiters.send_waiters.is_empty())
  assert_true(transport.waiters.datagram_waiters.is_empty())
}

///|
test "pump begin_close abandons pending send and datagram waiters" {
  let fake = FakeConnection::new()
  let session = @session.Session::new(Client, Draft22, { options: [], }).unwrap()
  let pump = QuicSessionPump::new(fake, session)
  let outcomes : Array[@driver.TransportWriteOutcome] = []
  pump.transport.waiters.send_waiters[StreamId(4L)] = [
    fn(outcome) { outcomes.push(outcome) },
  ]
  pump.transport.waiters.datagram_waiters[DatagramSendId(3L)] = fn(outcome) {
    outcomes.push(outcome)
  }
  pump.begin_close(error_code=7L)
  assert_eq(fake.closed_code, Some(7L))
  assert_eq(outcomes, [Abandoned, Abandoned])
  assert_true(pump.transport.waiters.send_waiters.is_empty())
  assert_true(pump.transport.waiters.datagram_waiters.is_empty())
}

///|
test "shutdown complete abandons waiters without a peer close event" {
  let session = @session.Session::new(Client, Draft22, { options: [], }).unwrap()
  let pump = QuicSessionPump::new(FakeConnection::new(), session)
  let outcomes : Array[@driver.TransportWriteOutcome] = []
  pump.transport.waiters.send_waiters[StreamId(4L)] = [
    fn(outcome) { outcomes.push(outcome) },
  ]
  let result = pump.handle_transport_event(ShutdownComplete)
  assert_eq(result, Accepted)
  assert_eq(outcomes, [Abandoned])
  assert_true(!pump.is_closed())
  assert_true(!pump.failed())
}

///|
test "stream opens report retry on capacity exhaustion" {
  let fake = FakeConnection::new()
  let transport = QuicSessionTransport::new(fake)
  let outcomes : Array[@driver.TransportOpenOutcome] = []
  let on_done = fn(outcome) { outcomes.push(outcome) }
  fake.capacity = false
  assert_eq(
    @driver.SessionTransport::open_stream(
      transport,
      Unidirectional,
      Control,
      on_done,
    ),
    Retry,
  )
  assert_eq(outcomes, [])
  fake.capacity = true
  fake.open_error = Some(StreamLimitReached)
  assert_eq(
    @driver.SessionTransport::open_stream(
      transport,
      Unidirectional,
      Control,
      on_done,
    ),
    Retry,
  )
  assert_eq(outcomes, [])
  fake.open_error = None
  assert_eq(
    @driver.SessionTransport::open_stream(
      transport,
      Bidirectional,
      Control,
      on_done,
    ),
    Accepted,
  )
  assert_eq(outcomes, [Opened(StreamId(1L))])
}

///|
test "synchronous stream open releases the driver open slot" {
  let session = transport_ready_session()
  let (_, first) = session
    .subscribe_track_effects({ namespace_fields: [b"demo"], name: b"first", })
    .unwrap()
  let first = first.actions()
  let (_, second) = session
    .subscribe_track_effects({ namespace_fields: [b"demo"], name: b"second", })
    .unwrap()
  let second = second.actions()
  let fake = FakeConnection::new()
  let transport = QuicSessionTransport::new(fake)
  let driver = @driver.SessionDriver::new(transport, session, {
    ..@driver.SessionDriverConfig::default(),
    max_in_flight_opens: 1,
  })
  assert_eq(
    driver.dispatch({ actions: first + second, notices: [], }),
    Accepted,
  )
  assert_eq(fake.next_open, 9L)
  let opened = driver.take_opened_streams()
  assert_eq(opened.length(), 2)
  assert_eq(opened[0].1, StreamId(1L))
  assert_eq(opened[1].1, StreamId(5L))
}

///|
test "stream sends return retry when the local queue is full" {
  let fake = FakeConnection::new()
  let transport = QuicSessionTransport::new(fake)
  let outcomes : Array[@driver.TransportWriteOutcome] = []
  let on_done = fn(outcome) { outcomes.push(outcome) }
  fake.send_error = Some(SendQueueFull)
  assert_eq(
    @driver.SessionTransport::send(
      transport,
      StreamId(4L),
      b"abc",
      false,
      on_done,
    ),
    Retry,
  )
  assert_eq(outcomes, [])
  fake.send_error = None
  assert_eq(
    @driver.SessionTransport::send(
      transport,
      StreamId(4L),
      b"abc",
      true,
      on_done,
    ),
    Accepted,
  )
  assert_eq(fake.sends.length(), 1)
  transport.complete_send(StreamId(4L), false)
  assert_eq(outcomes, [Written])
}

///|
test "stream send on a closed send side is abandoned without failing" {
  let fake = FakeConnection::new()
  let transport = QuicSessionTransport::new(fake)
  let outcomes : Array[@driver.TransportWriteOutcome] = []
  let on_done = fn(outcome) { outcomes.push(outcome) }
  fake.send_error = Some(TransportError(stream_send_side_closed_message))
  assert_eq(
    @driver.SessionTransport::send(transport, StreamId(4L), b"", true, on_done),
    Accepted,
  )
  assert_eq(outcomes, [Abandoned])
  assert_true(transport.waiters.send_waiters.is_empty())
}

///|
test "datagram sends return retry when the local queue is full" {
  let fake = FakeConnection::new()
  let transport = QuicSessionTransport::new(fake)
  let outcomes : Array[@driver.TransportWriteOutcome] = []
  let on_done = fn(outcome) { outcomes.push(outcome) }
  fake.datagram_error = Some(DatagramSendQueueFull)
  assert_eq(
    @driver.SessionTransport::send_datagram(transport, b"d", on_done),
    Retry,
  )
  assert_eq(outcomes, [])
  fake.datagram_error = None
  assert_eq(
    @driver.SessionTransport::send_datagram(transport, b"d", on_done),
    Accepted,
  )
  assert_eq(transport.waiters.datagram_waiters.length(), 1)
}

///|
test "session transport pairs stream completions in order" {
  let transport = QuicSessionTransport::new(FakeConnection::new())
  let outcomes : Array[@driver.TransportWriteOutcome] = []
  transport.waiters.send_waiters[StreamId(4L)] = [
    fn(outcome) { outcomes.push(outcome) },
    fn(outcome) { outcomes.push(outcome) },
  ]
  transport.complete_send(StreamId(4L), false)
  transport.complete_send(StreamId(4L), true)
  transport.complete_send(StreamId(4L), false)
  assert_eq(outcomes, [Written, WriteCanceled])
  assert_true(transport.waiters.send_waiters.get(StreamId(4L)) is None)

  transport.waiters.send_waiters[StreamId(5L)] = [
    fn(outcome) { outcomes.push(outcome) },
  ]
  abandon_send(transport.waiters, StreamId(5L))
  assert_eq(outcomes[2], Abandoned)
  assert_true(transport.waiters.send_waiters.get(StreamId(5L)) is None)
}

///|
test "datagram send states map to transport write outcomes" {
  let non_final : @driver.TransportWriteOutcome? = None
  assert_eq(datagram_send_outcome(Unknown(0)), non_final)
  assert_eq(datagram_send_outcome(Sent), non_final)
  assert_eq(datagram_send_outcome(LostSuspect), non_final)
  assert_eq(datagram_send_outcome(Acknowledged), Some(Written))
  assert_eq(datagram_send_outcome(AcknowledgedSpurious), Some(Written))
  assert_eq(datagram_send_outcome(Canceled), Some(WriteCanceled))
  assert_eq(
    datagram_send_outcome(LostDiscarded),
    Some(WriteFailed(Unavailable)),
  )
}

///|
test "datagram completions are keyed by send ID and released once" {
  let transport = QuicSessionTransport::new(FakeConnection::new())
  let outcomes : Array[(Int64, @driver.TransportWriteOutcome)] = []
  transport.waiters.datagram_waiters[DatagramSendId(10L)] = fn(outcome) {
    outcomes.push((10L, outcome))
  }
  transport.waiters.datagram_waiters[DatagramSendId(20L)] = fn(outcome) {
    outcomes.push((20L, outcome))
  }
  transport.complete_datagram(DatagramSendId(20L), Sent)
  transport.complete_datagram(DatagramSendId(20L), LostSuspect)
  transport.complete_datagram(DatagramSendId(20L), Unknown(7))
  assert_true(outcomes.is_empty())
  assert_eq(transport.waiters.datagram_waiters.length(), 2)

  transport.complete_datagram(DatagramSendId(20L), LostDiscarded)
  transport.complete_datagram(DatagramSendId(20L), Acknowledged)
  transport.complete_datagram(DatagramSendId(99L), Canceled)
  assert_eq(outcomes, [(20L, WriteFailed(Unavailable))])
  assert_true(
    transport.waiters.datagram_waiters.get(DatagramSendId(20L)) is None,
  )

  transport.complete_datagram(DatagramSendId(10L), AcknowledgedSpurious)
  assert_eq(outcomes, [(20L, WriteFailed(Unavailable)), (10L, Written)])
  assert_true(transport.waiters.datagram_waiters.is_empty())

  transport.waiters.datagram_waiters[DatagramSendId(30L)] = fn(outcome) {
    outcomes.push((30L, outcome))
  }
  transport.complete_datagram(DatagramSendId(30L), Canceled)
  assert_eq(outcomes[2], (30L, WriteCanceled))
}

///|
test "abandoning datagrams releases every pending waiter once" {
  let transport = QuicSessionTransport::new(FakeConnection::new())
  let first : Array[@driver.TransportWriteOutcome] = []
  let second : Array[@driver.TransportWriteOutcome] = []
  transport.waiters.datagram_waiters[DatagramSendId(1L)] = fn(outcome) {
    first.push(outcome)
  }
  transport.waiters.datagram_waiters[DatagramSendId(2L)] = fn(outcome) {
    second.push(outcome)
  }
  abandon_datagrams(transport.waiters)
  abandon_datagrams(transport.waiters)
  assert_eq(first, [Abandoned])
  assert_eq(second, [Abandoned])
  assert_true(transport.waiters.datagram_waiters.is_empty())
  transport.complete_datagram(DatagramSendId(1L), Acknowledged)
  assert_eq(first, [Abandoned])
}

///|
test "closing the transport abandons stream and datagram waiters" {
  let fake = FakeConnection::new()
  let transport = QuicSessionTransport::new(fake)
  let stream_outcomes : Array[@driver.TransportWriteOutcome] = []
  let datagram_outcomes : Array[@driver.TransportWriteOutcome] = []
  transport.waiters.send_waiters[StreamId(4L)] = [
    fn(outcome) { stream_outcomes.push(outcome) },
  ]
  transport.waiters.send_waiters[StreamId(8L)] = [
    fn(outcome) { stream_outcomes.push(outcome) },
  ]
  transport.waiters.datagram_waiters[DatagramSendId(3L)] = fn(outcome) {
    datagram_outcomes.push(outcome)
  }
  @driver.SessionTransport::close_connection(transport, 7UL, b"done")
  assert_eq(fake.closed_code, Some(7L))
  assert_false(fake.close_done)
  assert_eq(stream_outcomes, [Abandoned, Abandoned])
  assert_eq(datagram_outcomes, [Abandoned])
  assert_true(transport.waiters.send_waiters.is_empty())
  assert_true(transport.waiters.datagram_waiters.is_empty())
  @driver.SessionTransport::close_connection(transport, 7UL, b"done")
  assert_eq(stream_outcomes.length(), 2)
  assert_eq(datagram_outcomes.length(), 1)
}

///|
test "abort and stop operations forward raw stream IDs and codes" {
  let fake = FakeConnection::new()
  let transport = QuicSessionTransport::new(fake)
  transport.waiters.send_waiters[StreamId(4L)] = [fn(_) { () }]
  @driver.SessionTransport::abort_send(transport, StreamId(4L), 9UL)
  @driver.SessionTransport::stop_receiving(transport, StreamId(4L), 10UL)
  assert_eq(fake.aborts, [(4L, 9L)])
  assert_eq(fake.stops, [(4L, 10L)])
}

///|
test "pump delivers stream drops as notices" {
  let session = @session.Session::new(Client, Draft22, { options: [], }).unwrap()
  let pump = QuicSessionPump::new(FakeConnection::new(), session)
  let result = pump.handle_transport_event(
    StreamDropped(StreamId(4L), ActiveStreamLimit),
  )
  assert_eq(result, Accepted)
  assert_true(
    pump
    .take_notices()
    .contains(Stream(StreamDroppedNotice(StreamId(4L), ActiveStreamLimit))),
  )
}

///|
test "pump abandons waiters on stream close and terminal failure" {
  let session = @session.Session::new(Client, Draft22, { options: [], }).unwrap()
  let pump = QuicSessionPump::new(FakeConnection::new(), session)
  let outcomes : Array[@driver.TransportWriteOutcome] = []
  pump.transport.waiters.send_waiters[StreamId(4L)] = [
    fn(outcome) { outcomes.push(outcome) },
  ]
  pump.transport.waiters.datagram_waiters[DatagramSendId(2L)] = fn(outcome) {
    outcomes.push(outcome)
  }
  let closed = pump.handle_transport_event(StreamClosed(StreamId(4L)))
  assert_eq(closed, Accepted)
  assert_eq(outcomes, [Abandoned])

  pump.transport.waiters.send_waiters[StreamId(8L)] = [
    fn(outcome) { outcomes.push(outcome) },
  ]
  pump.transport.waiters.datagram_waiters[DatagramSendId(3L)] = fn(outcome) {
    outcomes.push(outcome)
  }
  let terminal = pump.handle_transport_event(AllocationFailed)
  assert_eq(terminal, DriverFailed)
  assert_true(pump.failed())
  assert_true(pump.is_closed())
  assert_eq(outcomes.length(), 4)
  assert_true(
    outcomes[1] == Abandoned &&
    outcomes[2] == Abandoned &&
    outcomes[3] == Abandoned,
  )
  assert_true(pump.transport.waiters.send_waiters.is_empty())
  assert_true(pump.transport.waiters.datagram_waiters.is_empty())
}

///|
test "transport failed event fails the driver and abandons waiters" {
  let session = @session.Session::new(Client, Draft22, { options: [], }).unwrap()
  let pump = QuicSessionPump::new(FakeConnection::new(), session)
  let outcomes : Array[@driver.TransportWriteOutcome] = []
  pump.transport.waiters.send_waiters[StreamId(4L)] = [
    fn(outcome) { outcomes.push(outcome) },
  ]
  pump.transport.waiters.datagram_waiters[DatagramSendId(2L)] = fn(outcome) {
    outcomes.push(outcome)
  }
  let result = pump.handle_transport_event(
    TransportFailed(TransportError("boom")),
  )
  assert_eq(result, DriverFailed)
  assert_true(pump.failed())
  assert_eq(pump.failure(), Some(Transport(Unavailable)))
  assert_eq(outcomes, [Abandoned, Abandoned])
  assert_true(pump.transport.waiters.send_waiters.is_empty())
  assert_true(pump.transport.waiters.datagram_waiters.is_empty())
}

///|
test "driver helper resolves notice backpressure by draining" {
  let session = @session.Session::new(Client, Draft22, { options: [], }).unwrap()
  let config : @driver.SessionDriverConfig = {
    ..@driver.SessionDriverConfig::default(),
    max_pending_notices: 1,
  }
  let driver = QuicSessionDriver::new(
    FakeConnection::new(),
    session,
    driver_config=config,
  )
  let notices : Array[@session.SessionNotice] = []
  let first = driver.deliver_transport_event(
    StreamDropped(StreamId(4L), ActiveStreamLimit),
    fn(notice) { notices.push(notice) },
    fn(_, _) { () },
  )
  assert_eq(first, Accepted)
  let second = driver.deliver_transport_event(
    StreamDropped(StreamId(8L), EventQueueCount),
    fn(notice) { notices.push(notice) },
    fn(_, _) { () },
  )
  assert_eq(second, Accepted)
  assert_eq(notices.length(), 2)
  assert_true(!driver.backpressured())
}

///|
test "QuicSessionDriver forwards next_deadline_ms" {
  let session = @session.Session::new(Client, Draft22, { options: [], }).unwrap()
  let driver = QuicSessionDriver::new(FakeConnection::new(), session)
  assert_eq(driver.next_deadline_ms(), None)
}

///|
test "transport monotonic clock advances" {
  let first = monotonic_now_ms()
  native_sleep_ms(2)
  let second = monotonic_now_ms()
  assert_true(second > first)
}

///|
test "pump close is non-blocking and completes through bounded polling" {
  let fake = FakeConnection::new()
  fake.close_polls_until_done = 3
  let session = @session.Session::new(Client, Draft22, { options: [], }).unwrap()
  let pump = QuicSessionPump::new(fake, session)
  pump.begin_close(error_code=7L)
  assert_eq(fake.closed_code, Some(7L))
  assert_false(fake.close_done)
  assert_false(pump.poll_close(100UL, 10UL))
  assert_false(pump.poll_close(105UL, 10UL))
  assert_true(pump.poll_close(110UL, 10UL))
  assert_true(fake.close_done)
  assert_eq(fake.close_polls, 3)
  assert_true(pump.poll_close(200UL, 10UL))
}
