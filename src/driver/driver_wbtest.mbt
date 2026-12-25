///|
priv struct FakeTransport {
  open_acceptance : TransportAcceptance
  mut send_acceptance : TransportAcceptance
  mut sync_sends : Bool
  mut sync_send_outcome : TransportWriteOutcome
  mut sync_opens : Bool
  mut abandon_sends_on_abort : Bool
  retry_streams : Array[@session.StreamId]
  mut datagram_acceptance : TransportAcceptance
  opens : Array[(@session.StreamDirection, @session.StreamPurpose)]
  sends : Array[(@session.StreamId, Bytes, Bool)]
  datagrams : Array[Bytes]
  aborts : Array[(@session.StreamId, UInt64)]
  open_callbacks : Array[(TransportOpenOutcome) -> Unit]
  send_callbacks : Array[(@session.StreamId, (TransportWriteOutcome) -> Unit)]
  datagram_callbacks : Array[(TransportWriteOutcome) -> Unit]
  closes : Array[(UInt64, Bytes)]
}

///|
fn FakeTransport::new() -> FakeTransport {
  {
    open_acceptance: Accepted,
    send_acceptance: Accepted,
    sync_sends: false,
    sync_send_outcome: Written,
    sync_opens: false,
    abandon_sends_on_abort: false,
    retry_streams: [],
    datagram_acceptance: Accepted,
    opens: [],
    sends: [],
    datagrams: [],
    aborts: [],
    open_callbacks: [],
    send_callbacks: [],
    datagram_callbacks: [],
    closes: [],
  }
}

///|
impl SessionTransport for FakeTransport with fn open_stream(
  self,
  direction,
  purpose,
  on_done,
) {
  self.opens.push((direction, purpose))
  match self.open_acceptance {
    Accepted =>
      if self.sync_opens {
        on_done(Opened(StreamId(self.opens.length().to_int64() + 100L)))
      } else {
        self.open_callbacks.push(on_done)
      }
    _ => ()
  }
  self.open_acceptance
}

///|
impl SessionTransport for FakeTransport with fn send(
  self,
  stream,
  bytes,
  fin,
  on_done,
) {
  self.sends.push((stream, bytes, fin))
  let acceptance = if self.retry_streams.contains(stream) {
    Retry
  } else {
    self.send_acceptance
  }
  match acceptance {
    Accepted =>
      if self.sync_sends {
        on_done(self.sync_send_outcome)
      } else {
        self.send_callbacks.push((stream, on_done))
      }
    _ => ()
  }
  acceptance
}

///|
impl SessionTransport for FakeTransport with fn send_datagram(
  self,
  bytes,
  on_done,
) {
  self.datagrams.push(bytes)
  match self.datagram_acceptance {
    Accepted => self.datagram_callbacks.push(on_done)
    _ => ()
  }
  self.datagram_acceptance
}

///|
impl SessionTransport for FakeTransport with fn abort_send(self, stream, code) {
  self.aborts.push((stream, code))
  if self.abandon_sends_on_abort {
    let mut index = 0
    while index < self.send_callbacks.length() {
      let (candidate, callback) = self.send_callbacks[index]
      if candidate == stream {
        ignore(self.send_callbacks.remove(index))
        callback(Abandoned)
      } else {
        index = index + 1
      }
    }
  }
}

///|
impl SessionTransport for FakeTransport with fn stop_receiving(
  _self,
  _stream,
  _code,
) -> Unit {

}

///|
impl SessionTransport for FakeTransport with fn close_connection(
  self,
  code,
  reason,
) -> Unit {
  self.closes.push((code, reason))
}

///|
fn FakeTransport::complete_open(
  self : FakeTransport,
  outcome : TransportOpenOutcome,
) -> Unit {
  if self.open_callbacks.length() > 0 {
    let callback = self.open_callbacks.remove(0)
    callback(outcome)
  }
}

///|
fn FakeTransport::complete_send(
  self : FakeTransport,
  stream : @session.StreamId,
  outcome : TransportWriteOutcome,
) -> Unit {
  let mut index = 0
  while index < self.send_callbacks.length() {
    let (candidate, callback) = self.send_callbacks[index]
    if candidate == stream {
      ignore(self.send_callbacks.remove(index))
      callback(outcome)
      return
    }
    index = index + 1
  }
  abort("no pending send callback for stream \{stream}")
}

///|
fn driver_session() -> @session.Session {
  @session.Session::new(Client, Draft22, { options: [], }).unwrap()
}

///|
fn driver_config(
  opens : Int32,
  sends : Int32,
  datagrams : Int32,
) -> SessionDriverConfig {
  {
    ..SessionDriverConfig::default(),
    max_in_flight_opens: opens,
    max_in_flight_sends: sends,
    max_in_flight_datagrams: datagrams,
    max_send_chunk_bytes: 1048576,
  }
}

///|
test "driver retries a refused send in order until it is accepted" {
  let transport = FakeTransport::new()
  transport.send_acceptance = Retry
  let driver = SessionDriver::new(
    transport,
    driver_session(),
    driver_config(8, 8, 8),
  )
  let _ = driver.dispatch([
    SendChunk(StreamId(4L), b"first"),
    SendChunk(StreamId(5L), b"other"),
  ])
  assert_eq(transport.sends.length(), 2)
  assert_eq(driver.pending_action_count(), 2)
  transport.send_acceptance = Accepted
  driver.pump()
  assert_eq(driver.pending_action_count(), 0)
  assert_eq(transport.sends.length(), 4)
  assert_eq(transport.sends[2].0, 4L)
  assert_eq(transport.sends[3].0, 5L)
}

///|
test "driver keeps per-stream order after a temporary refusal" {
  let transport = FakeTransport::new()
  let driver = SessionDriver::new(
    transport,
    driver_session(),
    driver_config(8, 8, 8),
  )
  transport.retry_streams.push(4L)
  let _ = driver.dispatch([
    SendChunk(StreamId(4L), b"first"),
    SendChunk(StreamId(4L), b"second"),
  ])
  // The second action on the refused stream is not attempted out of order.
  assert_eq(transport.sends.length(), 1)
  assert_eq(driver.pending_action_count(), 2)
  let _ = driver.dispatch([SendChunk(StreamId(5L), b"other")])
  // Stream 4 is still blocked, but stream 5 is accepted independently.
  assert_eq(transport.sends.length(), 3)
  assert_eq(transport.sends[2].0, 5L)
  assert_eq(driver.pending_action_count(), 2)
}

///|
test "driver drops queued sends for an aborted stream" {
  let transport = FakeTransport::new()
  transport.send_acceptance = Retry
  let driver = SessionDriver::new(
    transport,
    driver_session(),
    driver_config(8, 8, 8),
  )
  let _ = driver.dispatch([
    SendChunk(StreamId(4L), b"queued"),
    AbortSend(StreamId(4L), 7UL),
    SendChunk(StreamId(5L), b"kept"),
  ])
  assert_eq(transport.aborts, [(4L, 7UL)])
  assert_eq(driver.pending_action_count(), 1)
  transport.send_acceptance = Accepted
  driver.pump()
  assert_eq(transport.sends.length(), 2)
  assert_eq(transport.sends[1].0, 5L)
}

///|
test "driver respects the configured in-flight send limit" {
  let transport = FakeTransport::new()
  let driver = SessionDriver::new(
    transport,
    driver_session(),
    driver_config(8, 1, 8),
  )
  let _ = driver.dispatch([
    SendChunk(StreamId(4L), b"first"),
    SendChunk(StreamId(5L), b"second"),
  ])
  assert_eq(transport.sends.length(), 1)
  assert_eq(driver.pending_action_count(), 1)
  transport.complete_send(StreamId(4L), Written)
  assert_eq(transport.sends.length(), 2)
  assert_eq(driver.pending_action_count(), 0)
}

///|
test "driver frees a send slot when abort synchronously abandons the in-flight send" {
  let transport = FakeTransport::new()
  let driver = SessionDriver::new(
    transport,
    driver_session(),
    driver_config(8, 1, 8),
  )
  assert_eq(
    driver.dispatch([
      SendChunk(StreamId(4L), b"first"),
      SendChunk(StreamId(5L), b"second"),
    ]),
    Accepted,
  )
  assert_eq(transport.sends, [(4L, b"first", false)])
  assert_eq(driver.pending_action_count(), 1)
  transport.abandon_sends_on_abort = true
  assert_eq(driver.dispatch([AbortSend(StreamId(4L), 2UL)]), Accepted)
  assert_eq(transport.aborts, [(4L, 2UL)])
  assert_eq(transport.sends, [(4L, b"first", false), (5L, b"second", false)])
  assert_eq(driver.pending_action_count(), 0)
  assert_false(driver.has_pending_sends(StreamId(4L)))
  assert_eq(driver.events.to_array(), [])
}

///|
test "driver frees a synchronous Abandoned last-chunk send slot without an event" {
  let transport = FakeTransport::new()
  transport.sync_sends = true
  transport.sync_send_outcome = Abandoned
  let driver = SessionDriver::new(
    transport,
    driver_session(),
    driver_config(8, 1, 8),
  )
  assert_eq(
    driver.dispatch([
      SendChunk(StreamId(4L), b"first"),
      SendChunk(StreamId(5L), b"second"),
    ]),
    Accepted,
  )
  assert_eq(transport.sends, [(4L, b"first", false), (5L, b"second", false)])
  assert_eq(driver.pending_action_count(), 0)
  assert_eq(driver.in_flight_sends, 0)
  assert_false(driver.has_pending_sends(StreamId(4L)))
  assert_eq(driver.events.to_array(), [])
}

///|
test "driver reports an opened stream and forwards its purpose" {
  let transport = FakeTransport::new()
  let session = driver_session()
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  let _ = driver.dispatch(session.start().unwrap())
  assert_eq(transport.opens.length(), 1)
  assert_eq(transport.opens[0].1, Control)
  transport.complete_open(Opened(StreamId(10L)))
  assert_eq(driver.take_opened_streams(), [(Control, 10L)])
  assert_eq(transport.sends.length(), 1)
  assert_eq(transport.sends[0].0, 10L)
}

///|
test "driver terminates on an asynchronous stream open failure" {
  let transport = FakeTransport::new()
  let session = driver_session()
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  let _ = driver.dispatch(session.start().unwrap())
  transport.complete_open(OpenFailed(Backend(-10L)))
  assert_true(driver.failed())
  assert_eq(driver.failure(), Some(Transport(Backend(-10L))))
  assert_eq(driver.take_notices(), [
    Lifecycle(SessionEndedNotice(Transport(Backend(-10L)))),
  ])
}

///|
test "driver terminates on an asynchronous stream write failure" {
  let transport = FakeTransport::new()
  let driver = SessionDriver::new(
    transport,
    driver_session(),
    driver_config(8, 8, 8),
  )
  let _ = driver.dispatch([SendChunk(StreamId(4L), b"payload")])
  transport.complete_send(StreamId(4L), WriteFailed(Backend(-11L)))
  assert_true(driver.failed())
  assert_eq(driver.failure(), Some(Transport(Backend(-11L))))
  assert_eq(driver.take_notices(), [
    Lifecycle(SessionEndedNotice(Transport(Backend(-11L)))),
  ])
}

///|
test "driver treats a transport failure event as terminal" {
  let driver = SessionDriver::new(
    FakeTransport::new(),
    driver_session(),
    driver_config(8, 8, 8),
  )
  let updates = Ref(0)
  driver.set_update_handler(fn() { updates.val = updates.val + 1 })
  driver.receive(TransportFailed(Backend(-12L)))
  assert_true(driver.failed())
  assert_eq(driver.failure(), Some(Transport(Backend(-12L))))
  assert_eq(driver.take_notices(), [
    Lifecycle(SessionEndedNotice(Transport(Backend(-12L)))),
  ])
  assert_eq(updates.val, 1)
}

///|
test "driver opens stay within the in-flight limit with synchronous completions" {
  let session = driver_ready_session()
  let (_, first) = session
    .subscribe_track({ namespace_fields: [b"demo"], name: b"first", })
    .unwrap()
  let (_, second) = session
    .subscribe_track({ namespace_fields: [b"demo"], name: b"second", })
    .unwrap()
  let transport = FakeTransport::new()
  transport.sync_opens = true
  let driver = SessionDriver::new(transport, session, driver_config(1, 8, 8))
  assert_eq(driver.dispatch(first + second), Accepted)
  assert_eq(transport.opens.length(), 2)
  assert_eq(driver.take_opened_streams(), [
    (Request(RequestId(0UL)), 101L),
    (Request(RequestId(2UL)), 102L),
  ])
}

///|
test "driver turns a fatal transport result into a session end" {
  let transport = FakeTransport::new()
  transport.send_acceptance = Fatal(Backend(-9L))
  let driver = SessionDriver::new(
    transport,
    driver_session(),
    driver_config(8, 8, 8),
  )
  let _ = driver.dispatch([SendChunk(StreamId(4L), b"payload")])
  assert_true(driver.failed())
  assert_eq(driver.failure(), Some(Transport(Backend(-9L))))
  assert_eq(driver.take_notices(), [
    Lifecycle(SessionEndedNotice(Transport(Backend(-9L)))),
  ])
}

///|
test "driver retries datagrams independently of sends" {
  let transport = FakeTransport::new()
  transport.datagram_acceptance = Retry
  let driver = SessionDriver::new(
    transport,
    driver_session(),
    driver_config(8, 8, 8),
  )
  let _ = driver.dispatch([
    SendDatagram(DatagramToken(0UL), b"datagram"),
    SendChunk(StreamId(4L), b"payload"),
  ])
  assert_eq(transport.datagrams.length(), 1)
  assert_eq(transport.sends.length(), 1)
  assert_eq(driver.pending_action_count(), 1)
}

///|
test "driver caps datagrams independently" {
  let transport = FakeTransport::new()
  let driver = SessionDriver::new(
    transport,
    driver_session(),
    driver_config(8, 8, 1),
  )
  let _ = driver.dispatch([
    SendDatagram(DatagramToken(0UL), b"one"),
    SendDatagram(DatagramToken(1UL), b"two"),
  ])
  assert_eq(transport.datagrams.length(), 1)
  assert_eq(driver.pending_action_count(), 1)
  transport.datagram_callbacks[0](Written)
  assert_eq(transport.datagrams.length(), 2)
  assert_eq(driver.pending_action_count(), 0)
}

///|
test "driver reports datagram write failure without failing the session" {
  let transport = FakeTransport::new()
  let driver = SessionDriver::new(
    transport,
    driver_session(),
    driver_config(8, 8, 8),
  )
  let _ = driver.dispatch([SendDatagram(DatagramToken(7UL), b"payload")])
  assert_eq(transport.datagrams.length(), 1)
  transport.datagram_callbacks[0](WriteFailed(Unavailable))
  assert_false(driver.failed())
  assert_eq(driver.failure(), None)
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(7UL), Unavailable)),
  ])
}

///|
test "driver reports a canceled datagram send as closed" {
  let transport = FakeTransport::new()
  let driver = SessionDriver::new(
    transport,
    driver_session(),
    driver_config(8, 8, 8),
  )
  let _ = driver.dispatch([SendDatagram(DatagramToken(8UL), b"payload")])
  transport.datagram_callbacks[0](WriteCanceled)
  assert_false(driver.failed())
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(8UL), Closed)),
  ])
}

///|
test "driver releases the in-flight slot of a synchronous send" {
  let transport = FakeTransport::new()
  transport.sync_sends = true
  let driver = SessionDriver::new(
    transport,
    driver_session(),
    driver_config(8, 8, 8),
  )
  let _ = driver.dispatch([SendChunk(StreamId(4L), b"payload")])
  assert_eq(driver.pending_action_count(), 0)
  assert_false(driver.has_pending_sends(StreamId(4L)))
}

///|
test "driver dispatch enforces the pending action count boundary" {
  let transport = FakeTransport::new()
  transport.send_acceptance = Retry
  let driver = SessionDriver::new(transport, driver_session(), {
    ..driver_config(8, 8, 8),
    max_pending_actions: 2,
    max_pending_bytes: 100L,
  })
  assert_eq(
    driver.dispatch([SendChunk(StreamId(4L), b""), SendChunk(StreamId(5L), b"")]),
    Accepted,
  )
  assert_eq(driver.pending_action_count(), 2)
  assert_eq(driver.dispatch([SendChunk(StreamId(6L), b"")]), QueueFull)
  assert_eq(
    driver.dispatch([
      SendChunk(StreamId(7L), b""),
      SendChunk(StreamId(8L), b""),
      SendChunk(StreamId(9L), b""),
    ]),
    TooLarge,
  )
  transport.send_acceptance = Accepted
  driver.pump()
  assert_eq(driver.pending_action_count(), 0)
  assert_eq(driver.dispatch([SendChunk(StreamId(6L), b"")]), Accepted)
}

///|
test "driver clamps non-positive chunk limits to one byte and sends empty fin" {
  let transport = FakeTransport::new()
  transport.sync_sends = true
  let driver = SessionDriver::new(transport, driver_session(), {
    ..driver_config(8, 8, 8),
    max_send_chunk_bytes: 0,
  })
  assert_eq(driver.dispatch([SendFin(StreamId(4L), b"ab")]), Accepted)
  assert_eq(transport.sends, [(4L, b"a", false), (4L, b"b", true)])
  assert_eq(driver.dispatch([SendFin(StreamId(5L), b"")]), Accepted)
  assert_eq(transport.sends, [
    (4L, b"a", false),
    (4L, b"b", true),
    (5L, b"", true),
  ])
}

///|
test "driver rejects queue overflow atomically and permits abort" {
  let transport = FakeTransport::new()
  transport.send_acceptance = Retry
  let session = driver_session()
  let config = {
    ..driver_config(1, 1, 1),
    max_pending_actions: 1,
    max_pending_bytes: 4L,
  }
  let driver = SessionDriver::new(transport, session, config)
  assert_eq(driver.dispatch([SendChunk(StreamId(4L), b"1234")]), Accepted)
  assert_eq(driver.dispatch([SendChunk(StreamId(5L), b"x")]), QueueFull)
  assert_eq(driver.dispatch([SendChunk(StreamId(5L), b"12345")]), TooLarge)
  assert_eq(driver.pending_action_count(), 1)
  assert_eq(driver.dispatch([AbortSend(StreamId(4L), 2UL)]), Accepted)
  assert_eq(driver.pending_action_count(), 0)
  assert_eq(transport.aborts, [(4L, 2UL)])
}

///|
test "driver chunks writes and attaches fin only to final chunk" {
  let transport = FakeTransport::new()
  let driver = SessionDriver::new(transport, driver_session(), {
    ..driver_config(1, 1, 1),
    max_send_chunk_bytes: 3,
  })
  assert_eq(driver.dispatch([SendFin(StreamId(4L), b"1234567")]), Accepted)
  assert_eq(transport.sends, [(4L, b"123", false)])
  let (_, done) = transport.send_callbacks.remove(0)
  done(Written)
  assert_eq(transport.sends, [(4L, b"123", false), (4L, b"456", false)])
  let (_, done) = transport.send_callbacks.remove(0)
  done(Written)
  assert_eq(transport.sends, [
    (4L, b"123", false),
    (4L, b"456", false),
    (4L, b"7", true),
  ])
}

///|
test "driver handles synchronous chunk completion without stalling" {
  let transport = FakeTransport::new()
  transport.sync_sends = true
  let driver = SessionDriver::new(transport, driver_session(), {
    ..driver_config(1, 1, 1),
    max_send_chunk_bytes: 3,
  })
  assert_eq(driver.dispatch([SendFin(StreamId(4L), b"1234567")]), Accepted)
  assert_eq(transport.sends.length(), 3)
  assert_eq(driver.pending_action_count(), 0)
}

///|
test "driver keeps later writes behind every chunk of the same stream" {
  let transport = FakeTransport::new()
  let driver = SessionDriver::new(transport, driver_session(), {
    ..driver_config(1, 4, 1),
    max_send_chunk_bytes: 3,
  })
  assert_eq(
    driver.dispatch([
      SendChunk(StreamId(4L), b"1234567"),
      SendFin(StreamId(4L), b"end"),
    ]),
    Accepted,
  )
  assert_eq(transport.sends, [(4L, b"123", false)])
  let (_, done) = transport.send_callbacks.remove(0)
  done(Written)
  assert_eq(transport.sends, [(4L, b"123", false), (4L, b"456", false)])
  let (_, done) = transport.send_callbacks.remove(0)
  done(Written)
  assert_eq(transport.sends, [
    (4L, b"123", false),
    (4L, b"456", false),
    (4L, b"7", false),
    (4L, b"end", true),
  ])
}

///|
test "driver abort discards even following writes in the same batch" {
  let transport = FakeTransport::new()
  let driver = SessionDriver::new(
    transport,
    driver_session(),
    driver_config(1, 1, 1),
  )
  assert_eq(
    driver.dispatch([
      AbortSend(StreamId(4L), 2UL),
      SendFin(StreamId(4L), b"never"),
    ]),
    Accepted,
  )
  assert_eq(transport.sends.length(), 0)
  assert_eq(driver.pending_action_count(), 0)
}

///|
test "driver expires queued object writes using the latest clock value" {
  let transport = FakeTransport::new()
  transport.send_acceptance = Retry
  let driver = SessionDriver::new(
    transport,
    driver_session(),
    driver_config(1, 1, 1),
  )
  driver.set_clock(fn() { 10UL })
  assert_eq(
    driver.dispatch([SendObjectChunk(StreamId(4L), b"body", 20UL)]),
    Accepted,
  )
  assert_eq(transport.sends.length(), 1)
  driver.set_clock(fn() { 19UL })
  driver.attempt_pending()
  assert_eq(driver.events.to_array(), [])
  assert_eq(driver.pending_action_count(), 1)
  driver.set_clock(fn() { 20UL })
  driver.attempt_pending()
  assert_eq(driver.events.to_array(), [
    ActionDeadlineExpired(StreamSend(StreamId(4L))),
  ])
  assert_eq(transport.sends.length(), 1)
  assert_eq(driver.pending_action_count(), 0)
}

///|
test "driver reports queued object datagram expiry as a neutral deadline event" {
  let transport = FakeTransport::new()
  transport.datagram_acceptance = Retry
  let driver = SessionDriver::new(
    transport,
    driver_session(),
    driver_config(1, 1, 1),
  )
  driver.set_now_ms(10UL)
  assert_eq(
    driver.dispatch([SendObjectDatagram(DatagramToken(7UL), b"body", 20UL)]),
    Accepted,
  )
  assert_eq(transport.datagrams.length(), 1)
  assert_eq(driver.pending_action_count(), 1)
  driver.set_now_ms(19UL)
  driver.attempt_pending()
  assert_eq(driver.events.to_array(), [])
  assert_eq(driver.pending_action_count(), 1)
  driver.set_now_ms(20UL)
  driver.attempt_pending()
  assert_eq(driver.events.to_array(), [
    ActionDeadlineExpired(DatagramSend(DatagramToken(7UL))),
  ])
  assert_eq(transport.datagrams.length(), 1)
  assert_eq(driver.pending_action_count(), 0)
}

///|
test "driver keeps untimed and unexpired queued actions when the clock advances" {
  let transport = FakeTransport::new()
  transport.send_acceptance = Retry
  transport.datagram_acceptance = Retry
  let driver = SessionDriver::new(
    transport,
    driver_session(),
    driver_config(8, 8, 8),
  )
  driver.set_now_ms(100UL)
  assert_eq(
    driver.dispatch([
      SendChunk(StreamId(4L), b"untimed"),
      SendDatagram(DatagramToken(0UL), b"plain"),
      SendObjectChunk(StreamId(5L), b"later", 500UL),
    ]),
    Accepted,
  )
  assert_eq(driver.pending_action_count(), 3)
  driver.set_now_ms(400UL)
  driver.pump()
  assert_eq(driver.pending_action_count(), 3)
  assert_eq(driver.events.to_array(), [])
  assert_eq(transport.aborts, [])
}

///|
test "driver applies queued abort before earlier data and preserves other streams" {
  let transport = FakeTransport::new()
  transport.send_acceptance = Retry
  let driver = SessionDriver::new(
    transport,
    driver_session(),
    driver_config(1, 4, 1),
  )
  assert_eq(driver.dispatch([SendChunk(StreamId(4L), b"queued")]), Accepted)
  transport.send_acceptance = Accepted
  assert_eq(
    driver.dispatch([
      SendChunk(StreamId(5L), b"other"),
      AbortSend(StreamId(4L), 2UL),
    ]),
    Accepted,
  )
  assert_eq(transport.sends, [(4L, b"queued", false), (5L, b"other", false)])
  assert_eq(transport.aborts, [(4L, 2UL)])
  assert_eq(driver.pending_action_count(), 0)
}

///|
test "driver closes the transport when the session rejects an event with an error" {
  let transport = FakeTransport::new()
  let driver = SessionDriver::new(
    transport,
    driver_session(),
    driver_config(8, 8, 8),
  )
  driver.receive(StreamOpened(Control, StreamId(4L)))
  assert_true(driver.failed())
  assert_eq(driver.failure(), Some(SessionError(UnexpectedMessage)))
  assert_eq(transport.closes, [(3UL, b"session error")])
}

///|
test "driver handles terminal transport event before retrying queued data" {
  let transport = FakeTransport::new()
  transport.send_acceptance = Retry
  let driver = SessionDriver::new(
    transport,
    driver_session(),
    driver_config(1, 4, 1),
  )
  assert_eq(driver.dispatch([SendChunk(StreamId(4L), b"queued")]), Accepted)
  transport.send_acceptance = Accepted
  driver.receive(TransportFailed(Backend(-10L)))
  assert_eq(transport.sends.length(), 1)
  assert_true(driver.failed())
  assert_eq(driver.pending_action_count(), 0)
}

///|
fn driver_ready_session() -> @session.Session {
  let session = @session.Session::new(Client, Draft22, { options: [], }).unwrap()
  session.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  ignore(
    session.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=65535),
    ),
  )
  ignore(session.start().unwrap())
  ignore(session.receive(StreamOpened(Control, StreamId(10))))
  ignore(session.receive(InboundStreamStarted(StreamId(11), Unidirectional)))
  ignore(session.receive(StreamData(StreamId(11), b"\xaf\x00\x00\x00")))
  ignore(session.receive(SendCompleted(StreamId(10), Sent)))
  ignore(session.take_notices())
  session
}

///|
fn driver_timed_publisher() -> @session.Session {
  let session = driver_ready_session()
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  ignore(session.publish_track(track, TrackAlias(1UL)).unwrap())
  ignore(session.receive(StreamOpened(Request(0UL), StreamId(20))))
  ignore(session.receive(StreamData(StreamId(20), b"\x07\x00\x01\x00")))
  ignore(session.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  ignore(
    session.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe({
          request_id: 1UL,
          track,
          parameters: [
            { kind: 0x02UL, value: VarInt(10UL), },
            { kind: 0x06UL, value: VarInt(20UL), },
          ],
        }).unwrap(),
      ),
    ),
  )
  ignore(
    session.accept_subscription(@session.InboundRequest::new(1UL, 40)).unwrap(),
  )
  ignore(session.take_notices())
  session
}

///|
test "driver set_clock supplies session time through operations" {
  let transport = FakeTransport::new()
  let session = driver_timed_publisher()
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  let now = Ref(100UL)
  driver.set_clock(fn() { now.val })
  let ops = driver.operations()
  let group = ops.open_object_group(StreamId(40), 0UL).unwrap()
  let token = group.token()
  transport.complete_open(Opened(StreamId(50L)))
  assert_eq(driver.take_opened_streams(), [(Object(token), StreamId(50L))])
  assert_eq(group.send(b"payload"), Ok(()))
  assert_eq(group.finish(), Ok(()))
  now.val = 119UL
  driver.tick()
  assert_true(transport.aborts.is_empty())
  now.val = 120UL
  driver.tick()
  assert_eq(transport.aborts, [(50L, 2UL)])
}

///|
test "driver set_now_ms replaces an installed clock source" {
  let transport = FakeTransport::new()
  let session = driver_ready_session()
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  let ops = driver.operations()
  driver.set_clock(fn() { 500UL })
  driver.set_now_ms(100UL)
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  assert_eq(ops.publish_track(track, TrackAlias(1UL)), Ok(RequestId(0UL)))
  assert_eq(ops.send_goaway(10UL), Ok(()))
  assert_eq(driver.last_clock_ms, Some(100UL))
  driver.tick()
  assert_eq(driver.take_notices(), [])
  driver.set_now_ms(110UL)
  driver.tick()
  assert_eq(driver.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(0x10UL, b""))),
  ])
  assert_eq(transport.closes, [(0x10UL, b"")])
}

///|
test "driver forwards only nondecreasing clock observations" {
  let transport = FakeTransport::new()
  let driver = SessionDriver::new(
    transport,
    driver_session(),
    driver_config(8, 8, 8),
  )
  let now = Ref(10UL)
  driver.set_clock(fn() { now.val })
  assert_false(driver.advance_session_clock())
  assert_eq(driver.last_clock_ms, Some(10UL))
  now.val = 9UL
  assert_false(driver.advance_session_clock())
  assert_eq(driver.last_clock_ms, Some(10UL))
  now.val = 10UL
  assert_false(driver.advance_session_clock())
  assert_eq(driver.last_clock_ms, Some(10UL))
  now.val = 11UL
  assert_false(driver.advance_session_clock())
  assert_eq(driver.last_clock_ms, Some(11UL))
}

///|
test "driver set_now_ms anchors and expires session GOAWAY deadlines on tick" {
  let transport = FakeTransport::new()
  let session = driver_ready_session()
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  let ops = driver.operations()
  driver.set_now_ms(100UL)
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  assert_eq(ops.publish_track(track, TrackAlias(1UL)), Ok(RequestId(0UL)))
  assert_eq(ops.send_goaway(10UL), Ok(()))
  driver.set_now_ms(109UL)
  driver.tick()
  assert_eq(driver.take_notices(), [])
  driver.set_now_ms(110UL)
  driver.tick()
  assert_eq(driver.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(0x10UL, b""))),
  ])
  assert_eq(transport.closes, [(0x10UL, b"")])
}

///|
test "driver set_now_ms expires queued object writes on tick" {
  let transport = FakeTransport::new()
  transport.send_acceptance = Retry
  let driver = SessionDriver::new(
    transport,
    driver_session(),
    driver_config(1, 1, 1),
  )
  driver.set_now_ms(10UL)
  assert_eq(
    driver.dispatch([SendObjectChunk(StreamId(4L), b"body", 20UL)]),
    Accepted,
  )
  assert_eq(transport.sends.length(), 1)
  transport.send_acceptance = Accepted
  driver.set_now_ms(21UL)
  driver.tick()
  assert_eq(transport.sends.length(), 1)
  assert_eq(driver.pending_action_count(), 0)
}

///|
test "driver delivers queued object chunk expiry to the timed session" {
  let transport = FakeTransport::new()
  let session = driver_timed_publisher()
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  let now = Ref(100UL)
  driver.set_clock(fn() { now.val })
  let ops = driver.operations()
  let group = ops.open_object_group(StreamId(40), 0UL).unwrap()
  transport.complete_open(Opened(StreamId(50L)))
  ignore(driver.take_opened_streams())
  transport.send_acceptance = Retry
  assert_eq(group.send(b"payload"), Ok(()))
  assert_eq(driver.pending_action_count(), 1)
  now.val = 109UL
  driver.tick()
  assert_eq(driver.pending_action_count(), 1)
  assert_true(transport.aborts.is_empty())
  now.val = 110UL
  driver.tick()
  assert_eq(driver.pending_action_count(), 0)
  assert_eq(transport.aborts, [(50L, 2UL)])
  assert_eq(driver.take_notices(), [
    Stream(StreamSendFinishedNotice(StreamId(50L), Reset)),
  ])
}

///|
test "driver delivers queued datagram expiry to the timed session" {
  let transport = FakeTransport::new()
  transport.datagram_acceptance = Retry
  let session = driver_timed_publisher()
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  let now = Ref(100UL)
  driver.set_clock(fn() { now.val })
  let ops = driver.operations()
  let token = ops
    .send_object_datagram(StreamId(40L), {
      track_alias: 1UL,
      group_id: 0UL,
      object_id: 0UL,
      publisher_priority: None,
      end_of_group: false,
      properties: b"",
      status: Normal,
      payload: b"payload",
    })
    .unwrap()
  assert_eq(driver.take_notices(), [Datagram(DatagramQueuedNotice(token))])
  assert_eq(driver.pending_action_count(), 1)
  now.val = 109UL
  driver.tick()
  assert_eq(driver.pending_action_count(), 1)
  assert_eq(driver.take_notices(), [])
  now.val = 110UL
  driver.tick()
  assert_eq(driver.pending_action_count(), 0)
  assert_eq(driver.take_notices(), [])
}

///|
test "driver delivers notices from rejected action batches without duplication" {
  let transport = FakeTransport::new()
  transport.send_acceptance = Retry
  let session = driver_timed_publisher()
  let config = { ..driver_config(8, 8, 8), max_pending_actions: 1, }
  let driver = SessionDriver::new(transport, session, config)
  let updates = Ref(0)
  driver.set_update_handler(fn() { updates.val = updates.val + 1 })
  assert_eq(driver.dispatch([SendChunk(StreamId(6L), b"fill")]), Accepted)
  assert_eq(updates.val, 0)
  assert_eq(driver.pending_action_count(), 1)
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  assert_eq(
    session.receive(InboundStreamStarted(StreamId(42), Bidirectional)),
    Ok([]),
  )
  assert_eq(
    session.receive(
      StreamData(
        StreamId(42),
        @protocol.encode_subscribe({ request_id: 3UL, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(session.take_notices())
  let actions = session
    .accept_subscription(@session.InboundRequest::new(3UL, 42))
    .unwrap()
  assert_eq(driver.dispatch(actions), QueueFull)
  assert_eq(updates.val, 1)
  assert_eq(driver.take_notices(), [
    Subscribe(
      PeerSubscriptionAcceptedNotice(
        @session.InboundRequest::new(RequestId(3UL), StreamId(42)),
        TrackAlias(1UL),
      ),
    ),
  ])
  assert_eq(driver.pending_action_count(), 1)
  transport.send_acceptance = Accepted
  driver.pump()
  assert_eq(driver.pending_action_count(), 0)
  assert_eq(driver.dispatch(actions), Accepted)
  assert_eq(driver.take_notices(), [])
  assert_eq(updates.val, 1)
  assert_eq(transport.sends.length(), 3)
  assert_eq(transport.sends[2].0, 42L)
}

///|
test "driver update handler fires for too-large dispatches that drain notices" {
  let transport = FakeTransport::new()
  let session = driver_session()
  let driver = SessionDriver::new(transport, session, {
    ..driver_config(8, 8, 8),
    max_pending_bytes: 4L,
  })
  let updates = Ref(0)
  driver.set_update_handler(fn() { updates.val = updates.val + 1 })
  assert_eq(session.receive(PeerClosed(1UL)), Ok([]))
  assert_eq(driver.dispatch([SendChunk(StreamId(4L), b"12345")]), TooLarge)
  assert_eq(updates.val, 1)
  assert_eq(driver.take_notices(), [Lifecycle(SessionEndedNotice(Peer(1UL)))])
  assert_eq(driver.dispatch([SendChunk(StreamId(4L), b"12345")]), TooLarge)
  assert_eq(updates.val, 1)
}

///|
test "driver update handler fires on failed event and dispatch boundaries" {
  let transport = FakeTransport::new()
  let session = driver_session()
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  let updates = Ref(0)
  driver.set_update_handler(fn() { updates.val = updates.val + 1 })
  driver.receive(StreamOpened(Control, StreamId(4L)))
  assert_true(driver.failed())
  assert_eq(updates.val, 1)

  assert_eq(
    session.receive(DatagramSendFailed(DatagramToken(1UL), Unavailable)),
    Ok([]),
  )
  driver.receive(DatagramSendCapabilityChanged(enabled=false, max_length=0))
  assert_eq(updates.val, 2)
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(1UL), Unavailable)),
  ])

  assert_eq(
    session.receive(DatagramSendFailed(DatagramToken(2UL), Closed)),
    Ok([]),
  )
  assert_eq(driver.dispatch([SendChunk(StreamId(4L), b"x")]), DriverFailed)
  assert_eq(updates.val, 3)
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(2UL), Closed)),
  ])

  assert_eq(
    session.receive(DatagramSendFailed(DatagramToken(3UL), Internal)),
    Ok([]),
  )
  driver.pumping = true
  driver.pump()
  assert_eq(updates.val, 4)
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(3UL), Internal)),
  ])
  driver.pumping = false
}

///|
test "driver update handler fires when pump is called re-entrantly" {
  let transport = FakeTransport::new()
  let session = driver_session()
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  let updates = Ref(0)
  driver.set_update_handler(fn() { updates.val = updates.val + 1 })
  assert_eq(
    session.receive(DatagramSendFailed(DatagramToken(4UL), Unavailable)),
    Ok([]),
  )
  driver.pumping = true
  driver.pump()
  assert_eq(updates.val, 1)
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(4UL), Unavailable)),
  ])
  driver.pumping = false
}

///|
test "driver next_deadline_ms combines session and pending object deadlines" {
  let transport = FakeTransport::new()
  transport.send_acceptance = Retry
  transport.datagram_acceptance = Retry
  let driver = SessionDriver::new(
    transport,
    driver_ready_session(),
    driver_config(8, 8, 8),
  )
  driver.set_now_ms(100UL)
  let ops = driver.operations()
  assert_eq(ops.send_goaway(100UL), Ok(()))
  assert_eq(driver.next_deadline_ms(), Some(200UL))
  assert_eq(
    driver.dispatch([SendObjectChunk(StreamId(4L), b"body", 150UL)]),
    Accepted,
  )
  assert_eq(driver.next_deadline_ms(), Some(150UL))
  assert_eq(
    driver.dispatch([SendObjectDatagram(DatagramToken(1UL), b"d", 130UL)]),
    Accepted,
  )
  assert_eq(driver.next_deadline_ms(), Some(130UL))
  driver.set_now_ms(300UL)
  assert_eq(driver.next_deadline_ms(), Some(130UL))
  driver.receive(TransportFailed(Backend(-1L)))
  assert_eq(driver.next_deadline_ms(), None)
}

///|
test "driver notice count overflow fails terminally and preserves admitted notices" {
  let transport = FakeTransport::new()
  let session = driver_ready_session()
  let driver = SessionDriver::new(transport, session, {
    ..driver_config(8, 8, 8),
    max_pending_notices: 1,
  })
  assert_eq(
    session.receive(DatagramSendFailed(DatagramToken(1UL), Unavailable)),
    Ok([]),
  )
  assert_eq(
    session.receive(DatagramSendFailed(DatagramToken(2UL), Unavailable)),
    Ok([]),
  )
  assert_eq(driver.dispatch([]), DriverFailed)
  assert_true(driver.failed())
  assert_eq(driver.failure(), Some(PendingOverflow))
  assert_eq(transport.closes, [(1UL, b"driver pending queue overflow")])
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(1UL), Unavailable)),
  ])
}

///|
test "pending overflow preserves admitted notices and leaves session notices undrained" {
  let transport = FakeTransport::new()
  let session = driver_ready_session()
  let driver = SessionDriver::new(transport, session, {
    ..driver_config(8, 8, 8),
    max_pending_notices: 1,
  })
  assert_eq(
    session.receive(DatagramSendFailed(DatagramToken(1UL), Unavailable)),
    Ok([]),
  )
  assert_eq(driver.dispatch([]), Accepted)
  assert_eq(
    session.receive(DatagramSendFailed(DatagramToken(2UL), Unavailable)),
    Ok([]),
  )
  driver.append_notices([
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(3UL), Unavailable)),
  ])
  assert_true(driver.failed())
  assert_eq(driver.failure(), Some(PendingOverflow))
  assert_eq(transport.closes, [(1UL, b"driver pending queue overflow")])
  assert_eq(session.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(2UL), Unavailable)),
  ])
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(1UL), Unavailable)),
  ])
}

///|
test "driver notice byte overflow fails terminally and preserves admitted notices" {
  let transport = FakeTransport::new()
  let session = driver_ready_session()
  let driver = SessionDriver::new(transport, session, {
    ..driver_config(8, 8, 8),
    max_pending_notice_bytes: 5L,
  })
  let goaway = @protocol.encode_goaway({ uri: b"abcde", timeout_ms: 0UL, }).unwrap()
  ignore(session.receive(StreamData(StreamId(11), goaway)))
  assert_eq(driver.dispatch([]), DriverFailed)
  assert_true(driver.failed())
  assert_eq(driver.failure(), Some(PendingOverflow))
  assert_eq(transport.closes, [(1UL, b"driver pending queue overflow")])
  assert_eq(driver.take_notices(), [
    Control(
      ControlMessageReceivedNotice(GoAway({ uri: b"abcde", timeout_ms: 0UL, })),
    ),
  ])
}

///|
test "driver opened stream overflow fails terminally and preserves admitted streams" {
  let transport = FakeTransport::new()
  let session = driver_session()
  let driver = SessionDriver::new(transport, session, {
    ..driver_config(8, 8, 8),
    max_pending_opened_streams: 1,
  })
  assert_eq(driver.dispatch(session.start().unwrap()), Accepted)
  assert_eq(transport.opens.length(), 1)
  transport.complete_open(Opened(StreamId(10L)))
  assert_eq(driver.dispatch([OpenStream(Unidirectional, Control)]), Accepted)
  assert_eq(transport.opens.length(), 2)
  transport.complete_open(Opened(StreamId(11L)))
  assert_true(driver.failed())
  assert_eq(driver.failure(), Some(PendingOverflow))
  assert_eq(transport.closes, [(1UL, b"driver pending queue overflow")])
  assert_eq(driver.take_opened_streams(), [(Control, 10L)])
}

///|
test "driver notice and opened stream queues drain FIFO and clear" {
  let transport = FakeTransport::new()
  let session = driver_ready_session()
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  assert_eq(
    session.receive(DatagramSendFailed(DatagramToken(1UL), Unavailable)),
    Ok([]),
  )
  assert_eq(
    session.receive(DatagramSendFailed(DatagramToken(2UL), Unavailable)),
    Ok([]),
  )
  assert_eq(
    driver.pop_notice(),
    Some(
      Datagram(DatagramLocalWriteFailedNotice(DatagramToken(1UL), Unavailable)),
    ),
  )
  assert_eq(
    driver.pop_notice(),
    Some(
      Datagram(DatagramLocalWriteFailedNotice(DatagramToken(2UL), Unavailable)),
    ),
  )
  assert_eq(driver.pop_notice(), None)
  assert_eq(
    session.receive(DatagramSendFailed(DatagramToken(3UL), Unavailable)),
    Ok([]),
  )
  assert_eq(
    session.receive(DatagramSendFailed(DatagramToken(4UL), Unavailable)),
    Ok([]),
  )
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(3UL), Unavailable)),
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(4UL), Unavailable)),
  ])
  assert_eq(driver.take_notices(), [])

  let opened_session = driver_ready_session()
  let (_, first) = opened_session
    .subscribe_track({ namespace_fields: [b"demo"], name: b"first", })
    .unwrap()
  let (_, second) = opened_session
    .subscribe_track({ namespace_fields: [b"demo"], name: b"second", })
    .unwrap()
  let opened_transport = FakeTransport::new()
  opened_transport.sync_opens = true
  let opened_driver = SessionDriver::new(
    opened_transport,
    opened_session,
    driver_config(8, 8, 8),
  )
  assert_eq(opened_driver.dispatch(first + second), Accepted)
  assert_eq(
    opened_driver.pop_opened_stream(),
    Some((Request(RequestId(0UL)), 101L)),
  )
  assert_eq(opened_driver.take_opened_streams(), [
    (Request(RequestId(2UL)), 102L),
  ])
  assert_eq(opened_driver.pop_opened_stream(), None)
}

///|
test "driver update handler fires when direct dispatch adds and removes a timed action" {
  let transport = FakeTransport::new()
  transport.send_acceptance = Retry
  let driver = SessionDriver::new(
    transport,
    driver_session(),
    driver_config(8, 8, 8),
  )
  let updates = Ref(0)
  driver.set_update_handler(fn() { updates.val = updates.val + 1 })
  assert_eq(
    driver.dispatch([SendObjectChunk(StreamId(4L), b"body", 20UL)]),
    Accepted,
  )
  assert_eq(updates.val, 1)
  assert_eq(driver.pending_action_count(), 1)
  transport.send_acceptance = Accepted
  driver.pump()
  assert_eq(driver.pending_action_count(), 0)
  assert_eq(updates.val, 2)
}

///|
test "driver update handler fires when a queued timed action expires" {
  let transport = FakeTransport::new()
  transport.send_acceptance = Retry
  let driver = SessionDriver::new(
    transport,
    driver_session(),
    driver_config(8, 8, 8),
  )
  let now = Ref(10UL)
  driver.set_clock(fn() { now.val })
  let updates = Ref(0)
  driver.set_update_handler(fn() { updates.val = updates.val + 1 })
  assert_eq(
    driver.dispatch([SendObjectChunk(StreamId(4L), b"body", 20UL)]),
    Accepted,
  )
  assert_eq(updates.val, 1)
  now.val = 20UL
  driver.tick()
  assert_eq(driver.pending_action_count(), 0)
  assert_eq(updates.val, 2)
}

///|
test "driver update handler fires when take_notices overflows while draining" {
  let transport = FakeTransport::new()
  let session = driver_ready_session()
  let driver = SessionDriver::new(transport, session, {
    ..driver_config(8, 8, 8),
    max_pending_notices: 1,
  })
  let updates = Ref(0)
  driver.set_update_handler(fn() { updates.val = updates.val + 1 })
  assert_eq(
    session.receive(DatagramSendFailed(DatagramToken(1UL), Unavailable)),
    Ok([]),
  )
  assert_eq(
    session.receive(DatagramSendFailed(DatagramToken(2UL), Unavailable)),
    Ok([]),
  )
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(1UL), Unavailable)),
  ])
  assert_true(driver.failed())
  assert_eq(driver.failure(), Some(PendingOverflow))
  assert_eq(updates.val, 1)
}

///|
test "driver notice size counts variable-length payloads across notice kinds" {
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let parameters : Array[@protocol.MessageParameter] = [
    { kind: 0x03UL, value: Data(b"abc"), },
    { kind: 0x20UL, value: NamespacePrefix({ fields: [b"xy", b"z"], }), },
    {
      kind: 0x23UL,
      value: FillParameters([{ kind: 0x03UL, value: Data(b"defg"), }]),
    },
  ]
  assert_eq(
    notice_size_bytes(
      Publish(
        PublishDoneNotice(RequestId(0UL), {
          code: 0UL,
          stream_count: 0UL,
          reason: b"12345",
        }),
      ),
    ),
    5L,
  )
  assert_eq(
    notice_size_bytes(
      Fetch(
        PeerFetchRequestedNotice(
          @session.InboundRequest::new(RequestId(1UL), StreamId(20)),
          track,
          { group: 0UL, object: 0UL, },
          { group: 1UL, object: 0UL, },
          parameters,
        ),
      ),
    ),
    19L,
  )
  assert_eq(
    notice_size_bytes(
      Publish(
        LocalPublishAcceptedNotice(RequestId(0UL), track, TrackAlias(1UL)),
      ),
    ),
    9L,
  )
  assert_eq(
    notice_size_bytes(
      Publish(
        PeerPublicationRequestedNotice(
          @session.InboundRequest::new(RequestId(1UL), StreamId(20)),
          track,
          [{ kind: 0x03UL, value: Data(b"ab"), }],
          b"prop",
        ),
      ),
    ),
    15L,
  )
  assert_eq(
    notice_size_bytes(
      Publish(
        LocalPublishRejectedNotice(RequestId(0UL), {
          code: 1UL,
          retry_interval: 0UL,
          reason: b"no",
          redirect: b"here",
        }),
      ),
    ),
    6L,
  )
  assert_eq(
    notice_size_bytes(
      TrackStatus(
        LocalTrackStatusReceivedNotice(RequestId(0UL), {
          parameters: [{ kind: 0x09UL, value: Data(b"ok"), }],
          properties: b"p",
        }),
      ),
    ),
    3L,
  )
  assert_eq(
    notice_size_bytes(
      Fetch(
        LocalFetchResponseAcceptedNotice(RequestId(0UL), StreamId(20), {
          end_of_track: 0,
          end_location: { group: 0UL, object: 0UL, },
          parameters: [{ kind: 0x09UL, value: Data(b"x"), }],
          track_properties: b"tp",
        }),
      ),
    ),
    3L,
  )
  assert_eq(
    notice_size_bytes(
      Publish(
        PublishStateNotifyReceivedNotice(RequestId(0UL), {
          parameters: [{ kind: 0x09UL, value: Data(b"notify"), }],
        }),
      ),
    ),
    6L,
  )
  assert_eq(
    notice_size_bytes(
      Control(
        ControlMessageReceivedNotice(
          PublishSkipped({
            track_namespace_suffix: { fields: [b"a"], },
            track_name: b"bc",
          }),
        ),
      ),
    ),
    3L,
  )
  assert_eq(
    notice_size_bytes(
      Control(
        ControlMessageReceivedNotice(
          GoAway({ uri: b"abcde", timeout_ms: 0UL, }),
        ),
      ),
    ),
    5L,
  )
  assert_eq(
    notice_size_bytes(
      Control(
        HandshakeCompleteNotice({
          options: [{ kind: 3UL, value: Data(b"token"), }],
        }),
      ),
    ),
    5L,
  )
  assert_eq(
    notice_size_bytes(
      Namespace(
        PeerNamespaceSubscriptionRequestedNotice(
          @session.InboundRequest::new(RequestId(1UL), StreamId(20)),
          { fields: [b"demo", b"x"], },
        ),
      ),
    ),
    5L,
  )
  assert_eq(
    notice_size_bytes(Lifecycle(SessionEndedNotice(Local(0UL, b"bye")))),
    3L,
  )
}

///|
test "driver notice byte accounting overflows on PublishDone reason" {
  let transport = FakeTransport::new()
  let session = driver_timed_publisher()
  let driver = SessionDriver::new(transport, session, {
    ..driver_config(8, 8, 8),
    max_pending_notice_bytes: 4L,
  })
  let updates = Ref(0)
  driver.set_update_handler(fn() { updates.val = updates.val + 1 })
  let actions = session.publish_done(StreamId(40L), 0UL, b"12345").unwrap()
  assert_eq(driver.dispatch(actions), DriverFailed)
  assert_true(driver.failed())
  assert_eq(driver.failure(), Some(PendingOverflow))
  assert_eq(updates.val, 1)
  assert_eq(driver.take_notices(), [])
}

///|
test "driver notice byte accounting overflows on PeerFetchRequested parameters" {
  let transport = FakeTransport::new()
  let session = driver_ready_session()
  let driver = SessionDriver::new(transport, session, {
    ..driver_config(8, 8, 8),
    max_pending_notice_bytes: 4L,
  })
  let updates = Ref(0)
  driver.set_update_handler(fn() { updates.val = updates.val + 1 })
  let notice : @session.SessionNotice = Fetch(
    PeerFetchRequestedNotice(
      @session.InboundRequest::new(RequestId(1UL), StreamId(20)),
      { namespace_fields: [b"demo"], name: b"video", },
      { group: 0UL, object: 0UL, },
      { group: 1UL, object: 0UL, },
      [
        { kind: 0x03UL, value: Data(b"12345"), },
        { kind: 0x20UL, value: NamespacePrefix({ fields: [b"ns"], }), },
      ],
    ),
  )
  driver.append_notices([notice])
  assert_true(driver.failed())
  assert_eq(driver.failure(), Some(PendingOverflow))
  assert_eq(updates.val, 0)
  driver.pump()
  assert_eq(updates.val, 1)
  assert_eq(driver.take_notices(), [])
}

///|
test "driver update handler fires when an expired GOAWAY clears the session deadline" {
  let transport = FakeTransport::new()
  transport.send_acceptance = Retry
  let session = driver_ready_session()
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  let now = Ref(100UL)
  driver.set_clock(fn() { now.val })
  let updates = Ref(0)
  driver.set_update_handler(fn() { updates.val = updates.val + 1 })
  assert_true(driver.operations().send_goaway(5UL) is Ok(_))
  assert_eq(driver.next_deadline_ms(), Some(105UL))
  assert_eq(updates.val, 1)
  now.val = 110UL
  driver.tick()
  assert_eq(driver.next_deadline_ms(), None)
  assert_eq(updates.val, 2)
}

///|
test "driver deadline cache handles duplicate removals and session fallback" {
  let transport = FakeTransport::new()
  transport.send_acceptance = Retry
  let session = driver_ready_session()
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  driver.set_now_ms(100UL)
  let ops = driver.operations()
  assert_eq(ops.send_goaway(100UL), Ok(()))
  assert_eq(driver.next_deadline_ms(), Some(200UL))
  assert_eq(
    driver.dispatch([
      SendObjectChunk(StreamId(4L), b"a", 150UL),
      SendObjectChunk(StreamId(5L), b"b", 150UL),
      SendObjectChunk(StreamId(6L), b"c", 180UL),
    ]),
    Accepted,
  )
  assert_eq(driver.next_deadline_ms(), Some(150UL))
  assert_eq(driver.dispatch([AbortSend(StreamId(4L), 1UL)]), Accepted)
  assert_eq(driver.next_deadline_ms(), Some(150UL))
  assert_eq(driver.dispatch([AbortSend(StreamId(5L), 1UL)]), Accepted)
  assert_eq(driver.next_deadline_ms(), Some(180UL))
  transport.send_acceptance = Accepted
  driver.pump()
  assert_eq(driver.pending_action_count(), 0)
  assert_eq(driver.next_deadline_ms(), Some(200UL))
}

///|
test "driver deadline cache drops expired pending actions" {
  let transport = FakeTransport::new()
  transport.send_acceptance = Retry
  transport.datagram_acceptance = Retry
  let driver = SessionDriver::new(
    transport,
    driver_session(),
    driver_config(8, 8, 8),
  )
  let now = Ref(10UL)
  driver.set_clock(fn() { now.val })
  assert_eq(
    driver.dispatch([
      SendObjectChunk(StreamId(4L), b"a", 20UL),
      SendObjectDatagram(DatagramToken(1UL), b"d", 30UL),
    ]),
    Accepted,
  )
  assert_eq(driver.next_deadline_ms(), Some(20UL))
  now.val = 20UL
  driver.attempt_pending()
  assert_eq(driver.events.to_array(), [
    ActionDeadlineExpired(StreamSend(StreamId(4L))),
  ])
  assert_eq(driver.pending_action_count(), 1)
  assert_eq(driver.next_deadline_ms(), Some(30UL))
  driver.events.clear()
  now.val = 30UL
  driver.attempt_pending()
  assert_eq(driver.pending_action_count(), 0)
  assert_eq(driver.next_deadline_ms(), None)
}

///|
test "driver deadline cache persists across send chunks" {
  let transport = FakeTransport::new()
  let driver = SessionDriver::new(transport, driver_session(), {
    ..driver_config(8, 8, 8),
    max_send_chunk_bytes: 3,
  })
  assert_eq(
    driver.dispatch([SendObjectChunk(StreamId(4L), b"1234567", 100UL)]),
    Accepted,
  )
  assert_eq(driver.pending_action_count(), 1)
  assert_eq(driver.next_deadline_ms(), Some(100UL))
  transport.complete_send(StreamId(4L), Written)
  assert_eq(driver.pending_action_count(), 1)
  assert_eq(driver.next_deadline_ms(), Some(100UL))
  transport.complete_send(StreamId(4L), Written)
  assert_eq(driver.pending_action_count(), 0)
  assert_eq(driver.next_deadline_ms(), None)
}

///|
test "driver pending accounting stays exact after abort filtering" {
  let transport = FakeTransport::new()
  transport.send_acceptance = Retry
  let driver = SessionDriver::new(
    transport,
    driver_session(),
    driver_config(8, 8, 8),
  )
  driver.set_now_ms(0UL)
  assert_eq(
    driver.dispatch([
      SendChunk(StreamId(4L), b"aa"),
      SendObjectChunk(StreamId(5L), b"bbb", 50UL),
      SendChunk(StreamId(4L), b"cc"),
      AbortSend(StreamId(4L), 7UL),
      SendChunk(StreamId(6L), b"dddd"),
    ]),
    Accepted,
  )
  assert_eq(transport.aborts, [(4L, 7UL)])
  assert_eq(driver.pending_action_count(), 2)
  assert_eq(driver.pending_accounted_count, 2L)
  assert_eq(driver.pending_accounted_bytes, 7L)
  assert_eq(driver.next_deadline_ms(), Some(50UL))
  transport.send_acceptance = Accepted
  driver.pump()
  assert_eq(driver.pending_action_count(), 0)
  assert_eq(driver.pending_accounted_count, 0L)
  assert_eq(driver.pending_accounted_bytes, 0L)
  assert_eq(driver.next_deadline_ms(), None)
  assert_eq(transport.sends.length(), 4)
  assert_eq(transport.sends[2].0, 5L)
  assert_eq(transport.sends[3].0, 6L)
}

///|
test "driver pop_notice releases stored notice bytes" {
  let transport = FakeTransport::new()
  let session = driver_ready_session()
  let driver = SessionDriver::new(transport, session, {
    ..driver_config(8, 8, 8),
    max_pending_notice_bytes: 5L,
  })
  let notice : @session.SessionNotice = Control(
    ControlMessageReceivedNotice(GoAway({ uri: b"abcde", timeout_ms: 0UL, })),
  )
  driver.append_notices([notice])
  assert_eq(driver.notice_bytes, 5L)
  assert_eq(driver.pop_notice(), Some(notice))
  assert_eq(driver.notice_bytes, 0L)
  driver.append_notices([notice])
  assert_eq(driver.take_notices(), [notice])
  assert_eq(driver.notice_bytes, 0L)
}
