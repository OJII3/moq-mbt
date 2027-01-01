///|
priv struct FakeTransport {
  mut open_acceptance : TransportAcceptance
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
  let _ = driver.dispatch_actions([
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
  let _ = driver.dispatch_actions([
    SendChunk(StreamId(4L), b"first"),
    SendChunk(StreamId(4L), b"second"),
  ])
  assert_eq(transport.sends.length(), 1)
  assert_eq(driver.pending_action_count(), 2)
  let _ = driver.dispatch_actions([SendChunk(StreamId(5L), b"other")])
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
  let _ = driver.dispatch_actions([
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
  let _ = driver.dispatch_actions([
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
    driver.dispatch_actions([
      SendChunk(StreamId(4L), b"first"),
      SendChunk(StreamId(5L), b"second"),
    ]),
    Accepted,
  )
  assert_eq(transport.sends, [(4L, b"first", false)])
  assert_eq(driver.pending_action_count(), 1)
  transport.abandon_sends_on_abort = true
  assert_eq(driver.dispatch_actions([AbortSend(StreamId(4L), 2UL)]), Accepted)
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
    driver.dispatch_actions([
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
  let _ = driver.dispatch_actions(session.start_effects().unwrap().actions())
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
  let _ = driver.dispatch_actions(session.start_effects().unwrap().actions())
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
  let _ = driver.dispatch_actions([SendChunk(StreamId(4L), b"payload")])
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
  ignore(driver.receive(TransportFailed(Backend(-12L))))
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
    .subscribe_track_effects({ namespace_fields: [b"demo"], name: b"first", })
    .unwrap()
  let first = first.actions()
  let (_, second) = session
    .subscribe_track_effects({ namespace_fields: [b"demo"], name: b"second", })
    .unwrap()
  let second = second.actions()
  let transport = FakeTransport::new()
  transport.sync_opens = true
  let driver = SessionDriver::new(transport, session, driver_config(1, 8, 8))
  assert_eq(driver.dispatch_actions(first + second), Accepted)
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
  let _ = driver.dispatch_actions([SendChunk(StreamId(4L), b"payload")])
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
  let _ = driver.dispatch_actions([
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
  let _ = driver.dispatch_actions([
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
  let _ = driver.dispatch_actions([SendDatagram(DatagramToken(7UL), b"payload")])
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
  let _ = driver.dispatch_actions([SendDatagram(DatagramToken(8UL), b"payload")])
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
  let _ = driver.dispatch_actions([SendChunk(StreamId(4L), b"payload")])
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
    driver.dispatch_actions([
      SendChunk(StreamId(4L), b""),
      SendChunk(StreamId(5L), b""),
    ]),
    Accepted,
  )
  assert_eq(driver.pending_action_count(), 2)
  assert_eq(driver.dispatch_actions([SendChunk(StreamId(6L), b"")]), QueueFull)
  assert_eq(
    driver.dispatch_actions([
      SendChunk(StreamId(7L), b""),
      SendChunk(StreamId(8L), b""),
      SendChunk(StreamId(9L), b""),
    ]),
    TooLarge,
  )
  transport.send_acceptance = Accepted
  driver.pump()
  assert_eq(driver.pending_action_count(), 0)
  assert_eq(driver.dispatch_actions([SendChunk(StreamId(6L), b"")]), Accepted)
}

///|
test "driver clamps non-positive chunk limits to one byte and sends empty fin" {
  let transport = FakeTransport::new()
  transport.sync_sends = true
  let driver = SessionDriver::new(transport, driver_session(), {
    ..driver_config(8, 8, 8),
    max_send_chunk_bytes: 0,
  })
  assert_eq(driver.dispatch_actions([SendFin(StreamId(4L), b"ab")]), Accepted)
  assert_eq(transport.sends, [(4L, b"a", false), (4L, b"b", true)])
  assert_eq(driver.dispatch_actions([SendFin(StreamId(5L), b"")]), Accepted)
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
  assert_eq(
    driver.dispatch_actions([SendChunk(StreamId(4L), b"1234")]),
    Accepted,
  )
  assert_eq(driver.dispatch_actions([SendChunk(StreamId(5L), b"x")]), QueueFull)
  assert_eq(
    driver.dispatch_actions([SendChunk(StreamId(5L), b"12345")]),
    TooLarge,
  )
  assert_eq(driver.pending_action_count(), 1)
  assert_eq(driver.dispatch_actions([AbortSend(StreamId(4L), 2UL)]), Accepted)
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
  assert_eq(
    driver.dispatch_actions([SendFin(StreamId(4L), b"1234567")]),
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
  assert_eq(
    driver.dispatch_actions([SendFin(StreamId(4L), b"1234567")]),
    Accepted,
  )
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
    driver.dispatch_actions([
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
    driver.dispatch_actions([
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
    driver.dispatch_actions([SendObjectChunk(StreamId(4L), b"body", 20UL)]),
    Accepted,
  )
  assert_eq(transport.sends.length(), 1)
  driver.set_clock(fn() { 19UL })
  ignore(driver.advance_session_clock())
  driver.attempt_pending()
  assert_eq(driver.events.to_array(), [])
  assert_eq(driver.pending_action_count(), 1)
  driver.set_clock(fn() { 20UL })
  ignore(driver.advance_session_clock())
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
    driver.dispatch_actions([
      SendObjectDatagram(DatagramToken(7UL), b"body", 20UL),
    ]),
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
    driver.dispatch_actions([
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
  assert_eq(
    driver.dispatch_actions([SendChunk(StreamId(4L), b"queued")]),
    Accepted,
  )
  transport.send_acceptance = Accepted
  assert_eq(
    driver.dispatch_actions([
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
  ignore(driver.receive(StreamOpened(Control, StreamId(4L))))
  assert_true(driver.failed())
  assert_eq(driver.failure(), Some(SessionError(UnexpectedMessage)))
  assert_eq(transport.closes, [(1UL, b"session error")])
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
  assert_eq(
    driver.dispatch_actions([SendChunk(StreamId(4L), b"queued")]),
    Accepted,
  )
  transport.send_acceptance = Accepted
  ignore(driver.receive(TransportFailed(Backend(-10L))))
  assert_eq(transport.sends.length(), 1)
  assert_true(driver.failed())
  assert_eq(driver.pending_action_count(), 0)
}

///|
fn driver_ready_session_with_config(
  config : @session.SessionConfig,
) -> @session.Session {
  let session = @session.Session::new(
    Client,
    Draft22,
    { options: [], },
    config~,
  ).unwrap()
  session.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  ignore(
    session.receive_effects(
      DatagramSendCapabilityChanged(enabled=true, max_length=65535),
    ),
  )
  ignore(session.start_effects().unwrap().actions())
  ignore(session.receive_effects(StreamOpened(Control, StreamId(10))))
  ignore(
    session.receive_effects(InboundStreamStarted(StreamId(11), Unidirectional)),
  )
  ignore(session.receive_effects(StreamData(StreamId(11), b"\xaf\x00\x00\x00")))
  ignore(session.receive_effects(SendCompleted(StreamId(10), Sent)))
  session
}

///|
fn driver_ready_session() -> @session.Session {
  driver_ready_session_with_config(@session.SessionConfig::default())
}

///|
fn driver_timed_publisher_with_config(
  config : @session.SessionConfig,
) -> @session.Session {
  let session = driver_ready_session_with_config(config)
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  ignore(session.publish_track_effects(track, TrackAlias(1UL)).unwrap())
  ignore(session.receive_effects(StreamOpened(Request(0UL), StreamId(20))))
  ignore(session.receive_effects(StreamData(StreamId(20), b"\x07\x00\x01\x00")))
  ignore(
    session.receive_effects(InboundStreamStarted(StreamId(40), Bidirectional)),
  )
  ignore(
    session.receive_effects(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe({
          request_id: 1UL,
          track,
          parameters: [
            ObjectDeliveryTimeout(10UL),
            SubgroupDeliveryTimeout(20UL),
          ],
        }).unwrap(),
      ),
    ),
  )
  ignore(
    session
    .accept_subscription_effects(@session.InboundRequest::new(1UL, 40))
    .unwrap(),
  )
  session
}

///|
fn driver_timed_publisher() -> @session.Session {
  driver_timed_publisher_with_config(@session.SessionConfig::default())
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
test "driver set_now_ms replaces an installed clock source and clamps rewinds" {
  let transport = FakeTransport::new()
  let session = driver_ready_session()
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  let source = Ref(500UL)
  driver.set_clock(fn() { source.val })
  driver.tick()
  assert_eq(driver.current_time(), 500UL)
  driver.set_now_ms(100UL)
  assert_eq(driver.current_time(), 500UL)
  source.val = 900UL
  driver.set_now_ms(600UL)
  assert_eq(driver.current_time(), 600UL)
  driver.tick()
  assert_eq(driver.current_time(), 600UL)
  driver.set_now_ms(700UL)
  assert_eq(driver.current_time(), 700UL)
}

///|
test "driver set_clock clamps source observations against effective time" {
  let transport = FakeTransport::new()
  let session = driver_ready_session()
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  driver.set_now_ms(100UL)
  driver.set_clock(fn() { 50UL })
  assert_eq(driver.current_time(), 100UL)
  let now = Ref(50UL)
  driver.set_clock(fn() { now.val })
  assert_eq(driver.current_time(), 100UL)
  now.val = 120UL
  driver.tick()
  assert_eq(driver.current_time(), 120UL)
}

///|
test "driver queue deadlines use the same clamped monotonic time as the session" {
  let transport = FakeTransport::new()
  transport.send_acceptance = Retry
  let driver = SessionDriver::new(
    transport,
    driver_session(),
    driver_config(1, 1, 1),
  )
  driver.set_now_ms(100UL)
  assert_eq(
    driver.dispatch_actions([SendObjectChunk(StreamId(4L), b"body", 200UL)]),
    Accepted,
  )
  driver.set_now_ms(150UL)
  driver.set_now_ms(50UL)
  assert_eq(driver.current_time(), 150UL)
  driver.attempt_pending()
  assert_eq(driver.pending_action_count(), 1)
  assert_eq(driver.events.to_array(), [])
  driver.set_now_ms(200UL)
  driver.attempt_pending()
  assert_eq(driver.pending_action_count(), 0)
  assert_eq(driver.events.to_array(), [
    ActionDeadlineExpired(StreamSend(StreamId(4L))),
  ])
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
  assert_true(driver.advance_session_clock() is NoExpiry)
  assert_eq(driver.last_clock_ms, Some(10UL))
  now.val = 9UL
  assert_true(driver.advance_session_clock() is NoExpiry)
  assert_eq(driver.last_clock_ms, Some(10UL))
  now.val = 10UL
  assert_true(driver.advance_session_clock() is NoExpiry)
  assert_eq(driver.last_clock_ms, Some(10UL))
  now.val = 11UL
  assert_true(driver.advance_session_clock() is NoExpiry)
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
  assert_eq(ops.send_goaway({ uri: b"", timeout_ms: 10UL, }), Ok(()))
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
test "driver expires a sent request GOAWAY deadline with GOING_AWAY" {
  let session = driver_ready_session()
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let (request_id, _) = session.subscribe_track_effects(track).unwrap()
  let transport = FakeTransport::new()
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  driver.set_now_ms(100UL)
  assert_eq(
    driver.receive(StreamOpened(Request(request_id), StreamId(30))),
    Accepted,
  )
  ignore(driver.take_notices())
  let ops = driver.operations()
  let message = @protocol.GoAwayMessage::{ uri: b"", timeout_ms: 10UL, }
  assert_eq(ops.send_request_goaway(StreamId(30), message), Ok(()))
  assert_eq(driver.next_deadline_ms(), Some(110UL))
  driver.set_now_ms(109UL)
  driver.tick()
  assert_eq(transport.aborts, [])
  driver.set_now_ms(110UL)
  driver.tick()
  assert_eq(transport.aborts, [(30L, 4UL)])
  assert_eq(driver.take_notices(), [
    Subscribe(LocalSubscriptionEndedNotice(request_id, StreamId(30), track)),
  ])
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
    driver.dispatch_actions([SendObjectChunk(StreamId(4L), b"body", 20UL)]),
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
  assert_eq(
    driver.dispatch_actions([SendChunk(StreamId(6L), b"fill")]),
    Accepted,
  )
  assert_eq(updates.val, 0)
  assert_eq(driver.pending_action_count(), 1)
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let effects = session
    .receive_effects(InboundStreamStarted(StreamId(42), Bidirectional))
    .unwrap()
  assert_eq(effects.actions(), [])
  let effects = session
    .receive_effects(
      StreamData(
        StreamId(42),
        @protocol.encode_subscribe({ request_id: 3UL, track, parameters: [], }).unwrap(),
      ),
    )
    .unwrap()
  assert_eq(effects.actions(), [])
  let effects = session
    .accept_subscription_effects(@session.InboundRequest::new(3UL, 42))
    .unwrap()
  route_session_notices(driver, effects)
  assert_eq(driver.dispatch_actions(effects.actions()), QueueFull)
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
  assert_eq(driver.dispatch_actions(effects.actions()), Accepted)
  assert_eq(driver.take_notices(), [])
  assert_eq(updates.val, 1)
  assert_eq(transport.sends.length(), 3)
  assert_eq(transport.sends[2].0, 42L)
}

///|
test "driver accepts a timed peer GOAWAY before the clock and arms its deadline on tick" {
  let session = driver_ready_session()
  let prefix = @protocol.TrackNamespace::{ fields: [b"example"], }
  let (request_id, _) = session.subscribe_namespace_effects(prefix).unwrap()
  let transport = FakeTransport::new()
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  assert_eq(
    driver.receive(StreamOpened(Request(request_id), StreamId(30))),
    Accepted,
  )
  ignore(driver.take_notices())
  let ok = @protocol.encode_request_ok(
    { parameters: [], properties: b"", },
    Namespace,
  ).unwrap()
  assert_eq(driver.receive(StreamData(StreamId(30), ok)), Accepted)
  ignore(driver.take_notices())
  let namespace_frame = @protocol.encode_namespace({
    track_namespace: { fields: [b"a"], },
  }).unwrap()
  let goaway = @protocol.encode_goaway({ uri: b"", timeout_ms: 5UL, }).unwrap()
  let chunk = namespace_frame + goaway
  assert_eq(driver.receive(StreamData(StreamId(30), chunk)), Accepted)
  assert_false(driver.failed())
  assert_eq(driver.take_notices(), [
    Namespace(
      LocalNamespaceDiscoveredNotice(request_id, { fields: [b"example", b"a"], }),
    ),
    Lifecycle(RequestGoAwayReceivedNotice(request_id, StreamId(30), b"", 5UL)),
  ])
  assert_eq(driver.next_deadline_ms(), None)
  let now = Ref(100UL)
  driver.set_clock(fn() { now.val })
  driver.tick()
  assert_false(driver.failed())
  assert_eq(driver.next_deadline_ms(), Some(105UL))
}

///|
test "driver next_deadline_ms includes deadlines staged in deferred actions" {
  let transport = FakeTransport::new()
  transport.send_acceptance = Retry
  let driver = SessionDriver::new(transport, driver_ready_session(), {
    ..driver_config(8, 8, 8),
    max_pending_actions: 1,
  })
  driver.set_now_ms(100UL)
  assert_eq(
    driver.dispatch_actions([SendChunk(StreamId(4L), b"fill")]),
    Accepted,
  )
  driver.route_session_actions([SendObjectChunk(StreamId(5L), b"body", 150UL)])
  assert_eq(driver.deferred_actions.length(), 1)
  assert_eq(driver.next_deadline_ms(), Some(150UL))
  driver.set_now_ms(150UL)
  driver.tick()
  assert_eq(driver.deferred_actions.length(), 0)
  assert_eq(driver.next_deadline_ms(), None)
}

///|
test "driver deferred staging overflow is terminal" {
  let transport = FakeTransport::new()
  transport.send_acceptance = Retry
  let driver = SessionDriver::new(transport, driver_ready_session(), {
    ..driver_config(8, 8, 8),
    max_pending_actions: 1,
    max_deferred_actions: 1,
  })
  assert_eq(
    driver.dispatch_actions([SendChunk(StreamId(4L), b"fill")]),
    Accepted,
  )
  driver.route_session_actions([
    SendChunk(StreamId(5L), b"a"),
    SendChunk(StreamId(6L), b"b"),
  ])
  assert_true(driver.failed())
  assert_eq(driver.failure(), Some(PendingOverflow))
  assert_eq(transport.closes, [(1UL, b"driver pending queue overflow")])
}

///|
test "driver treats zero or negative deferred limits as disabled staging" {
  let limits : Array[(Int32, Int64)] = [(0, 0L), (-1, -1L)]
  for (max_actions, max_bytes) in limits {
    let transport = FakeTransport::new()
    transport.send_acceptance = Retry
    let driver = SessionDriver::new(transport, driver_ready_session(), {
      ..driver_config(8, 8, 8),
      max_pending_actions: 1,
      max_deferred_actions: max_actions,
      max_deferred_bytes: max_bytes,
    })
    assert_eq(
      driver.dispatch_actions([SendChunk(StreamId(4L), b"fill")]),
      Accepted,
    )
    driver.route_session_actions([SendChunk(StreamId(5L), b"a")])
    assert_true(driver.failed())
    assert_eq(driver.failure(), Some(PendingOverflow))
    assert_eq(transport.closes, [(1UL, b"driver pending queue overflow")])
  }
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
  let effects = session.receive_effects(PeerClosed(1UL)).unwrap()
  route_session_notices(driver, effects)
  assert_eq(effects.actions(), [])
  assert_eq(
    driver.dispatch_actions([SendChunk(StreamId(4L), b"12345")]),
    TooLarge,
  )
  assert_eq(updates.val, 1)
  assert_eq(driver.take_notices(), [Lifecycle(SessionEndedNotice(Peer(1UL)))])
  assert_eq(
    driver.dispatch_actions([SendChunk(StreamId(4L), b"12345")]),
    TooLarge,
  )
  assert_eq(updates.val, 1)
}

///|
test "driver update handler fires on failed event and dispatch boundaries" {
  let transport = FakeTransport::new()
  let session = driver_session()
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  let updates = Ref(0)
  driver.set_update_handler(fn() { updates.val = updates.val + 1 })
  ignore(driver.receive(StreamOpened(Control, StreamId(4L))))
  assert_true(driver.failed())
  assert_eq(updates.val, 1)

  let effects = session
    .receive_effects(DatagramSendFailed(DatagramToken(1UL), Unavailable))
    .unwrap()
  route_session_notices(driver, effects)
  assert_eq(effects.actions(), [])
  ignore(
    driver.receive(DatagramSendCapabilityChanged(enabled=false, max_length=0)),
  )
  assert_eq(updates.val, 2)
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(1UL), Unavailable)),
  ])

  let effects = session
    .receive_effects(DatagramSendFailed(DatagramToken(2UL), Closed))
    .unwrap()
  route_session_notices(driver, effects)
  assert_eq(effects.actions(), [])
  assert_eq(
    driver.dispatch_actions([SendChunk(StreamId(4L), b"x")]),
    DriverFailed,
  )
  assert_eq(updates.val, 3)
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(2UL), Closed)),
  ])

  let effects = session
    .receive_effects(DatagramSendFailed(DatagramToken(3UL), Internal))
    .unwrap()
  route_session_notices(driver, effects)
  assert_eq(effects.actions(), [])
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
  let effects = session
    .receive_effects(DatagramSendFailed(DatagramToken(4UL), Unavailable))
    .unwrap()
  route_session_notices(driver, effects)
  assert_eq(effects.actions(), [])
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
  assert_eq(ops.send_goaway({ uri: b"", timeout_ms: 100UL, }), Ok(()))
  assert_eq(driver.next_deadline_ms(), Some(200UL))
  assert_eq(
    driver.dispatch_actions([SendObjectChunk(StreamId(4L), b"body", 150UL)]),
    Accepted,
  )
  assert_eq(driver.next_deadline_ms(), Some(150UL))
  assert_eq(
    driver.dispatch_actions([
      SendObjectDatagram(DatagramToken(1UL), b"d", 130UL),
    ]),
    Accepted,
  )
  assert_eq(driver.next_deadline_ms(), Some(130UL))
  driver.set_now_ms(300UL)
  assert_eq(driver.next_deadline_ms(), Some(130UL))
  ignore(driver.receive(TransportFailed(Backend(-1L))))
  assert_eq(driver.next_deadline_ms(), None)
}

///|
test "driver notice count overflow reports backpressure without losing notices" {
  let transport = FakeTransport::new()
  let session = driver_ready_session()
  let driver = SessionDriver::new(transport, session, {
    ..driver_config(8, 8, 8),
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
  assert_false(driver.failed())
  assert_true(driver.backpressured())
  assert_eq(transport.closes, [])
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(1UL), Unavailable)),
  ])
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(2UL), Unavailable)),
  ])
  assert_eq(driver.take_notices(), [])
  assert_false(driver.backpressured())
}

///|
test "driver notice count overflow fails terminally in FailSession mode" {
  let transport = FakeTransport::new()
  let session = driver_ready_session()
  let driver = SessionDriver::new(transport, session, {
    ..driver_config(8, 8, 8),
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
  assert_true(driver.failed())
  assert_eq(driver.failure(), Some(PendingOverflow))
  assert_eq(transport.closes, [(1UL, b"driver pending queue overflow")])
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(1UL), Unavailable)),
  ])
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(2UL), Unavailable)),
  ])
}

///|
test "pending overflow in FailSession mode preserves notices without loss" {
  let transport = FakeTransport::new()
  let session = driver_ready_session()
  let driver = SessionDriver::new(transport, session, {
    ..driver_config(8, 8, 8),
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
  assert_true(driver.failed())
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(1UL), Unavailable)),
  ])
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(2UL), Unavailable)),
  ])
}

///|
test "driver notice byte overflow reports backpressure and preserves notices" {
  let transport = FakeTransport::new()
  let session = driver_timed_publisher()
  let driver = SessionDriver::new(transport, session, {
    ..driver_config(8, 8, 8),
    max_pending_notice_bytes: 15L,
  })
  let goaway = @protocol.encode_goaway({ uri: b"abcde", timeout_ms: 0UL, }).unwrap()
  assert_eq(driver.receive(StreamData(StreamId(11), goaway)), Backpressure)
  assert_false(driver.failed())
  assert_true(driver.backpressured())
  assert_eq(transport.closes, [])
  assert_eq(driver.take_notices(), [
    Control(
      ControlMessageReceivedNotice(GoAway({ uri: b"abcde", timeout_ms: 0UL, })),
    ),
  ])
  assert_eq(driver.take_notices(), [
    Control(ControlGoAwayReceivedNotice(b"abcde", 0UL)),
  ])
  assert_eq(driver.take_notices(), [])
  assert_false(driver.backpressured())
}

///|
test "driver opened stream overflow fails terminally and preserves admitted streams" {
  let transport = FakeTransport::new()
  let session = driver_session()
  let driver = SessionDriver::new(transport, session, {
    ..driver_config(8, 8, 8),
    max_pending_opened_streams: 1,
  })
  assert_eq(
    driver.dispatch_actions(session.start_effects().unwrap().actions()),
    Accepted,
  )
  assert_eq(transport.opens.length(), 1)
  transport.complete_open(Opened(StreamId(10L)))
  assert_eq(
    driver.dispatch_actions([OpenStream(Unidirectional, Control)]),
    Accepted,
  )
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
  let effects = session
    .receive_effects(DatagramSendFailed(DatagramToken(1UL), Unavailable))
    .unwrap()
  route_session_notices(driver, effects)
  assert_eq(effects.actions(), [])
  let effects = session
    .receive_effects(DatagramSendFailed(DatagramToken(2UL), Unavailable))
    .unwrap()
  route_session_notices(driver, effects)
  assert_eq(effects.actions(), [])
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
  let effects = session
    .receive_effects(DatagramSendFailed(DatagramToken(3UL), Unavailable))
    .unwrap()
  route_session_notices(driver, effects)
  assert_eq(effects.actions(), [])
  let effects = session
    .receive_effects(DatagramSendFailed(DatagramToken(4UL), Unavailable))
    .unwrap()
  route_session_notices(driver, effects)
  assert_eq(effects.actions(), [])
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(3UL), Unavailable)),
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(4UL), Unavailable)),
  ])
  assert_eq(driver.take_notices(), [])

  let opened_session = driver_ready_session()
  let (_, first) = opened_session
    .subscribe_track_effects({ namespace_fields: [b"demo"], name: b"first", })
    .unwrap()
  let first = first.actions()
  let (_, second) = opened_session
    .subscribe_track_effects({ namespace_fields: [b"demo"], name: b"second", })
    .unwrap()
  let second = second.actions()
  let opened_transport = FakeTransport::new()
  opened_transport.sync_opens = true
  let opened_driver = SessionDriver::new(
    opened_transport,
    opened_session,
    driver_config(8, 8, 8),
  )
  assert_eq(opened_driver.dispatch_actions(first + second), Accepted)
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
    driver.dispatch_actions([SendObjectChunk(StreamId(4L), b"body", 20UL)]),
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
    driver.dispatch_actions([SendObjectChunk(StreamId(4L), b"body", 20UL)]),
    Accepted,
  )
  assert_eq(updates.val, 1)
  now.val = 20UL
  driver.tick()
  assert_eq(driver.pending_action_count(), 0)
  assert_eq(updates.val, 2)
}

///|
test "driver take_notices drains backpressured session notices without loss" {
  let transport = FakeTransport::new()
  let session = driver_ready_session()
  let driver = SessionDriver::new(transport, session, {
    ..driver_config(8, 8, 8),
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
  assert_true(driver.input_backpressured())
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(1UL), Unavailable)),
  ])
  assert_false(driver.input_backpressured())
  assert_false(driver.failed())
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(2UL), Unavailable)),
  ])
  assert_false(driver.backpressured())
}

///|
test "driver notice size matches protocol measurements across notice kinds" {
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let parameters : Array[@protocol.MessageParameter] = [
    AuthorizationToken(UseValue(7, b"abc")),
    SubscriberPriority(3),
    LocationFilter(NextObject),
  ]
  let track_bytes = track.encoded_size().unwrap().to_int64()
  let parameters_bytes = @protocol.parameters_encoded_size(parameters)
    .unwrap()
    .to_int64()
  let publish_done = @protocol.PublishDoneMessage::{
    code: 0UL,
    stream_count: 0UL,
    reason: b"12345",
  }
  assert_eq(
    notice_size_bytes(Publish(PublishDoneNotice(RequestId(0UL), publish_done))),
    publish_done.encoded_size().unwrap().to_int64(),
  )
  assert_eq(
    notice_size_bytes(
      Fetch(
        PeerFetchRequestedNotice(
          @session.InboundRequest::new(RequestId(1UL), StreamId(20)),
          track,
          Resolved({ group: 0UL, object: 0UL, }, { group: 1UL, object: 0UL, }),
          parameters,
        ),
      ),
    ),
    track_bytes + parameters_bytes,
  )
  assert_eq(
    notice_size_bytes(
      Publish(
        LocalPublishAcceptedNotice(RequestId(0UL), track, TrackAlias(1UL)),
      ),
    ),
    track_bytes,
  )
  let publish_parameters : Array[@protocol.MessageParameter] = [
    AuthorizationToken(UseValue(7, b"ab")),
  ]
  assert_eq(
    notice_size_bytes(
      Publish(
        PeerPublicationRequestedNotice(
          @session.InboundRequest::new(RequestId(1UL), StreamId(20)),
          track,
          publish_parameters,
          b"\x02\x2a",
        ),
      ),
    ),
    track_bytes +
    @protocol.parameters_encoded_size(publish_parameters).unwrap().to_int64() +
    2L,
  )
  let error = @protocol.RequestErrorMessage::{
    code: 0x34UL,
    retry_interval: 0UL,
    reason: b"no",
    redirect: b"here",
  }
  assert_eq(
    notice_size_bytes(
      Publish(LocalPublishRejectedNotice(RequestId(0UL), error)),
    ),
    error.encoded_size().unwrap().to_int64(),
  )
  let status_ok = @protocol.RequestOkMessage::{
    parameters: [LargestObject(1UL, 2UL)],
    properties: b"\x02\x2a",
  }
  assert_eq(
    notice_size_bytes(
      TrackStatus(LocalTrackStatusReceivedNotice(RequestId(0UL), status_ok)),
    ),
    status_ok.encoded_size(TrackStatus).unwrap().to_int64(),
  )
  let fetch_ok = @protocol.FetchOkMessage::{
    end_of_track: 0,
    end_location: { group: 130UL, object: 0UL, },
    parameters: [],
    track_properties: b"\x02\x2a",
  }
  assert_eq(
    notice_size_bytes(
      Fetch(
        LocalFetchResponseAcceptedNotice(RequestId(0UL), StreamId(20), fetch_ok),
      ),
    ),
    fetch_ok.encoded_size().unwrap().to_int64(),
  )
  let notify = @protocol.PublishStateNotifyMessage::{
    parameters: [LargestObject(1UL, 2UL)],
  }
  assert_eq(
    notice_size_bytes(
      Publish(PublishStateNotifyReceivedNotice(RequestId(0UL), notify)),
    ),
    @protocol.ControlMessage::PublishStateNotify(notify)
    .encoded_size(AnyStream)
    .unwrap()
    .to_int64(),
  )
  let skipped = @protocol.PublishSkippedMessage::{
    track_namespace_suffix: { fields: [b"a"], },
    track_name: b"bc",
  }
  assert_eq(
    notice_size_bytes(
      Control(ControlMessageReceivedNotice(PublishSkipped(skipped))),
    ),
    @protocol.ControlMessage::PublishSkipped(skipped)
    .encoded_size(AnyStream)
    .unwrap()
    .to_int64(),
  )
  let goaway = @protocol.GoAwayMessage::{ uri: b"abcde", timeout_ms: 0UL, }
  assert_eq(
    notice_size_bytes(Control(ControlMessageReceivedNotice(GoAway(goaway)))),
    @protocol.ControlMessage::GoAway(goaway)
    .encoded_size(AnyStream)
    .unwrap()
    .to_int64(),
  )
  let setup = @protocol.Setup::{
    options: [{ kind: 3UL, value: Data(b"\x03\x07t"), }],
  }
  assert_eq(
    notice_size_bytes(Control(HandshakeCompleteNotice(setup))),
    setup.encoded_size().unwrap().to_int64(),
  )
  let track_namespace = @protocol.TrackNamespace::{ fields: [b"demo", b"x"], }
  assert_eq(
    notice_size_bytes(
      Namespace(
        PeerNamespaceSubscriptionRequestedNotice(
          @session.InboundRequest::new(RequestId(1UL), StreamId(20)),
          track_namespace,
          [],
        ),
      ),
    ),
    track_namespace.encoded_size().unwrap().to_int64() +
    @protocol.parameters_encoded_size([]).unwrap().to_int64(),
  )
  let update_parameters : Array[@protocol.MessageParameter] = [
    AuthorizationToken(UseValue(7, b"u")),
    TrackNamespacePrefix(track_namespace),
  ]
  assert_eq(
    notice_size_bytes(
      Namespace(
        PeerNamespaceSubscriptionUpdateRequestedNotice(
          @session.InboundRequestUpdate::new(
            RequestId(1UL),
            RequestId(3UL),
            StreamId(20),
          ),
          track_namespace,
          update_parameters,
        ),
      ),
    ),
    @protocol.parameters_encoded_size(update_parameters).unwrap().to_int64(),
  )
  assert_eq(
    notice_size_bytes(
      SubscribeTracks(
        PeerSubscribeTracksUpdateRequestedNotice(
          @session.InboundRequestUpdate::new(
            RequestId(1UL),
            RequestId(3UL),
            StreamId(20),
          ),
          track_namespace,
          update_parameters,
        ),
      ),
    ),
    @protocol.parameters_encoded_size(update_parameters).unwrap().to_int64(),
  )
  assert_eq(
    notice_size_bytes(Lifecycle(SessionEndedNotice(Local(0UL, b"bye")))),
    3L,
  )
  let update_ok = @protocol.RequestOkMessage::{
    parameters: [Expires(5UL)],
    properties: b"",
  }
  assert_eq(
    notice_size_bytes(
      Subscribe(
        LocalSubscriptionUpdateAcceptedNotice(
          RequestId(0UL),
          RequestId(1UL),
          update_ok,
        ),
      ),
    ),
    update_ok.encoded_size(RequestUpdate).unwrap().to_int64(),
  )
  let accepted_parameters : Array[@protocol.MessageParameter] = [
    ObjectDeliveryTimeout(10UL),
  ]
  assert_eq(
    notice_size_bytes(
      Subscribe(
        PeerSubscriptionUpdateAcceptedNotice(
          @session.InboundRequestUpdate::new(
            RequestId(1UL),
            RequestId(2UL),
            StreamId(20),
          ),
          accepted_parameters,
        ),
      ),
    ),
    @protocol.parameters_encoded_size(accepted_parameters).unwrap().to_int64(),
  )
}

///|
test "driver delivers a PublishDone notice larger than the notice byte budget" {
  let transport = FakeTransport::new()
  let session = driver_timed_publisher()
  let driver = SessionDriver::new(transport, session, {
    ..driver_config(8, 8, 8),
    max_pending_notice_bytes: 4L,
  })
  let effects = session
    .publish_done_effects(StreamId(40L), 0UL, b"12345")
    .unwrap()
  route_session_notices(driver, effects)
  assert_eq(driver.dispatch_actions(effects.actions()), Accepted)
  assert_false(driver.failed())
  let notices = driver.take_notices()
  assert_eq(notices.length(), 1)
  assert_true(notices[0] is Publish(PublishDoneNotice(_, _)))
}

///|
test "driver notice cost uses protocol sizes for peer fetch request parameters" {
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let parameters : Array[@protocol.MessageParameter] = [
    AuthorizationToken(UseValue(7, b"12345")),
    SubscriberPriority(3),
  ]
  let notice : @session.SessionNotice = Fetch(
    PeerFetchRequestedNotice(
      @session.InboundRequest::new(RequestId(1UL), StreamId(20)),
      track,
      Resolved({ group: 0UL, object: 0UL, }, { group: 1UL, object: 0UL, }),
      parameters,
    ),
  )
  let expected = track.encoded_size().unwrap().to_int64() +
    @protocol.parameters_encoded_size(parameters).unwrap().to_int64()
  assert_eq(notice_size_bytes(notice), expected)
  assert_true(notice_size_bytes(notice) > 4L)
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
  assert_true(
    driver.operations().send_goaway({ uri: b"", timeout_ms: 5UL, }) is Ok(_),
  )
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
  assert_eq(ops.send_goaway({ uri: b"", timeout_ms: 100UL, }), Ok(()))
  assert_eq(driver.next_deadline_ms(), Some(200UL))
  assert_eq(
    driver.dispatch_actions([
      SendObjectChunk(StreamId(4L), b"a", 150UL),
      SendObjectChunk(StreamId(5L), b"b", 150UL),
      SendObjectChunk(StreamId(6L), b"c", 180UL),
    ]),
    Accepted,
  )
  assert_eq(driver.next_deadline_ms(), Some(150UL))
  assert_eq(driver.dispatch_actions([AbortSend(StreamId(4L), 1UL)]), Accepted)
  assert_eq(driver.next_deadline_ms(), Some(150UL))
  assert_eq(driver.dispatch_actions([AbortSend(StreamId(5L), 1UL)]), Accepted)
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
    driver.dispatch_actions([
      SendObjectChunk(StreamId(4L), b"a", 20UL),
      SendObjectDatagram(DatagramToken(1UL), b"d", 30UL),
    ]),
    Accepted,
  )
  assert_eq(driver.next_deadline_ms(), Some(20UL))
  now.val = 20UL
  ignore(driver.advance_session_clock())
  driver.attempt_pending()
  assert_eq(driver.events.to_array(), [
    ActionDeadlineExpired(StreamSend(StreamId(4L))),
  ])
  assert_eq(driver.pending_action_count(), 1)
  assert_eq(driver.next_deadline_ms(), Some(30UL))
  driver.events.clear()
  now.val = 30UL
  ignore(driver.advance_session_clock())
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
    driver.dispatch_actions([SendObjectChunk(StreamId(4L), b"1234567", 100UL)]),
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
    driver.dispatch_actions([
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
  let session = driver_timed_publisher()
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  let goaway = @protocol.encode_goaway({ uri: b"abcde", timeout_ms: 0UL, }).unwrap()
  assert_eq(driver.receive(StreamData(StreamId(11), goaway)), Accepted)
  let first : @session.SessionNotice = Control(
    ControlMessageReceivedNotice(GoAway({ uri: b"abcde", timeout_ms: 0UL, })),
  )
  let second : @session.SessionNotice = Control(
    ControlGoAwayReceivedNotice(b"abcde", 0UL),
  )
  let first_bytes = notice_size_bytes(first)
  let second_bytes = notice_size_bytes(second)
  assert_true(first_bytes > 0L)
  assert_eq(driver.notice_bytes, first_bytes + second_bytes)
  assert_eq(driver.pop_notice(), Some(first))
  assert_eq(driver.notice_bytes, second_bytes)
  assert_eq(driver.pop_notice(), Some(second))
  assert_eq(driver.notice_bytes, 0L)
}

///|
test "driver backpressures a chunk of peer REQUEST_UPDATE notices without loss" {
  let session_config = {
    ..@session.SessionConfig::default(),
    max_request_updates: 4096UL,
  }
  let session = driver_timed_publisher_with_config(session_config)
  let transport = FakeTransport::new()
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  let update_count = 2000
  let mut chunk = b""
  for i in 0..<update_count {
    let update_id = (i * 2 + 3).to_uint64()
    let frame = @protocol.encode_request_update(
      { request_id: update_id, parameters: [], },
      RequestStream,
    ).unwrap()
    chunk = chunk + frame
  }
  assert_eq(driver.receive(StreamData(StreamId(40), chunk)), Backpressure)
  assert_false(driver.failed())
  assert_true(driver.backpressured())
  assert_eq(transport.closes, [])
  let collected : Array[UInt64] = []
  let mut rounds = 0
  while rounds < 10 {
    let batch = driver.take_notices()
    if batch.is_empty() {
      break
    }
    for notice in batch {
      match notice {
        Subscribe(PeerSubscriptionUpdateRequestedNotice(update, _, _)) =>
          collected.push(update.update_id().to_uint64())
        _ => abort("unexpected notice kind")
      }
    }
    rounds += 1
  }
  assert_eq(collected.length(), update_count)
  let mut index = 0
  for update_id in collected {
    assert_eq(update_id, (index * 2 + 3).to_uint64())
    index += 1
  }
  assert_false(driver.backpressured())
  assert_eq(
    driver.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=65535),
    ),
    Accepted,
  )
}

///|
test "driver closes the transport with TOO_MANY_REQUEST_UPDATES on pipelined updates" {
  let session_config = {
    ..@session.SessionConfig::default(),
    max_request_updates: 1UL,
  }
  let session = driver_timed_publisher_with_config(session_config)
  let transport = FakeTransport::new()
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  let first = @protocol.encode_request_update(
    { request_id: 3UL, parameters: [], },
    RequestStream,
  ).unwrap()
  let second = @protocol.encode_request_update(
    { request_id: 5UL, parameters: [], },
    RequestStream,
  ).unwrap()
  ignore(driver.receive(StreamData(StreamId(40), first + second)))
  assert_eq(transport.closes, [(0x1BUL, b"")])
}

///|
test "driver stages a session action batch beyond the pending action limit" {
  let desired : Array[@session.DesiredSubscription] = []
  for name in [b"a", b"b", b"c", b"d", b"e", b"f", b"g", b"h"] {
    desired.push({
      track: { namespace_fields: [b"demo"], name, },
      parameters: [],
    })
  }
  let session = @session.Session::new(
    Client,
    Draft22,
    { options: [], },
    desired_subscriptions=desired,
  ).unwrap()
  session.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  let transport = FakeTransport::new()
  transport.open_acceptance = Retry
  let driver = SessionDriver::new(transport, session, {
    ..driver_config(16, 8, 8),
    max_pending_actions: 2,
  })
  assert_eq(
    driver.dispatch_actions(session.start_effects().unwrap().actions()),
    Accepted,
  )
  assert_eq(driver.pending_action_count(), 1)
  assert_eq(driver.receive(StreamOpened(Control, StreamId(10))), Accepted)
  assert_eq(
    driver.receive(InboundStreamStarted(StreamId(11), Unidirectional)),
    Accepted,
  )
  assert_eq(
    driver.receive(StreamData(StreamId(11), b"\xaf\x00\x00\x00")),
    Accepted,
  )
  assert_false(driver.failed())
  assert_true(driver.backpressured())
  assert_false(driver.input_backpressured())
  assert_eq(transport.closes, [])
  assert_eq(driver.pending_action_count(), 2)
  assert_eq(driver.deferred_actions.length(), 7)
  assert_eq(driver.dispatch_actions([SendChunk(StreamId(99), b"x")]), QueueFull)
  assert_eq(driver.pending_action_count(), 2)
  assert_eq(driver.deferred_actions.length(), 7)
  transport.open_acceptance = Accepted
  driver.pump()
  assert_eq(driver.pending_action_count(), 0)
  assert_eq(driver.deferred_actions.length(), 0)
  assert_false(driver.backpressured())
  assert_false(driver.failed())
  assert_eq(transport.open_callbacks.length(), 9)
  assert_eq(driver.dispatch_actions([SendChunk(StreamId(99), b"x")]), Accepted)
}

///|
test "driver accepts events while output is staged without spinning" {
  let desired : Array[@session.DesiredSubscription] = []
  for name in [b"a", b"b", b"c", b"d", b"e", b"f", b"g", b"h"] {
    desired.push({
      track: { namespace_fields: [b"demo"], name, },
      parameters: [],
    })
  }
  let session = @session.Session::new(
    Client,
    Draft22,
    { options: [], },
    desired_subscriptions=desired,
  ).unwrap()
  session.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  let transport = FakeTransport::new()
  transport.open_acceptance = Retry
  let driver = SessionDriver::new(transport, session, {
    ..driver_config(16, 8, 8),
    max_pending_actions: 2,
  })
  assert_eq(
    driver.dispatch_actions(session.start_effects().unwrap().actions()),
    Accepted,
  )
  assert_eq(driver.receive(StreamOpened(Control, StreamId(10))), Accepted)
  assert_eq(
    driver.receive(InboundStreamStarted(StreamId(11), Unidirectional)),
    Accepted,
  )
  assert_eq(
    driver.receive(StreamData(StreamId(11), b"\xaf\x00\x00\x00")),
    Accepted,
  )
  assert_true(driver.backpressured())
  assert_eq(driver.pending_action_count(), 2)
  assert_eq(
    driver.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=65535),
    ),
    Accepted,
  )
  assert_eq(driver.pending_action_count(), 2)
  assert_eq(driver.deferred_actions.length(), 7)
  assert_eq(driver.events.length(), 0)
  transport.open_acceptance = Accepted
  driver.pump()
  assert_eq(driver.pending_action_count(), 0)
  assert_eq(driver.deferred_actions.length(), 0)
  assert_false(driver.backpressured())
  assert_false(driver.failed())
  assert_eq(driver.events.length(), 0)
}

///|
test "driver processes events and send completions while output is staged" {
  let transport = FakeTransport::new()
  let driver = SessionDriver::new(transport, driver_session(), {
    ..driver_config(8, 8, 8),
    max_pending_actions: 2,
    max_in_flight_sends: 1,
  })
  assert_eq(driver.dispatch_actions([SendChunk(StreamId(4L), b"a")]), Accepted)
  assert_eq(transport.sends.length(), 1)
  assert_eq(driver.in_flight_sends, 1)
  driver.route_session_actions([
    SendChunk(StreamId(4L), b"b"),
    SendChunk(StreamId(4L), b"c"),
    SendChunk(StreamId(4L), b"d"),
  ])
  driver.pump()
  assert_true(driver.backpressured())
  assert_false(driver.input_backpressured())
  assert_eq(driver.pending_action_count(), 2)
  assert_eq(driver.deferred_actions.length(), 1)
  assert_eq(
    driver.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=65535),
    ),
    Accepted,
  )
  assert_eq(driver.events.length(), 0)
  transport.complete_send(StreamId(4L), Written)
  assert_eq(transport.sends.length(), 2)
  assert_eq(transport.sends[1].0, 4L)
  assert_eq(driver.in_flight_sends, 1)
  assert_eq(driver.deferred_actions.length(), 0)
  assert_eq(driver.pending_action_count(), 2)
  assert_false(driver.backpressured())
}

///|
test "driver observes session closure without draining notices" {
  let transport = FakeTransport::new()
  transport.send_acceptance = Retry
  let session = driver_ready_session()
  let driver = SessionDriver::new(transport, session, {
    ..driver_config(8, 8, 8),
    max_pending_notices: 1,
  })
  driver.set_now_ms(100UL)
  assert_eq(
    driver.dispatch_actions([SendObjectChunk(StreamId(4L), b"x", 200UL)]),
    Accepted,
  )
  assert_eq(driver.next_deadline_ms(), Some(200UL))
  assert_eq(
    driver.receive(DatagramSendFailed(DatagramToken(1UL), Unavailable)),
    Accepted,
  )
  assert_eq(driver.receive(PeerClosed(0UL)), Closed)
  assert_true(driver.is_closed())
  assert_false(driver.failed())
  assert_eq(driver.failure(), None)
  assert_eq(driver.next_deadline_ms(), None)
  let ops = driver.operations()
  assert_true(ops.is_closed())
  assert_false(ops.failed())
  assert_eq(ops.start(), Err(Session(SessionClosed)))
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(1UL), Unavailable)),
  ])
  assert_eq(driver.take_notices(), [Lifecycle(SessionEndedNotice(Peer(0UL)))])
  assert_eq(driver.take_notices(), [])
}

///|
test "driver retains events accepted while backpressured and resumes after drain" {
  let transport = FakeTransport::new()
  let session = driver_ready_session()
  let driver = SessionDriver::new(transport, session, {
    ..driver_config(8, 8, 8),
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
  assert_eq(
    driver.receive(DatagramSendFailed(DatagramToken(3UL), Unavailable)),
    Backpressure,
  )
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(1UL), Unavailable)),
  ])
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(2UL), Unavailable)),
  ])
  driver.pump()
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(3UL), Unavailable)),
  ])
  assert_eq(driver.take_notices(), [])
  assert_false(driver.backpressured())
}

///|
test "driver reports peer protocol violations through session closure" {
  let transport = FakeTransport::new()
  let session = driver_ready_session()
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  assert_eq(
    driver.receive(StreamData(StreamId(11), b"\x7f\x00\x00\x00")),
    Closed,
  )
  assert_true(driver.is_closed())
  assert_false(driver.failed())
  assert_eq(driver.failure(), None)
  assert_eq(transport.closes, [(3UL, b"")])
  assert_eq(driver.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(3UL, b""))),
  ])
}

///|
test "notice size charges a conservative bound for unencodable protocol values" {
  let bad_track = @protocol.TrackName::{
    namespace_fields: Array::make(33, b"x"),
    name: b"t",
  }
  assert_true(bad_track.encoded_size() is Err(_))
  assert_eq(
    notice_encoded_bytes(bad_track.encoded_size()),
    notice_unencodable_size_charge_bytes,
  )
  assert_eq(
    notice_track_name_bytes(bad_track),
    notice_unencodable_size_charge_bytes,
  )
  let notice : @session.SessionNotice = Publish(
    LocalPublishAcceptedNotice(RequestId(0UL), bad_track, TrackAlias(1UL)),
  )
  assert_eq(notice_size_bytes(notice), notice_unencodable_size_charge_bytes)
  assert_true(notice_size_bytes(notice) > 0L)
  let out_of_order : Array[@protocol.MessageParameter] = [
    SubscriberPriority(1),
    Forward(true),
  ]
  assert_eq(
    notice_parameters_bytes(out_of_order),
    notice_unencodable_size_charge_bytes,
  )
}

///|
test "notice queue admits one notice over the byte budget only when empty" {
  assert_true(admits_single_notice_over_byte_budget(0L, 1L, 1L))
  assert_false(admits_single_notice_over_byte_budget(1L, 1L, 1L))
  assert_false(admits_single_notice_over_byte_budget(0L, 0L, 1L))
  assert_false(admits_single_notice_over_byte_budget(0L, -1L, 1L))
  assert_false(admits_single_notice_over_byte_budget(0L, 1L, 0L))
}

///|
test "deferred action flush admits one action over the byte budget only when pending is empty" {
  assert_true(admits_single_action_over_byte_budget(true, 1L, 1L, 1L))
  assert_false(admits_single_action_over_byte_budget(false, 1L, 1L, 1L))
  assert_false(admits_single_action_over_byte_budget(true, 2L, 1L, 1L))
  assert_false(admits_single_action_over_byte_budget(true, 0L, 1L, 1L))
  assert_false(admits_single_action_over_byte_budget(true, 1L, 1L, 0L))
}

///|
test "driver admits a deferred action over the byte budget once pending is empty" {
  let transport = FakeTransport::new()
  transport.send_acceptance = Retry
  let driver = SessionDriver::new(transport, driver_ready_session(), {
    ..driver_config(8, 8, 8),
    max_pending_actions: 1,
    max_pending_bytes: 4L,
  })
  assert_eq(
    driver.dispatch_actions([SendChunk(StreamId(4L), b"1234")]),
    Accepted,
  )
  driver.route_session_actions([SendChunk(StreamId(5L), b"12345678")])
  assert_eq(driver.deferred_actions.length(), 1)
  assert_eq(driver.pending_action_count(), 1)
  transport.send_acceptance = Accepted
  driver.pump()
  assert_eq(driver.deferred_actions.length(), 0)
  assert_eq(driver.pending_action_count(), 0)
  assert_eq(transport.sends, [
    (4L, b"1234", false),
    (4L, b"1234", false),
    (5L, b"12345678", false),
  ])
}

///|
test "driver refuses a data batch while deferred actions wait and keeps order" {
  let transport = FakeTransport::new()
  transport.send_acceptance = Retry
  let driver = SessionDriver::new(transport, driver_ready_session(), {
    ..driver_config(8, 8, 8),
    max_pending_actions: 1,
    max_pending_bytes: 4,
  })
  assert_eq(driver.dispatch_actions([SendChunk(StreamId(4L), b"a")]), Accepted)
  driver.route_session_actions([
    SendChunk(StreamId(5L), b"b"),
    SendChunk(StreamId(6L), b"c"),
  ])
  assert_eq(driver.pending_action_count(), 1)
  assert_eq(driver.deferred_actions.length(), 2)
  assert_eq(driver.dispatch_actions([SendChunk(StreamId(7L), b"d")]), QueueFull)
  assert_eq(
    driver.dispatch_actions([SendChunk(StreamId(8L), b"12345")]),
    TooLarge,
  )
  assert_eq(
    driver.dispatch_actions([StopReceiving(StreamId(99L), 0UL)]),
    Accepted,
  )
  assert_eq(transport.sends.length(), 2)
  assert_eq(driver.pending_action_count(), 1)
  assert_eq(driver.deferred_actions.length(), 2)
  transport.send_acceptance = Accepted
  transport.sends.clear()
  driver.pump()
  assert_eq(driver.dispatch_actions([SendChunk(StreamId(7L), b"d")]), Accepted)
  assert_eq(transport.sends.length(), 4)
  assert_eq(transport.sends[0].0, 4L)
  assert_eq(transport.sends[1].0, 5L)
  assert_eq(transport.sends[2].0, 6L)
  assert_eq(transport.sends[3].0, 7L)
}

///|
test "driver applies a queued abort before deferred sends for the same stream" {
  let transport = FakeTransport::new()
  transport.send_acceptance = Retry
  let driver = SessionDriver::new(transport, driver_ready_session(), {
    ..driver_config(8, 8, 8),
    max_pending_actions: 1,
  })
  assert_eq(
    driver.dispatch_actions([SendChunk(StreamId(4L), b"first")]),
    Accepted,
  )
  driver.route_session_actions([SendChunk(StreamId(4L), b"deferred")])
  assert_eq(driver.deferred_actions.length(), 1)
  assert_eq(driver.dispatch_actions([AbortSend(StreamId(4L), 2UL)]), Accepted)
  assert_eq(driver.deferred_actions.length(), 0)
  assert_eq(transport.aborts, [(4L, 2UL)])
  assert_eq(transport.sends, [(4L, b"first", false)])
  assert_eq(driver.pending_action_count(), 0)
}

///|
test "driver delivers a synchronous completion before attempting the next pending action" {
  let transport = FakeTransport::new()
  transport.sync_sends = true
  transport.sync_send_outcome = WriteFailed(Backend(-11L))
  let driver = SessionDriver::new(
    transport,
    driver_session(),
    driver_config(8, 8, 8),
  )
  assert_eq(
    driver.dispatch_actions([
      SendChunk(StreamId(4L), b"a"),
      SendChunk(StreamId(5L), b"b"),
    ]),
    Accepted,
  )
  assert_eq(transport.sends.length(), 1)
  assert_eq(transport.sends[0].0, 4L)
  assert_true(driver.failed())
  assert_eq(driver.failure(), Some(Transport(Backend(-11L))))
}

///|
test "driver processes pending actions while queued events wait on input backpressure" {
  let transport = FakeTransport::new()
  let session = driver_ready_session()
  let driver = SessionDriver::new(transport, session, {
    ..driver_config(8, 8, 8),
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
  assert_eq(
    driver.receive(DatagramSendFailed(DatagramToken(3UL), Unavailable)),
    Backpressure,
  )
  assert_true(driver.input_backpressured())
  assert_eq(driver.events.length(), 1)
  assert_eq(
    driver.dispatch_actions([SendChunk(StreamId(4L), b"payload")]),
    Accepted,
  )
  assert_eq(transport.sends, [(4L, b"payload", false)])
  assert_eq(driver.pending_action_count(), 0)
  assert_eq(driver.events.length(), 1)
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(1UL), Unavailable)),
  ])
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(2UL), Unavailable)),
  ])
  assert_eq(driver.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(DatagramToken(3UL), Unavailable)),
  ])
  assert_false(driver.input_backpressured())
}

///|
test "driver deferred staging byte overflow is terminal" {
  let transport = FakeTransport::new()
  transport.send_acceptance = Retry
  let driver = SessionDriver::new(transport, driver_ready_session(), {
    ..driver_config(8, 8, 8),
    max_pending_actions: 1,
    max_deferred_actions: 8,
    max_deferred_bytes: 1L,
  })
  assert_eq(
    driver.dispatch_actions([SendChunk(StreamId(4L), b"fill")]),
    Accepted,
  )
  driver.route_session_actions([SendChunk(StreamId(5L), b"ab")])
  assert_true(driver.failed())
  assert_eq(driver.failure(), Some(PendingOverflow))
  assert_eq(transport.closes, [(1UL, b"driver pending queue overflow")])
}

///|
test "driver delivers deferred deadline expiry to the timed session on tick" {
  let transport = FakeTransport::new()
  let session = driver_timed_publisher()
  let driver = SessionDriver::new(transport, session, {
    ..driver_config(8, 8, 8),
    max_pending_actions: 1,
  })
  let now = Ref(100UL)
  driver.set_clock(fn() { now.val })
  let ops = driver.operations()
  ignore(ops.open_object_group(StreamId(40), 0UL).unwrap())
  transport.complete_open(Opened(StreamId(50L)))
  ignore(driver.take_opened_streams())
  transport.send_acceptance = Retry
  assert_eq(
    driver.dispatch_actions([SendChunk(StreamId(6L), b"fill")]),
    Accepted,
  )
  driver.route_session_actions([
    SendObjectChunk(StreamId(50L), b"payload", 105UL),
  ])
  assert_eq(driver.deferred_actions.length(), 1)
  assert_eq(driver.next_deadline_ms(), Some(105UL))
  now.val = 105UL
  driver.tick()
  assert_eq(driver.deferred_actions.length(), 0)
  assert_eq(transport.aborts, [(50L, 2UL)])
  assert_eq(driver.take_notices(), [
    Stream(StreamSendFinishedNotice(StreamId(50L), Reset)),
  ])
}

///|
test "driver advance_session_clock reports session expiry actions" {
  let transport = FakeTransport::new()
  let session = driver_ready_session()
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  driver.set_now_ms(100UL)
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  assert_eq(
    driver.operations().publish_track(track, TrackAlias(1UL)),
    Ok(RequestId(0UL)),
  )
  assert_eq(
    driver.operations().send_goaway({ uri: b"", timeout_ms: 5UL, }),
    Ok(()),
  )
  driver.set_now_ms(104UL)
  assert_true(driver.advance_session_clock() is NoExpiry)
  driver.set_now_ms(105UL)
  assert_true(driver.advance_session_clock() is ExpiryActions)
}

///|
fn route_session_notices(
  driver : SessionDriver[FakeTransport],
  effects : @session.SessionEffects,
) -> Unit {
  for notice in effects.notices() {
    driver.deferred_notices.push_back(notice)
  }
}

///|
test "driver operations expose auth_tokens and expire_auth_token_alias" {
  let session = @session.Session::new(Server, Draft22, {
    options: [
      {
        kind: @protocol.setup_option_max_auth_token_cache_size,
        value: Integer(100),
      },
    ],
  }).unwrap()
  session.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  ignore(
    session.receive_effects(
      DatagramSendCapabilityChanged(enabled=true, max_length=65535),
    ),
  )
  ignore(session.start_effects().unwrap().actions())
  ignore(session.receive_effects(StreamOpened(Control, StreamId(10))))
  ignore(
    session.receive_effects(InboundStreamStarted(StreamId(11), Unidirectional)),
  )
  let peer_setup = @protocol.Setup::{
    options: [@protocol.auth_token_setup_option(Register(1, 7, b"x"))],
  }
  ignore(
    session.receive_effects(
      StreamData(StreamId(11), @protocol.encode_setup(peer_setup).unwrap()),
    ),
  )
  ignore(session.receive_effects(SendCompleted(StreamId(10), Sent)))
  let transport = FakeTransport::new()
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  let ops = driver.operations()
  assert_eq(ops.auth_tokens(), [
    { token_alias: 1UL, token_type: 7UL, value: b"x", expired: false, },
  ])
  assert_eq(ops.expire_auth_token_alias(1UL), Ok(()))
  assert_true(ops.auth_tokens()[0].expired)
  assert_eq(
    ops.expire_auth_token_alias(9UL),
    Err(Session(UnknownAuthTokenAlias)),
  )
}

///|
test "driver requeues an open after a retryable local-limit outcome" {
  let transport = FakeTransport::new()
  let session = driver_session()
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  let effects = session.start_effects().unwrap()
  assert_eq(driver.dispatch(effects), Accepted)
  assert_eq(transport.opens.length(), 1)
  assert_eq(driver.pending_action_count(), 0)
  transport.complete_open(OpenRetry)
  assert_false(driver.failed())
  assert_eq(transport.opens.length(), 1)
  assert_eq(driver.pending_action_count(), 1)
  driver.pump()
  assert_eq(transport.opens.length(), 2)
  assert_eq(driver.pending_action_count(), 0)
  transport.complete_open(Opened(StreamId(77L)))
  assert_eq(driver.take_opened_streams(), [(Control, StreamId(77L))])
  assert_false(driver.failed())
}

///|
test "driver maps a stream WriteReset to SendStopped instead of StreamReset" {
  let transport = FakeTransport::new()
  let session = driver_timed_publisher()
  let driver = SessionDriver::new(transport, session, driver_config(8, 8, 8))
  driver.set_clock(fn() { 100UL })
  let ops = driver.operations()
  let group = ops.open_object_group(StreamId(40), 0UL).unwrap()
  transport.complete_open(Opened(StreamId(50L)))
  ignore(driver.take_opened_streams())
  assert_eq(group.send(b"payload"), Ok(()))
  transport.complete_send(StreamId(50L), WriteReset(3UL))
  assert_eq(transport.aborts, [(50L, 3UL)])
  assert_eq(driver.take_notices(), [
    Stream(StreamSendFinishedNotice(StreamId(50L), Reset)),
  ])
  assert_false(driver.failed())
}

///|
test "driver zero pending byte limit admits no data action" {
  let transport = FakeTransport::new()
  let driver = SessionDriver::new(transport, driver_session(), {
    ..driver_config(8, 8, 8),
    max_pending_bytes: 0L,
  })
  assert_eq(driver.dispatch_actions([SendChunk(StreamId(4L), b"x")]), TooLarge)
  assert_eq(transport.sends.length(), 0)
  assert_eq(driver.pending_action_count(), 0)
}

///|
test "driver normalizes negative limits to the documented zero semantics" {
  let driver = SessionDriver::new(FakeTransport::new(), driver_session(), {
    ..driver_config(8, 8, 8),
    max_pending_actions: -1,
    max_pending_bytes: -5L,
    max_pending_notices: -2,
    max_pending_notice_bytes: -3L,
    max_pending_opened_streams: -4,
    max_deferred_actions: -5,
    max_deferred_bytes: -6L,
  })
  assert_eq(driver.config.max_pending_actions, 0)
  assert_eq(driver.config.max_pending_bytes, 0L)
  assert_eq(driver.config.max_pending_notices, 0)
  assert_eq(driver.config.max_pending_notice_bytes, 0L)
  assert_eq(driver.config.max_pending_opened_streams, 0)
  assert_eq(driver.config.max_deferred_actions, 0)
  assert_eq(driver.config.max_deferred_bytes, 0L)
}

///|
test "driver zero notice capacity defers notices under backpressure" {
  let transport = FakeTransport::new()
  let driver = SessionDriver::new(transport, driver_session(), {
    ..driver_config(8, 8, 8),
    max_pending_notices: 0,
  })
  let result = driver.dispatch({
    actions: [],
    notices: [
      Datagram(DatagramLocalWriteFailedNotice(DatagramToken(1UL), Unavailable)),
    ],
  })
  assert_eq(result, Accepted)
  assert_true(driver.input_backpressured())
  assert_false(driver.failed())
  assert_eq(driver.take_notices(), [])
  assert_true(driver.input_backpressured())
}

///|
test "driver zero notice capacity fails under FailSession" {
  let transport = FakeTransport::new()
  let driver = SessionDriver::new(transport, driver_session(), {
    ..driver_config(8, 8, 8),
    max_pending_notices: 0,
    pending_overflow: FailSession,
  })
  let result = driver.dispatch({
    actions: [],
    notices: [
      Datagram(DatagramLocalWriteFailedNotice(DatagramToken(1UL), Unavailable)),
    ],
  })
  assert_eq(result, DriverFailed)
  assert_eq(driver.failure(), Some(PendingOverflow))
}
