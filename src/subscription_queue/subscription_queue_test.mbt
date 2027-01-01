///|
priv struct TestTransport {
  mut next_stream : Int64
  open_callbacks : Array[(@driver.TransportOpenOutcome) -> Unit]
  send_callbacks : Array[
    (@session.StreamId, (@driver.TransportWriteOutcome) -> Unit),
  ]
  sent : Array[(@session.StreamId, Bytes)]
}

///|
fn TestTransport::new() -> TestTransport {
  { next_stream: 10L, open_callbacks: [], send_callbacks: [], sent: [], }
}

///|
fn TestTransport::complete_open(self : TestTransport) -> Bool {
  if self.open_callbacks.is_empty() {
    return false
  }
  let callback = self.open_callbacks.remove(0)
  let stream = self.next_stream
  self.next_stream = stream + 10L
  callback(Opened(StreamId(stream)))
  true
}

///|
fn TestTransport::complete_send(
  self : TestTransport,
  stream : @session.StreamId,
) -> Bool {
  for index = 0; index < self.send_callbacks.length(); index = index + 1 {
    let (pending_stream, callback) = self.send_callbacks[index]
    if pending_stream == stream {
      ignore(self.send_callbacks.remove(index))
      callback(Written)
      return true
    }
  }
  false
}

///|
impl @driver.SessionTransport for TestTransport with fn open_stream(
  self,
  _direction,
  _purpose,
  on_done,
) {
  self.open_callbacks.push(on_done)
  Accepted
}

///|
impl @driver.SessionTransport for TestTransport with fn send(
  self,
  stream,
  bytes,
  _fin,
  on_done,
) {
  self.sent.push((stream, bytes))
  self.send_callbacks.push((stream, on_done))
  Accepted
}

///|
impl @driver.SessionTransport for TestTransport with fn send_datagram(
  self,
  _bytes,
  _on_done,
) {
  ignore(self)
  Accepted
}

///|
impl @driver.SessionTransport for TestTransport with fn abort_send(
  self,
  _stream,
  _code,
) -> Unit {
  ignore(self)
}

///|
impl @driver.SessionTransport for TestTransport with fn stop_receiving(
  self,
  _stream,
  _code,
) -> Unit {
  ignore(self)
}

///|
impl @driver.SessionTransport for TestTransport with fn close_connection(
  self,
  _code,
  _reason,
) -> Unit {
  ignore(self)
}

///|
fn ready_harness() -> (
  TestTransport,
  @driver.SessionDriver[TestTransport],
  @driver.SessionOperations,
) raise {
  let transport = TestTransport::new()
  let session = @session.Session::new(Client, Draft22, { options: [], }).unwrap()
  session.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  let driver = @driver.SessionDriver::new(
    transport,
    session,
    @driver.SessionDriverConfig::default(),
  )
  let ops = driver.operations()
  assert_true(ops.start() is Ok(_))
  assert_true(transport.complete_open())
  assert_true(transport.complete_send(StreamId(10L)))
  ignore(driver.take_notices())
  ignore(driver.receive(InboundStreamStarted(StreamId(11L), Unidirectional)))
  ignore(
    driver.receive(
      StreamData(
        StreamId(11L),
        @protocol.encode_setup({ options: [], }).unwrap(),
      ),
    ),
  )
  ignore(driver.take_notices())
  transport.sent.clear()
  (transport, driver, ops)
}

///|
fn forward_notices(
  queue : @subscription_queue.SubscriptionQueue,
  driver : @driver.SessionDriver[TestTransport],
) -> Unit {
  while true {
    let notices = driver.take_notices()
    if notices.is_empty() {
      break
    }
    for notice in notices {
      queue.on_notice(notice)
    }
  }
}

///|
fn queue_track(name : Bytes) -> @protocol.TrackName {
  { namespace_fields: [b"demo"], name, }
}

///|
fn subscribe_accepted(
  transport : TestTransport,
  driver : @driver.SessionDriver[TestTransport],
  queue : @subscription_queue.SubscriptionQueue,
  track : @protocol.TrackName,
) -> @session.RequestId raise {
  queue.subscribe(track)
  let request_id = match queue.poll(driver.operations(), 0UL) {
    [SubscribeSent(_, request_id)] => request_id
    _ => fail("expected one SubscribeSent event")
  }
  assert_true(transport.complete_open())
  assert_true(transport.complete_send(StreamId(20L)))
  transport.sent.clear()
  ignore(
    driver.receive(
      StreamData(
        StreamId(20L),
        @protocol.encode_subscribe_ok({
          track_alias: 1UL,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
  )
  forward_notices(queue, driver)
  request_id
}

///|
test "subscribe merges per track and issues on poll" {
  let (transport, _driver, ops) = ready_harness()
  let queue = @subscription_queue.SubscriptionQueue::new()
  let track = queue_track(b"video")
  queue.subscribe(track, parameters=[@protocol.forward_parameter(false)])
  queue.subscribe(track, parameters=[@protocol.forward_parameter(true)])
  assert_eq(queue.pending_count(), 1)
  assert_eq(queue.next_deadline_ms(), Some(0UL))
  assert_eq(queue.poll(ops, 0UL), [SubscribeSent(track, RequestId(0UL))])
  assert_eq(queue.pending_count(), 0)
  assert_eq(queue.next_deadline_ms(), None)
  assert_true(transport.complete_open())
  assert_eq(transport.sent, [
    (
      StreamId(20L),
      @protocol.encode_subscribe({
        request_id: 0UL,
        track,
        parameters: [@protocol.forward_parameter(true)],
      }).unwrap(),
    ),
  ])
}

///|
test "accepted subscription releases updates and sends merged parameters" {
  let (transport, driver, ops) = ready_harness()
  let queue = @subscription_queue.SubscriptionQueue::new()
  let track = queue_track(b"video")
  let request_id = subscribe_accepted(transport, driver, queue, track)
  queue.update(request_id, [@protocol.forward_parameter(false)])
  assert_eq(queue.poll(ops, 0UL), [UpdateSent(request_id, RequestId(2UL))])
  assert_eq(transport.sent, [
    (
      StreamId(20L),
      @protocol.encode_request_update(
        { request_id: 2UL, parameters: [@protocol.forward_parameter(false)], },
        RequestStream,
      ).unwrap(),
    ),
  ])
  transport.sent.clear()
  queue.update(request_id, [@protocol.forward_parameter(true)])
  assert_eq(queue.pending_count(), 1)
  assert_eq(queue.next_deadline_ms(), None)
  assert_eq(queue.poll(ops, 10UL), [])
  ignore(
    driver.receive(
      StreamData(
        StreamId(20L),
        @protocol.encode_request_ok(
          { parameters: [], properties: b"", },
          RequestUpdate,
        ).unwrap(),
      ),
    ),
  )
  forward_notices(queue, driver)
  assert_eq(queue.poll(ops, 10UL), [UpdateSent(request_id, RequestId(4UL))])
  assert_eq(transport.sent, [
    (
      StreamId(20L),
      @protocol.encode_request_update(
        { request_id: 4UL, parameters: [@protocol.forward_parameter(true)], },
        RequestStream,
      ).unwrap(),
    ),
  ])
}

///|
test "max_entries bounds queued entries and zero accepts none" {
  let video = queue_track(b"video")
  let audio = queue_track(b"audio")
  let zero = @subscription_queue.SubscriptionQueue::new(config={
    ..@subscription_queue.SubscriptionQueueConfig::default(),
    max_entries: 0UL,
  })
  zero.subscribe(video)
  zero.update(RequestId(0UL), [@protocol.forward_parameter(true)])
  assert_eq(zero.pending_count(), 0)
  assert_eq(zero.next_deadline_ms(), None)
  let limited = @subscription_queue.SubscriptionQueue::new(config={
    ..@subscription_queue.SubscriptionQueueConfig::default(),
    max_entries: 1UL,
  })
  limited.subscribe(video)
  limited.subscribe(audio)
  assert_eq(limited.pending_count(), 1)
  limited.subscribe(video, parameters=[@protocol.forward_parameter(false)])
  assert_eq(limited.pending_count(), 1)
  assert_eq(limited.next_deadline_ms(), Some(0UL))
}

///|
test "GOAWAY stops issuance and clear resets queued entries" {
  let (transport, driver, ops) = ready_harness()
  let queue = @subscription_queue.SubscriptionQueue::new()
  let track = queue_track(b"video")
  ignore(
    driver.receive(
      StreamData(
        StreamId(11L),
        @protocol.encode_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap(),
      ),
    ),
  )
  forward_notices(queue, driver)
  queue.subscribe(track)
  assert_eq(queue.poll(ops, 0UL), [])
  assert_eq(queue.pending_count(), 1)
  assert_eq(queue.next_deadline_ms(), None)
  assert_true(transport.sent.is_empty())
  queue.clear()
  assert_eq(queue.pending_count(), 0)
  assert_eq(queue.next_deadline_ms(), None)
}
