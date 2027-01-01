///|
fn history_test_track(name : Bytes) -> @protocol.TrackName {
  { namespace_fields: [b"demo"], name, }
}

///|
fn history_test_object(
  group_id : UInt64,
  object_id : UInt64,
  payload : Bytes,
) -> @protocol.FetchObject {
  {
    group_id,
    subgroup_id: Some(0UL),
    object_id,
    publisher_priority: 0,
    datagram_forwarding: false,
    properties: b"",
    payload,
  }
}

///|
priv struct ReplayHarness {
  transport : @test_support.ScriptedTransport
  driver : @driver.SessionDriver[@test_support.ScriptedTransport]
  ops : @driver.SessionOperations
}

///|
fn ReplayHarness::new(
  config~ : @driver.SessionDriverConfig = @driver.SessionDriverConfig::default(),
  setup~ : @protocol.Setup = { options: [], },
  session_setup~ : @protocol.Setup = { options: [], },
) -> ReplayHarness raise {
  let transport = @test_support.ScriptedTransport::new()
  let session = @test_support.server_session(setup=session_setup)
  session.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  let driver = @driver.SessionDriver::new(transport, session, config)
  let ops = driver.operations()
  ignore(
    driver.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=65535),
    ),
  )
  assert_true(ops.start() is Ok(_))
  assert_true(transport.complete_open(Opened(StreamId(10))))
  assert_true(transport.complete_send(StreamId(10), Written))
  ignore(driver.receive(InboundStreamStarted(StreamId(11), Unidirectional)))
  ignore(
    driver.receive(
      StreamData(StreamId(11), @protocol.encode_setup(setup).unwrap()),
    ),
  )
  ignore(driver.take_notices())
  ignore(transport.take_calls())
  { transport, driver, ops, }
}

///|
priv struct ReplaySyncTransport {
  mut calls : Array[@test_support.TransportCall]
  mut next_stream_id : Int64
}

///|
fn ReplaySyncTransport::new() -> ReplaySyncTransport {
  { calls: [], next_stream_id: 50L, }
}

///|
fn ReplaySyncTransport::take_calls(
  self : ReplaySyncTransport,
) -> Array[@test_support.TransportCall] {
  let calls = self.calls
  self.calls = []
  calls
}

///|
impl @driver.SessionTransport for ReplaySyncTransport with fn open_stream(
  self,
  direction,
  purpose,
  on_done,
) {
  self.calls.push(OpenStream(direction, purpose))
  let stream = @session.StreamId(self.next_stream_id)
  self.next_stream_id = self.next_stream_id + 1L
  on_done(Opened(stream))
  Accepted
}

///|
impl @driver.SessionTransport for ReplaySyncTransport with fn send(
  self,
  stream,
  bytes,
  fin,
  on_done,
) {
  self.calls.push(Send(stream, bytes, fin))
  on_done(Written)
  Accepted
}

///|
impl @driver.SessionTransport for ReplaySyncTransport with fn send_datagram(
  self,
  bytes,
  on_done,
) {
  self.calls.push(SendDatagram(bytes))
  on_done(Written)
  Accepted
}

///|
impl @driver.SessionTransport for ReplaySyncTransport with fn abort_send(
  self,
  stream,
  code,
) -> Unit {
  self.calls.push(AbortSend(stream, code))
}

///|
impl @driver.SessionTransport for ReplaySyncTransport with fn stop_receiving(
  self,
  stream,
  code,
) -> Unit {
  self.calls.push(StopReceiving(stream, code))
}

///|
impl @driver.SessionTransport for ReplaySyncTransport with fn close_connection(
  self,
  code,
  reason,
) -> Unit {
  self.calls.push(CloseConnection(code, reason))
}

///|
priv struct ReplaySyncHarness {
  transport : ReplaySyncTransport
  driver : @driver.SessionDriver[ReplaySyncTransport]
  ops : @driver.SessionOperations
}

///|
fn ReplaySyncHarness::new() -> ReplaySyncHarness raise {
  let transport = ReplaySyncTransport::new()
  let session = @test_support.server_session()
  session.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  let driver = @driver.SessionDriver::new(
    transport,
    session,
    @driver.SessionDriverConfig::default(),
  )
  let ops = driver.operations()
  ignore(
    driver.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=65535),
    ),
  )
  assert_true(ops.start() is Ok(_))
  ignore(driver.receive(InboundStreamStarted(StreamId(11), Unidirectional)))
  ignore(
    driver.receive(
      StreamData(
        StreamId(11),
        @protocol.encode_setup({ options: [], }).unwrap(),
      ),
    ),
  )
  ignore(driver.take_notices())
  ignore(transport.take_calls())
  { transport, driver, ops, }
}

///|
fn ReplaySyncHarness::register_track(
  self : ReplaySyncHarness,
  track : @protocol.TrackName,
) -> (@session.RequestId, @session.TrackAlias) {
  self.ops.register_published_track(track).unwrap()
}

///|
fn ReplaySyncHarness::peer_subscribe(
  self : ReplaySyncHarness,
  stream : Int64,
  request_id : UInt64,
  track : @protocol.TrackName,
  parameters : Array[@protocol.MessageParameter],
) -> Unit {
  ignore(
    self.driver.receive(InboundStreamStarted(StreamId(stream), Bidirectional)),
  )
  ignore(
    self.driver.receive(
      StreamData(
        StreamId(stream),
        @protocol.encode_subscribe({ request_id, track, parameters, }).unwrap(),
      ),
    ),
  )
}

///|
fn ReplaySyncHarness::handle_notices(
  self : ReplaySyncHarness,
  responder : ReplayResponder,
) -> Int32 {
  let mut handled = 0
  for notice in self.driver.take_notices() {
    if responder.handle_notice(notice, self.ops) {
      handled = handled + 1
    }
  }
  handled
}

///|
fn ReplayHarness::register_track(
  self : ReplayHarness,
  track : @protocol.TrackName,
) -> (@session.RequestId, @session.TrackAlias) {
  self.ops.register_published_track(track).unwrap()
}

///|
fn ReplayHarness::peer_subscribe(
  self : ReplayHarness,
  stream : Int64,
  request_id : UInt64,
  track : @protocol.TrackName,
  parameters~ : Array[@protocol.MessageParameter] = [],
) -> Unit {
  ignore(
    self.driver.receive(InboundStreamStarted(StreamId(stream), Bidirectional)),
  )
  ignore(
    self.driver.receive(
      StreamData(
        StreamId(stream),
        @protocol.encode_subscribe({ request_id, track, parameters, }).unwrap(),
      ),
    ),
  )
}

///|
fn ReplayHarness::peer_update(
  self : ReplayHarness,
  stream : Int64,
  update_id : UInt64,
  parameters : Array[@protocol.MessageParameter],
) -> Unit {
  ignore(
    self.driver.receive(
      StreamData(
        StreamId(stream),
        @protocol.encode_request_update(
          { request_id: update_id, parameters, },
          RequestStream,
        ).unwrap(),
      ),
    ),
  )
}

///|
fn ReplayHarness::peer_fetch(
  self : ReplayHarness,
  stream : Int64,
  request_id : UInt64,
  track : @protocol.TrackName,
  parameters : Array[@protocol.MessageParameter],
) -> Unit {
  ignore(
    self.driver.receive(InboundStreamStarted(StreamId(stream), Bidirectional)),
  )
  ignore(
    self.driver.receive(
      StreamData(
        StreamId(stream),
        @protocol.encode_fetch({ request_id, track, parameters, }).unwrap(),
      ),
    ),
  )
}

///|
fn ReplayHarness::handle_notices(
  self : ReplayHarness,
  responder : ReplayResponder,
) -> Int32 {
  let mut handled = 0
  for notice in self.driver.take_notices() {
    if responder.handle_notice(notice, self.ops) {
      handled = handled + 1
    }
  }
  handled
}

///|
fn replay_sends_on(
  calls : Array[@test_support.TransportCall],
  stream : Int64,
) -> Array[(Bytes, Bool)] {
  let result : Array[(Bytes, Bool)] = []
  for call in calls {
    match call {
      Send(StreamId(id), bytes, fin) =>
        if id == stream {
          result.push((bytes, fin))
        }
      _ => ()
    }
  }
  result
}

///|
fn replay_send_streams(
  calls : Array[@test_support.TransportCall],
) -> Array[Int64] {
  let result : Array[Int64] = []
  for call in calls {
    match call {
      Send(StreamId(id), _, _) => result.push(id)
      _ => ()
    }
  }
  result
}

///|
fn replay_aborts_on(
  calls : Array[@test_support.TransportCall],
  stream : Int64,
) -> Array[UInt64] {
  let result : Array[UInt64] = []
  for call in calls {
    match call {
      AbortSend(StreamId(id), code) => if id == stream { result.push(code) }
      _ => ()
    }
  }
  result
}

///|
fn replay_stop_receiving_on(
  calls : Array[@test_support.TransportCall],
  stream : Int64,
) -> Array[UInt64] {
  let result : Array[UInt64] = []
  for call in calls {
    match call {
      StopReceiving(StreamId(id), code) => if id == stream { result.push(code) }
      _ => ()
    }
  }
  result
}

///|
fn replay_open_purposes(
  calls : Array[@test_support.TransportCall],
) -> Array[@session.StreamPurpose] {
  let result : Array[@session.StreamPurpose] = []
  for call in calls {
    match call {
      OpenStream(_, purpose) => result.push(purpose)
      _ => ()
    }
  }
  result
}

///|
fn replay_data_frames(
  objects : Array[@protocol.FetchObject],
  descending : Bool,
) -> Array[(Bytes, Bool)] {
  let encoder = @protocol.FetchDataEncoder::new(
    if descending {
      Descending
    } else {
      Ascending
    },
  )
  let frames : Array[(Bytes, Bool)] = []
  for object in objects {
    frames.push((encoder.encode(FetchDataObject(object)).unwrap(), false))
  }
  frames.push((b"", true))
  frames
}

///|
fn replay_fill_objects() -> Array[@protocol.FetchObject] {
  [
    history_test_object(0UL, 0UL, b"a"),
    history_test_object(0UL, 1UL, b"bb"),
    history_test_object(1UL, 0UL, b"ccc"),
    history_test_object(1UL, 2UL, b"dddd"),
  ]
}

///|
fn replay_fill_descending_objects() -> Array[@protocol.FetchObject] {
  [
    history_test_object(1UL, 0UL, b"ccc"),
    history_test_object(1UL, 2UL, b"dddd"),
    history_test_object(0UL, 0UL, b"a"),
    history_test_object(0UL, 1UL, b"bb"),
  ]
}

///|
fn replay_fill_history(track : @protocol.TrackName) -> TrackHistory raise {
  let history = TrackHistory::new()
  for object in replay_fill_objects() {
    assert_true(history.append(track, object))
  }
  history
}

///|
fn replay_fetch_ok_bytes(end_location : @protocol.FetchLocation) -> Bytes {
  @protocol.encode_fetch_ok({
    end_of_track: 0,
    end_location,
    parameters: [],
    track_properties: b"",
  }).unwrap()
}

///|
fn replay_request_error_bytes(code : UInt64) -> Bytes {
  @protocol.encode_request_error({
    code,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }).unwrap()
}

///|
test "ReplayResponder answers a peer FETCH from history and retries after the data stream opens" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  ignore(harness.register_track(track))
  let history = TrackHistory::new()
  let objects = [
    history_test_object(0UL, 0UL, b"a"),
    history_test_object(0UL, 1UL, b"bb"),
    history_test_object(1UL, 0UL, b"ccc"),
    history_test_object(1UL, 2UL, b"dddd"),
  ]
  for object in objects {
    assert_true(history.append(track, object))
  }
  let responder = ReplayResponder::new(history)
  harness.peer_fetch(30, 2UL, track, [LocationFilter(AbsoluteStart(0UL, 0UL))])
  assert_eq(harness.handle_notices(responder), 1)
  assert_eq(responder.pending_fetches(), 1)
  let calls = harness.transport.take_calls()
  assert_eq(replay_sends_on(calls, 30), [
    (replay_fetch_ok_bytes({ group: 1UL, object: 2UL, }), false),
  ])
  assert_eq(replay_open_purposes(calls), [FetchData(RequestId(2UL))])
  responder.poll(harness.ops)
  assert_eq(responder.pending_fetches(), 1)
  assert_eq(harness.transport.take_calls(), [])
  assert_true(harness.transport.complete_open(Opened(StreamId(50))))
  let header_calls = harness.transport.take_calls()
  assert_eq(replay_sends_on(header_calls, 50), [
    (@protocol.encode_fetch_header({ request_id: 2UL, }), false),
  ])
  responder.poll(harness.ops)
  assert_eq(responder.pending_fetches(), 0)
  let sent = replay_sends_on(harness.transport.take_calls(), 50)
  assert_eq(sent, replay_data_frames(objects, false))
}

///|
test "ReplayResponder accepts a known SUBSCRIBE and rejects an unknown track" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  let missing = history_test_track(b"missing")
  let (_, track_alias) = harness.register_track(track)
  let history = TrackHistory::new()
  assert_true(history.append(track, history_test_object(0UL, 0UL, b"a")))
  let responder = ReplayResponder::new(history)
  harness.peer_subscribe(40, 2UL, track)
  assert_eq(harness.handle_notices(responder), 1)
  let expected = @protocol.encode_subscribe_ok({
    track_alias: track_alias.to_uint64(),
    parameters: [],
    properties: b"",
  }).unwrap()
  assert_eq(replay_sends_on(harness.transport.take_calls(), 40), [
    (expected, false),
  ])
  harness.peer_subscribe(42, 4UL, missing)
  assert_eq(harness.handle_notices(responder), 1)
  assert_eq(replay_sends_on(harness.transport.take_calls(), 42), [
    (replay_request_error_bytes(0x10UL), true),
  ])
  assert_false(
    responder.handle_notice(
      Control(HandshakeCompleteNotice({ options: [], })),
      harness.ops,
    ),
  )
}

///|
test "ReplayResponder leaves subscriptions pending when accept_subscriptions is false" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  ignore(harness.register_track(track))
  let history = TrackHistory::new()
  assert_true(history.append(track, history_test_object(0UL, 0UL, b"a")))
  let responder = ReplayResponder::new(history, config={
    ..ReplayResponderConfig::default(),
    accept_subscriptions: false,
  })
  harness.peer_subscribe(40, 2UL, track)
  assert_eq(harness.handle_notices(responder), 0)
  assert_eq(harness.transport.take_calls(), [])
  let update = @session.InboundRequestUpdate::new(
    RequestId(2UL),
    RequestId(4UL),
    StreamId(40),
  )
  assert_false(
    responder.handle_notice(
      Subscribe(PeerSubscriptionUpdateRequestedNotice(update, [], [])),
      harness.ops,
    ),
  )
  harness.peer_fetch(30, 6UL, track, [LocationFilter(AbsoluteStart(0UL, 0UL))])
  assert_eq(harness.handle_notices(responder), 1)
  assert_eq(replay_sends_on(harness.transport.take_calls(), 30), [
    (replay_fetch_ok_bytes({ group: 0UL, object: 0UL, }), false),
  ])
}

///|
test "ReplayResponder accepts a SUBSCRIPTION UPDATE and rejects a removed track" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  ignore(harness.register_track(track))
  let history = TrackHistory::new()
  assert_true(history.append(track, history_test_object(0UL, 0UL, b"a")))
  assert_true(history.append(track, history_test_object(1UL, 2UL, b"bb")))
  let responder = ReplayResponder::new(history)
  harness.peer_subscribe(40, 2UL, track)
  assert_eq(harness.handle_notices(responder), 1)
  ignore(harness.transport.take_calls())
  harness.peer_update(40, 4UL, [])
  assert_eq(harness.handle_notices(responder), 1)
  let expected = @protocol.encode_request_ok(
    { parameters: [LargestObject(1UL, 2UL)], properties: b"", },
    RequestUpdate,
  ).unwrap()
  assert_eq(replay_sends_on(harness.transport.take_calls(), 40), [
    (expected, false),
  ])
  history.remove(track)
  harness.peer_update(40, 6UL, [])
  assert_eq(harness.handle_notices(responder), 1)
  let sends = replay_sends_on(harness.transport.take_calls(), 40)
  assert_true(sends.length() >= 1)
  assert_eq(sends[0], (replay_request_error_bytes(0x10UL), false))
}

///|
test "ReplayResponder rejects unknown tracks and FETCH ranges after the latest object" {
  let harness = ReplayHarness::new()
  let known = history_test_track(b"video")
  let missing = history_test_track(b"missing")
  let history = TrackHistory::new()
  assert_true(history.append(known, history_test_object(0UL, 0UL, b"a")))
  let responder = ReplayResponder::new(history)
  harness.peer_fetch(30, 2UL, missing, [LocationFilter(AbsoluteStart(0UL, 0UL))])
  assert_eq(harness.handle_notices(responder), 1)
  assert_eq(replay_sends_on(harness.transport.take_calls(), 30), [
    (replay_request_error_bytes(0x10UL), true),
  ])
  harness.peer_fetch(32, 4UL, known, [LocationFilter(AbsoluteStart(5UL, 0UL))])
  assert_eq(harness.handle_notices(responder), 1)
  assert_eq(replay_sends_on(harness.transport.take_calls(), 32), [
    (replay_request_error_bytes(0x11UL), true),
  ])
  assert_eq(responder.pending_fetches(), 0)
}

///|
test "ReplayResponder serves a descending FETCH in group-descending order" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  let history = TrackHistory::new()
  let objects = [
    history_test_object(0UL, 0UL, b"a"),
    history_test_object(0UL, 1UL, b"bb"),
    history_test_object(1UL, 0UL, b"ccc"),
    history_test_object(2UL, 0UL, b"dddd"),
  ]
  for object in objects {
    assert_true(history.append(track, object))
  }
  let responder = ReplayResponder::new(history)
  harness.peer_fetch(30, 2UL, track, [
    LocationFilter(AbsoluteStart(0UL, 0UL)),
    GroupOrder(Descending),
  ])
  assert_eq(harness.handle_notices(responder), 1)
  assert_eq(replay_sends_on(harness.transport.take_calls(), 30), [
    (replay_fetch_ok_bytes({ group: 2UL, object: 0UL, }), false),
  ])
  assert_true(harness.transport.complete_open(Opened(StreamId(50))))
  assert_eq(replay_sends_on(harness.transport.take_calls(), 50), [
    (@protocol.encode_fetch_header({ request_id: 2UL, }), false),
  ])
  responder.poll(harness.ops)
  assert_eq(responder.pending_fetches(), 0)
  let expected_objects = history.range(
    track,
    { group: 0UL, object: 0UL, },
    { group: 0xffffffffffffffffUL, object: 0UL, },
    descending=true,
  )
  assert_eq(
    replay_sends_on(harness.transport.take_calls(), 50),
    replay_data_frames(expected_objects, true),
  )
}

///|
test "ReplayResponder rejects FETCH before accepting when queue limits are exceeded" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  let history = TrackHistory::new()
  assert_true(history.append(track, history_test_object(0UL, 0UL, b"a")))
  assert_true(history.append(track, history_test_object(0UL, 1UL, b"bb")))
  let object_limit = ReplayResponder::new(history, config={
    ..ReplayResponderConfig::default(),
    max_pending_objects: 1UL,
  })
  harness.peer_fetch(30, 2UL, track, [LocationFilter(AbsoluteStart(0UL, 0UL))])
  assert_eq(harness.handle_notices(object_limit), 1)
  assert_eq(replay_sends_on(harness.transport.take_calls(), 30), [
    (replay_request_error_bytes(0x9UL), true),
  ])
  assert_eq(object_limit.pending_fetches(), 0)
  let byte_limit = ReplayResponder::new(history, config={
    ..ReplayResponderConfig::default(),
    max_pending_bytes: 2UL,
  })
  harness.peer_fetch(32, 4UL, track, [LocationFilter(AbsoluteStart(0UL, 0UL))])
  assert_eq(harness.handle_notices(byte_limit), 1)
  assert_eq(replay_sends_on(harness.transport.take_calls(), 32), [
    (replay_request_error_bytes(0x9UL), true),
  ])
  let zero_byte_limit = ReplayResponder::new(history, config={
    ..ReplayResponderConfig::default(),
    max_pending_bytes: 0UL,
  })
  harness.peer_fetch(34, 6UL, track, [LocationFilter(AbsoluteStart(0UL, 0UL))])
  assert_eq(harness.handle_notices(zero_byte_limit), 1)
  assert_eq(replay_sends_on(harness.transport.take_calls(), 34), [
    (replay_request_error_bytes(0x9UL), true),
  ])
  let fetch_limit = ReplayResponder::new(history, config={
    ..ReplayResponderConfig::default(),
    max_pending_fetches: 1UL,
  })
  harness.peer_fetch(36, 8UL, track, [LocationFilter(AbsoluteStart(0UL, 0UL))])
  assert_eq(harness.handle_notices(fetch_limit), 1)
  assert_eq(replay_sends_on(harness.transport.take_calls(), 36), [
    (replay_fetch_ok_bytes({ group: 0UL, object: 1UL, }), false),
  ])
  assert_eq(fetch_limit.pending_fetches(), 1)
  harness.peer_fetch(38, 10UL, track, [LocationFilter(AbsoluteStart(0UL, 0UL))])
  assert_eq(harness.handle_notices(fetch_limit), 1)
  assert_eq(replay_sends_on(harness.transport.take_calls(), 38), [
    (replay_request_error_bytes(0x9UL), true),
  ])
  assert_eq(fetch_limit.pending_fetches(), 1)
  fetch_limit.clear(harness.ops)
  assert_eq(fetch_limit.pending_fetches(), 0)
  ignore(harness.transport.take_calls())
  fetch_limit.poll(harness.ops)
  assert_eq(harness.transport.take_calls(), [])
}

///|
test "ReplayResponder serves a fill fetch opened by SUBSCRIBE" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  let (publisher, track_alias) = harness.register_track(track)
  assert_true(
    harness.ops.set_largest_published_location(publisher, 1UL, 2UL) is Ok(_),
  )
  let history = TrackHistory::new()
  let objects = [
    history_test_object(0UL, 0UL, b"a"),
    history_test_object(0UL, 1UL, b"bb"),
    history_test_object(1UL, 0UL, b"ccc"),
    history_test_object(1UL, 2UL, b"dddd"),
  ]
  for object in objects {
    assert_true(history.append(track, object))
  }
  let responder = ReplayResponder::new(history)
  harness.peer_subscribe(40, 2UL, track, parameters=[
    FillParameters([LocationFilter(AbsoluteStart(0UL, 0UL))]),
  ])
  assert_eq(harness.handle_notices(responder), 1)
  let calls = harness.transport.take_calls()
  let expected_subscribe = @protocol.encode_subscribe_ok({
    track_alias: track_alias.to_uint64(),
    parameters: [LargestObject(1UL, 2UL)],
    properties: b"",
  }).unwrap()
  assert_eq(replay_sends_on(calls, 40), [(expected_subscribe, false)])
  assert_eq(replay_open_purposes(calls), [FetchData(RequestId(2UL))])
  assert_eq(responder.pending_fetches(), 1)
  assert_eq(
    harness.ops.fill_fetch_bounds(RequestId(2UL)),
    Some(({ group: 0UL, object: 0UL, }, { group: 1UL, object: 3UL, })),
  )
  assert_true(harness.transport.complete_open(Opened(StreamId(50))))
  assert_eq(replay_sends_on(harness.transport.take_calls(), 50), [
    (@protocol.encode_fetch_header({ request_id: 2UL, }), false),
  ])
  responder.poll(harness.ops)
  assert_eq(responder.pending_fetches(), 0)
  assert_eq(
    replay_sends_on(harness.transport.take_calls(), 50),
    replay_data_frames(objects, false),
  )
}

///|
test "ReplayResponder finishes an empty fill fetch after its data stream opens" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  let (publisher, _) = harness.register_track(track)
  assert_true(
    harness.ops.set_largest_published_location(publisher, 5UL, 0UL) is Ok(_),
  )
  let history = TrackHistory::new()
  assert_true(history.append(track, history_test_object(5UL, 0UL, b"a")))
  let responder = ReplayResponder::new(history)
  harness.peer_subscribe(40, 2UL, track, parameters=[
    FillParameters([LocationFilter(AbsoluteRange(0UL, 0UL, 0UL, 1UL))]),
  ])
  assert_eq(harness.handle_notices(responder), 1)
  assert_eq(responder.pending_fetches(), 1)
  assert_eq(
    harness.ops.fill_fetch_bounds(RequestId(2UL)),
    Some(({ group: 0UL, object: 0UL, }, { group: 0UL, object: 2UL, })),
  )
  ignore(harness.transport.take_calls())
  responder.poll(harness.ops)
  assert_eq(responder.pending_fetches(), 1)
  assert_eq(harness.transport.take_calls(), [])
  assert_true(harness.transport.complete_open(Opened(StreamId(50))))
  assert_eq(replay_sends_on(harness.transport.take_calls(), 50), [
    (@protocol.encode_fetch_header({ request_id: 2UL, }), false),
  ])
  responder.poll(harness.ops)
  assert_eq(responder.pending_fetches(), 0)
  assert_eq(replay_sends_on(harness.transport.take_calls(), 50), [(b"", true)])
}

///|
test "ReplayResponder serves a fill fetch opened by REQUEST_UPDATE" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  ignore(harness.register_track(track))
  let history = TrackHistory::new()
  let objects = [
    history_test_object(0UL, 0UL, b"a"),
    history_test_object(0UL, 1UL, b"bb"),
    history_test_object(1UL, 0UL, b"ccc"),
    history_test_object(1UL, 2UL, b"dddd"),
  ]
  for object in objects {
    assert_true(history.append(track, object))
  }
  let responder = ReplayResponder::new(history)
  harness.peer_subscribe(40, 2UL, track)
  assert_eq(harness.handle_notices(responder), 1)
  ignore(harness.transport.take_calls())
  harness.peer_update(40, 4UL, [
    FillParameters([LocationFilter(AbsoluteStart(0UL, 0UL))]),
  ])
  assert_eq(harness.handle_notices(responder), 1)
  let calls = harness.transport.take_calls()
  let expected_ok = @protocol.encode_request_ok(
    { parameters: [LargestObject(1UL, 2UL)], properties: b"", },
    RequestUpdate,
  ).unwrap()
  assert_eq(replay_sends_on(calls, 40), [(expected_ok, false)])
  assert_eq(replay_open_purposes(calls), [FetchData(RequestId(4UL))])
  assert_eq(responder.pending_fetches(), 1)
  assert_eq(
    harness.ops.fill_fetch_bounds(RequestId(4UL)),
    Some(({ group: 0UL, object: 0UL, }, { group: 1UL, object: 3UL, })),
  )
  assert_true(harness.transport.complete_open(Opened(StreamId(50))))
  assert_eq(replay_sends_on(harness.transport.take_calls(), 50), [
    (@protocol.encode_fetch_header({ request_id: 4UL, }), false),
  ])
  responder.poll(harness.ops)
  assert_eq(responder.pending_fetches(), 0)
  assert_eq(
    replay_sends_on(harness.transport.take_calls(), 50),
    replay_data_frames(objects, false),
  )
}

///|
test "ReplayResponder poll waits for backpressure to clear and resumes" {
  let harness = ReplayHarness::new(config={
    ..@driver.SessionDriverConfig::default(),
    max_pending_actions: 1,
  })
  let track = history_test_track(b"video")
  let history = TrackHistory::new()
  let objects = [
    history_test_object(0UL, 0UL, b"a"),
    history_test_object(0UL, 1UL, b"bb"),
  ]
  for object in objects {
    assert_true(history.append(track, object))
  }
  let responder = ReplayResponder::new(history)
  harness.transport.script_send(Retry)
  harness.peer_fetch(30, 2UL, track, [LocationFilter(AbsoluteStart(0UL, 0UL))])
  assert_eq(harness.handle_notices(responder), 1)
  assert_eq(responder.pending_fetches(), 1)
  assert_true(harness.driver.backpressured())
  assert_true(harness.ops.backpressured())
  let blocked_calls = harness.transport.take_calls()
  assert_eq(replay_open_purposes(blocked_calls), [])
  responder.poll(harness.ops)
  assert_eq(responder.pending_fetches(), 1)
  assert_eq(harness.transport.take_calls(), [])
  harness.driver.pump()
  assert_false(harness.driver.backpressured())
  let resumed_calls = harness.transport.take_calls()
  assert_eq(replay_sends_on(resumed_calls, 30), [
    (replay_fetch_ok_bytes({ group: 0UL, object: 1UL, }), false),
  ])
  assert_eq(replay_open_purposes(resumed_calls), [FetchData(RequestId(2UL))])
  assert_true(harness.transport.complete_open(Opened(StreamId(50))))
  assert_eq(replay_sends_on(harness.transport.take_calls(), 50), [
    (@protocol.encode_fetch_header({ request_id: 2UL, }), false),
  ])
  responder.poll(harness.ops)
  assert_eq(responder.pending_fetches(), 0)
  assert_eq(
    replay_sends_on(harness.transport.take_calls(), 50),
    replay_data_frames(objects, false),
  )
}

///|
test "ReplayResponder poll does nothing after the session closes" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  let history = TrackHistory::new()
  assert_true(history.append(track, history_test_object(0UL, 0UL, b"a")))
  let responder = ReplayResponder::new(history)
  harness.peer_fetch(30, 2UL, track, [LocationFilter(AbsoluteStart(0UL, 0UL))])
  assert_eq(harness.handle_notices(responder), 1)
  assert_eq(responder.pending_fetches(), 1)
  ignore(harness.transport.take_calls())
  assert_true(harness.ops.close(0UL, b"") is Ok(_))
  assert_true(harness.ops.is_closed())
  ignore(harness.transport.take_calls())
  responder.poll(harness.ops)
  assert_eq(responder.pending_fetches(), 1)
  assert_eq(harness.transport.take_calls(), [])
}

///|
test "ReplayResponder sends queued responses in insertion order" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  let history = TrackHistory::new()
  assert_true(history.append(track, history_test_object(0UL, 0UL, b"a")))
  assert_true(history.append(track, history_test_object(0UL, 1UL, b"bb")))
  let responder = ReplayResponder::new(history)
  harness.peer_fetch(30, 2UL, track, [LocationFilter(AbsoluteStart(0UL, 0UL))])
  harness.peer_fetch(32, 4UL, track, [LocationFilter(AbsoluteStart(0UL, 0UL))])
  assert_eq(harness.handle_notices(responder), 2)
  assert_eq(responder.pending_fetches(), 2)
  ignore(harness.transport.take_calls())
  assert_true(harness.transport.complete_open(Opened(StreamId(50))))
  assert_true(harness.transport.complete_open(Opened(StreamId(51))))
  let header_calls = harness.transport.take_calls()
  assert_eq(replay_sends_on(header_calls, 50), [
    (@protocol.encode_fetch_header({ request_id: 2UL, }), false),
  ])
  assert_eq(replay_sends_on(header_calls, 51), [
    (@protocol.encode_fetch_header({ request_id: 4UL, }), false),
  ])
  responder.poll(harness.ops)
  assert_eq(responder.pending_fetches(), 0)
  assert_eq(replay_send_streams(harness.transport.take_calls()), [
    50L, 50L, 50L, 51L, 51L, 51L,
  ])
}

///|
test "ReplayResponder aborts an unopened fill fetch stream when pending limits would be exceeded" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  let (publisher, _) = harness.register_track(track)
  assert_true(
    harness.ops.set_largest_published_location(publisher, 1UL, 2UL) is Ok(_),
  )
  let history = TrackHistory::new()
  let objects = [
    history_test_object(0UL, 0UL, b"a"),
    history_test_object(0UL, 1UL, b"bb"),
    history_test_object(1UL, 0UL, b"ccc"),
    history_test_object(1UL, 2UL, b"dddd"),
  ]
  for object in objects {
    assert_true(history.append(track, object))
  }
  let responder = ReplayResponder::new(history, config={
    ..ReplayResponderConfig::default(),
    max_pending_objects: 1UL,
  })
  harness.peer_subscribe(40, 2UL, track, parameters=[
    FillParameters([LocationFilter(AbsoluteStart(0UL, 0UL))]),
  ])
  assert_eq(harness.handle_notices(responder), 1)
  assert_eq(responder.pending_fetches(), 0)
  assert_eq(responder.pending_objects, 0)
  assert_eq(responder.pending_bytes, 0UL)
  let before_open = harness.transport.take_calls()
  assert_eq(replay_aborts_on(before_open, 50), [])
  assert_eq(replay_sends_on(before_open, 50), [])
  assert_true(harness.transport.complete_open(Opened(StreamId(50))))
  let after_open = harness.transport.take_calls()
  assert_eq(replay_aborts_on(after_open, 50), [0x9UL])
  assert_eq(replay_sends_on(after_open, 50), [])
  responder.poll(harness.ops)
  assert_eq(responder.pending_fetches(), 0)
  assert_eq(responder.pending_objects, 0)
  assert_eq(responder.pending_bytes, 0UL)
  assert_eq(harness.transport.take_calls(), [])
}

///|
test "ReplayResponder accepts a valid empty FETCH range and finishes with an empty stream" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  let history = TrackHistory::new()
  assert_true(history.append(track, history_test_object(5UL, 0UL, b"a")))
  let responder = ReplayResponder::new(history, config={
    ..ReplayResponderConfig::default(),
    max_pending_bytes: 0UL,
  })
  harness.peer_fetch(30, 2UL, track, [
    LocationFilter(AbsoluteRange(0UL, 0UL, 0UL, 0UL)),
  ])
  assert_eq(harness.handle_notices(responder), 1)
  assert_eq(responder.pending_fetches(), 1)
  let calls = harness.transport.take_calls()
  assert_eq(replay_sends_on(calls, 30), [
    (replay_fetch_ok_bytes({ group: 0UL, object: 0UL, }), false),
  ])
  assert_eq(replay_open_purposes(calls), [FetchData(RequestId(2UL))])
  assert_true(harness.transport.complete_open(Opened(StreamId(50))))
  assert_eq(replay_sends_on(harness.transport.take_calls(), 50), [
    (@protocol.encode_fetch_header({ request_id: 2UL, }), false),
  ])
  responder.poll(harness.ops)
  assert_eq(responder.pending_fetches(), 0)
  assert_eq(replay_sends_on(harness.transport.take_calls(), 50), [(b"", true)])
}

///|
test "ReplayResponder applies range filters before accounting for a FETCH response" {
  let harness = ReplayHarness::new(
    setup={
      options: [
        {
          kind: @protocol.setup_option_max_filter_ranges,
          value: Integer(64UL),
        },
      ],
    },
    session_setup={
      options: [
        {
          kind: @protocol.setup_option_max_filter_ranges,
          value: Integer(64UL),
        },
      ],
    },
  )
  let track = history_test_track(b"video")
  let history = TrackHistory::new()
  assert_true(history.append(track, history_test_object(0UL, 0UL, b"a")))
  assert_true(history.append(track, history_test_object(0UL, 1UL, b"bb")))
  let responder = ReplayResponder::new(history, config={
    ..ReplayResponderConfig::default(),
    max_pending_bytes: 0UL,
  })
  harness.peer_fetch(30, 2UL, track, [
    LocationFilter(AbsoluteRange(0UL, 0UL, 0UL, 1UL)),
    ObjectIdFilter({
      set_id: Some(1),
      property_type: None,
      ranges: [{ start: 5UL, end: None, }],
    }),
  ])
  assert_eq(harness.handle_notices(responder), 1)
  assert_eq(responder.pending_fetches(), 1)
  assert_eq(responder.pending_objects, 0UL)
  assert_eq(responder.pending_bytes, 0UL)
  let calls = harness.transport.take_calls()
  assert_eq(replay_sends_on(calls, 30), [
    (replay_fetch_ok_bytes({ group: 0UL, object: 1UL, }), false),
  ])
  assert_true(harness.transport.complete_open(Opened(StreamId(50))))
  assert_eq(replay_sends_on(harness.transport.take_calls(), 50), [
    (@protocol.encode_fetch_header({ request_id: 2UL, }), false),
  ])
  responder.poll(harness.ops)
  assert_eq(responder.pending_fetches(), 0)
  assert_eq(replay_sends_on(harness.transport.take_calls(), 50), [(b"", true)])
}

///|
test "ReplayResponder treats zero pending limits as zero capacity" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  let history = TrackHistory::new()
  assert_true(history.append(track, history_test_object(0UL, 0UL, b"a")))
  let zero_fetches = ReplayResponder::new(history, config={
    ..ReplayResponderConfig::default(),
    max_pending_fetches: 0UL,
  })
  harness.peer_fetch(30, 2UL, track, [LocationFilter(AbsoluteStart(0UL, 0UL))])
  assert_eq(harness.handle_notices(zero_fetches), 1)
  assert_eq(harness.transport.take_calls(), [
    Send(StreamId(30), replay_request_error_bytes(0x9UL), true),
  ])
  let zero_objects = ReplayResponder::new(history, config={
    ..ReplayResponderConfig::default(),
    max_pending_objects: 0UL,
  })
  harness.peer_fetch(32, 4UL, track, [LocationFilter(AbsoluteStart(0UL, 0UL))])
  assert_eq(harness.handle_notices(zero_objects), 1)
  assert_eq(harness.transport.take_calls(), [
    Send(StreamId(32), replay_request_error_bytes(0x9UL), true),
  ])
}

///|
test "ReplayResponder inherits GroupOrder from SUBSCRIBE parameters for a fill fetch" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  let (publisher, _) = harness.register_track(track)
  assert_true(
    harness.ops.set_largest_published_location(publisher, 1UL, 2UL) is Ok(_),
  )
  let responder = ReplayResponder::new(replay_fill_history(track))
  harness.peer_subscribe(40, 2UL, track, parameters=[
    GroupOrder(Descending),
    FillParameters([LocationFilter(AbsoluteStart(0UL, 0UL))]),
  ])
  assert_eq(harness.handle_notices(responder), 1)
  ignore(harness.transport.take_calls())
  assert_true(harness.transport.complete_open(Opened(StreamId(50))))
  assert_eq(replay_sends_on(harness.transport.take_calls(), 50), [
    (@protocol.encode_fetch_header({ request_id: 2UL, }), false),
  ])
  responder.poll(harness.ops)
  assert_eq(responder.pending_fetches(), 0)
  assert_eq(
    replay_sends_on(harness.transport.take_calls(), 50),
    replay_data_frames(replay_fill_descending_objects(), true),
  )
}

///|
test "ReplayResponder lets inner FILL_PARAMETERS GroupOrder override SUBSCRIBE parameters" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  let (publisher, _) = harness.register_track(track)
  assert_true(
    harness.ops.set_largest_published_location(publisher, 1UL, 2UL) is Ok(_),
  )
  let responder = ReplayResponder::new(replay_fill_history(track))
  harness.peer_subscribe(40, 2UL, track, parameters=[
    GroupOrder(Ascending),
    FillParameters([
      LocationFilter(AbsoluteStart(0UL, 0UL)),
      GroupOrder(Descending),
    ]),
  ])
  assert_eq(harness.handle_notices(responder), 1)
  ignore(harness.transport.take_calls())
  assert_true(harness.transport.complete_open(Opened(StreamId(50))))
  assert_eq(replay_sends_on(harness.transport.take_calls(), 50), [
    (@protocol.encode_fetch_header({ request_id: 2UL, }), false),
  ])
  responder.poll(harness.ops)
  assert_eq(responder.pending_fetches(), 0)
  assert_eq(
    replay_sends_on(harness.transport.take_calls(), 50),
    replay_data_frames(replay_fill_descending_objects(), true),
  )
}

///|
test "ReplayResponder lets inner FILL_PARAMETERS GroupOrder override REQUEST_UPDATE parameters" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  let (publisher, _) = harness.register_track(track)
  assert_true(
    harness.ops.set_largest_published_location(publisher, 1UL, 2UL) is Ok(_),
  )
  let responder = ReplayResponder::new(replay_fill_history(track))
  harness.peer_subscribe(40, 2UL, track, parameters=[GroupOrder(Ascending)])
  assert_eq(harness.handle_notices(responder), 1)
  ignore(harness.transport.take_calls())
  harness.peer_update(40, 4UL, [
    FillParameters([
      LocationFilter(AbsoluteStart(0UL, 0UL)),
      GroupOrder(Descending),
    ]),
  ])
  assert_eq(harness.handle_notices(responder), 1)
  let calls = harness.transport.take_calls()
  assert_eq(replay_open_purposes(calls), [FetchData(RequestId(4UL))])
  assert_true(harness.transport.complete_open(Opened(StreamId(50))))
  assert_eq(replay_sends_on(harness.transport.take_calls(), 50), [
    (@protocol.encode_fetch_header({ request_id: 4UL, }), false),
  ])
  responder.poll(harness.ops)
  assert_eq(responder.pending_fetches(), 0)
  assert_eq(
    replay_sends_on(harness.transport.take_calls(), 50),
    replay_data_frames(replay_fill_descending_objects(), true),
  )
}

///|
test "ReplayResponder inherits GroupOrder from REQUEST_UPDATE effective parameters for a fill fetch" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  let (publisher, _) = harness.register_track(track)
  assert_true(
    harness.ops.set_largest_published_location(publisher, 1UL, 2UL) is Ok(_),
  )
  let responder = ReplayResponder::new(replay_fill_history(track))
  harness.peer_subscribe(40, 2UL, track, parameters=[GroupOrder(Descending)])
  assert_eq(harness.handle_notices(responder), 1)
  ignore(harness.transport.take_calls())
  harness.peer_update(40, 4UL, [
    FillParameters([LocationFilter(AbsoluteStart(0UL, 0UL))]),
  ])
  assert_eq(harness.handle_notices(responder), 1)
  let calls = harness.transport.take_calls()
  assert_eq(replay_open_purposes(calls), [FetchData(RequestId(4UL))])
  assert_true(harness.transport.complete_open(Opened(StreamId(50))))
  assert_eq(replay_sends_on(harness.transport.take_calls(), 50), [
    (@protocol.encode_fetch_header({ request_id: 4UL, }), false),
  ])
  responder.poll(harness.ops)
  assert_eq(responder.pending_fetches(), 0)
  assert_eq(
    replay_sends_on(harness.transport.take_calls(), 50),
    replay_data_frames(replay_fill_descending_objects(), true),
  )
}

///|
test "ReplayResponder cancels a standalone fetch stream when send_fetch_object fails" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  let history = TrackHistory::new()
  assert_true(history.append(track, history_test_object(0UL, 0UL, b"a")))
  assert_true(history.append(track, history_test_object(0UL, 1UL, b"bb")))
  let responder = ReplayResponder::new(history)
  harness.peer_fetch(30, 2UL, track, [LocationFilter(AbsoluteStart(0UL, 0UL))])
  assert_eq(harness.handle_notices(responder), 1)
  ignore(harness.transport.take_calls())
  assert_true(harness.transport.complete_open(Opened(StreamId(50))))
  ignore(harness.transport.take_calls())
  ignore(harness.driver.receive(SendStopped(StreamId(50), 0UL)))
  ignore(harness.driver.take_notices())
  let stop_calls = harness.transport.take_calls()
  assert_eq(replay_aborts_on(stop_calls, 50), [0UL])
  responder.poll(harness.ops)
  assert_eq(responder.pending_fetches(), 0)
  assert_eq(responder.pending_objects, 0)
  assert_eq(responder.pending_bytes, 0UL)
  let calls = harness.transport.take_calls()
  assert_eq(replay_sends_on(calls, 50), [])
  assert_eq(replay_aborts_on(calls, 30), [])
  assert_eq(replay_stop_receiving_on(calls, 30), [1UL])
}

///|
test "ReplayResponder cancels a standalone fetch stream when finish_fetch fails" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  let history = TrackHistory::new()
  assert_true(history.append(track, history_test_object(5UL, 0UL, b"a")))
  let responder = ReplayResponder::new(history)
  harness.peer_fetch(30, 2UL, track, [
    LocationFilter(AbsoluteRange(0UL, 0UL, 0UL, 0UL)),
  ])
  assert_eq(harness.handle_notices(responder), 1)
  assert_eq(responder.pending_fetches(), 1)
  ignore(harness.transport.take_calls())
  assert_true(harness.transport.complete_open(Opened(StreamId(50))))
  ignore(harness.transport.take_calls())
  ignore(harness.driver.receive(SendStopped(StreamId(50), 0UL)))
  ignore(harness.driver.take_notices())
  let stop_calls = harness.transport.take_calls()
  assert_eq(replay_aborts_on(stop_calls, 50), [0UL])
  responder.poll(harness.ops)
  assert_eq(responder.pending_fetches(), 0)
  assert_eq(responder.pending_objects, 0)
  assert_eq(responder.pending_bytes, 0UL)
  let calls = harness.transport.take_calls()
  assert_eq(replay_sends_on(calls, 50), [])
  assert_eq(replay_aborts_on(calls, 30), [])
  assert_eq(replay_stop_receiving_on(calls, 30), [1UL])
}

///|
test "ReplayResponder aborts a fill fetch stream when send_fetch_object fails" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  let (publisher, _) = harness.register_track(track)
  assert_true(
    harness.ops.set_largest_published_location(publisher, 0UL, 1UL) is Ok(_),
  )
  let history = TrackHistory::new()
  assert_true(history.append(track, history_test_object(0UL, 0UL, b"a")))
  assert_true(history.append(track, history_test_object(0UL, 1UL, b"bb")))
  let responder = ReplayResponder::new(history)
  harness.peer_subscribe(40, 2UL, track, parameters=[
    FillParameters([LocationFilter(AbsoluteStart(0UL, 0UL))]),
  ])
  assert_eq(harness.handle_notices(responder), 1)
  assert_eq(responder.pending_fetches(), 1)
  ignore(harness.transport.take_calls())
  assert_true(harness.transport.complete_open(Opened(StreamId(50))))
  ignore(harness.transport.take_calls())
  ignore(harness.driver.receive(SendStopped(StreamId(50), 0UL)))
  ignore(harness.driver.take_notices())
  let stop_calls = harness.transport.take_calls()
  assert_eq(replay_aborts_on(stop_calls, 50), [0UL])
  responder.poll(harness.ops)
  assert_eq(responder.pending_fetches(), 0)
  assert_eq(responder.pending_objects, 0)
  assert_eq(responder.pending_bytes, 0UL)
  let calls = harness.transport.take_calls()
  assert_eq(replay_sends_on(calls, 50), [])
}

///|
test "ReplayResponder aborts an already-open fill fetch stream when pending limits would be exceeded" {
  let harness = ReplaySyncHarness::new()
  let track = history_test_track(b"video")
  let (publisher, _) = harness.register_track(track)
  assert_true(
    harness.ops.set_largest_published_location(publisher, 1UL, 2UL) is Ok(_),
  )
  let responder = ReplayResponder::new(replay_fill_history(track), config={
    ..ReplayResponderConfig::default(),
    max_pending_objects: 1UL,
  })
  harness.peer_subscribe(40, 2UL, track, [
    FillParameters([LocationFilter(AbsoluteStart(0UL, 0UL))]),
  ])
  assert_eq(harness.handle_notices(responder), 1)
  assert_eq(responder.pending_fetches(), 0)
  assert_eq(responder.pending_objects, 0)
  assert_eq(responder.pending_bytes, 0UL)
  let calls = harness.transport.take_calls()
  assert_eq(replay_aborts_on(calls, 51), [0x9UL])
  assert_eq(replay_sends_on(calls, 51), [
    (@protocol.encode_fetch_header({ request_id: 2UL, }), false),
  ])
  responder.poll(harness.ops)
  assert_eq(responder.pending_fetches(), 0)
  assert_eq(harness.transport.take_calls(), [])
}

///|
test "ReplayResponder aborts a REQUEST_UPDATE fill fetch stream when pending limits would be exceeded" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  let (publisher, _) = harness.register_track(track)
  assert_true(
    harness.ops.set_largest_published_location(publisher, 1UL, 2UL) is Ok(_),
  )
  let responder = ReplayResponder::new(replay_fill_history(track), config={
    ..ReplayResponderConfig::default(),
    max_pending_objects: 1UL,
  })
  harness.peer_subscribe(40, 2UL, track)
  assert_eq(harness.handle_notices(responder), 1)
  ignore(harness.transport.take_calls())
  harness.peer_update(40, 4UL, [
    FillParameters([LocationFilter(AbsoluteStart(0UL, 0UL))]),
  ])
  assert_eq(harness.handle_notices(responder), 1)
  assert_eq(responder.pending_fetches(), 0)
  assert_eq(responder.pending_objects, 0)
  assert_eq(responder.pending_bytes, 0UL)
  ignore(harness.transport.take_calls())
  assert_true(harness.transport.complete_open(Opened(StreamId(50))))
  let after_open = harness.transport.take_calls()
  assert_eq(replay_aborts_on(after_open, 50), [0x9UL])
  assert_eq(replay_sends_on(after_open, 50), [])
}

///|
test "ReplayResponder resolves RelativeStart from history.latest without a local publisher" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  let responder = ReplayResponder::new(replay_fill_history(track))
  harness.peer_fetch(30, 2UL, track, [LocationFilter(RelativeStart(1UL))])
  assert_eq(harness.handle_notices(responder), 1)
  assert_eq(responder.pending_fetches(), 1)
  let calls = harness.transport.take_calls()
  assert_eq(replay_sends_on(calls, 30), [
    (replay_fetch_ok_bytes({ group: 1UL, object: 2UL, }), false),
  ])
  assert_eq(replay_open_purposes(calls), [FetchData(RequestId(2UL))])
  assert_true(harness.transport.complete_open(Opened(StreamId(50))))
  assert_eq(replay_sends_on(harness.transport.take_calls(), 50), [
    (@protocol.encode_fetch_header({ request_id: 2UL, }), false),
  ])
  responder.poll(harness.ops)
  assert_eq(responder.pending_fetches(), 0)
  let expected = [
    history_test_object(1UL, 0UL, b"ccc"),
    history_test_object(1UL, 2UL, b"dddd"),
  ]
  assert_eq(
    replay_sends_on(harness.transport.take_calls(), 50),
    replay_data_frames(expected, false),
  )
}

///|
test "ReplayResponder drops a fill fallback that exceeds max_pending_fetches when abort fails" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  let history = TrackHistory::new()
  assert_true(history.append(track, history_test_object(0UL, 0UL, b"a")))
  let responder = ReplayResponder::new(history, config={
    ..ReplayResponderConfig::default(),
    max_pending_fetches: 0UL,
  })
  let objects = [history_test_object(0UL, 0UL, b"a")]
  // The session has no fill fetch for this request ID, so abort_fetch fails.
  responder.queue_fill_response(
    RequestId(9UL),
    RequestId(9UL),
    objects,
    harness.ops,
  )
  assert_eq(responder.pending_fetches(), 0)
  assert_eq(responder.pending_objects, 0)
  assert_eq(responder.pending_bytes, 0UL)
  assert_eq(harness.transport.take_calls(), [])
}

///|
test "ReplayResponder queues an empty fill fallback when abort fails within max_pending_fetches" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  let history = TrackHistory::new()
  assert_true(history.append(track, history_test_object(0UL, 0UL, b"a")))
  let responder = ReplayResponder::new(history, config={
    ..ReplayResponderConfig::default(),
    max_pending_objects: 0UL,
  })
  let objects = [history_test_object(0UL, 0UL, b"a")]
  responder.queue_fill_response(
    RequestId(9UL),
    RequestId(9UL),
    objects,
    harness.ops,
  )
  assert_eq(responder.pending_fetches(), 1)
  assert_eq(responder.pending_objects, 0)
  assert_eq(responder.pending_bytes, 0UL)
}

///|
test "ReplayResponder rejects RelativeStart(0) and NextObject without a local publisher" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  let responder = ReplayResponder::new(replay_fill_history(track))
  harness.peer_fetch(30, 2UL, track, [LocationFilter(RelativeStart(0UL))])
  assert_eq(harness.handle_notices(responder), 1)
  assert_eq(replay_sends_on(harness.transport.take_calls(), 30), [
    (replay_request_error_bytes(0x11UL), true),
  ])
  harness.peer_fetch(32, 4UL, track, [LocationFilter(NextObject)])
  assert_eq(harness.handle_notices(responder), 1)
  assert_eq(replay_sends_on(harness.transport.take_calls(), 32), [
    (replay_request_error_bytes(0x11UL), true),
  ])
  assert_eq(responder.pending_fetches(), 0)
}

///|
test "ReplayResponder clear ends queued fetch streams before dropping responses" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  let (publisher, _) = harness.register_track(track)
  assert_true(
    harness.ops.set_largest_published_location(publisher, 0UL, 1UL) is Ok(_),
  )
  let history = TrackHistory::new()
  assert_true(history.append(track, history_test_object(0UL, 0UL, b"a")))
  assert_true(history.append(track, history_test_object(0UL, 1UL, b"bb")))
  let responder = ReplayResponder::new(history)
  harness.peer_subscribe(40, 2UL, track, parameters=[
    FillParameters([LocationFilter(AbsoluteStart(0UL, 0UL))]),
  ])
  assert_eq(harness.handle_notices(responder), 1)
  harness.peer_fetch(30, 4UL, track, [LocationFilter(AbsoluteStart(0UL, 0UL))])
  assert_eq(harness.handle_notices(responder), 1)
  assert_eq(responder.pending_fetches(), 2)
  assert_eq(responder.pending_objects, 4)
  assert_true(responder.pending_bytes > 0UL)
  ignore(harness.transport.take_calls())
  responder.clear(harness.ops)
  assert_eq(responder.pending_fetches(), 0)
  assert_eq(responder.pending_objects, 0)
  assert_eq(responder.pending_bytes, 0UL)
  ignore(harness.transport.take_calls())
  assert_true(harness.transport.complete_open(Opened(StreamId(50))))
  assert_true(harness.transport.complete_open(Opened(StreamId(51))))
  let calls = harness.transport.take_calls()
  assert_eq(replay_aborts_on(calls, 50), [1UL])
  assert_eq(replay_aborts_on(calls, 51), [1UL])
  assert_eq(replay_sends_on(calls, 50), [])
  assert_eq(replay_sends_on(calls, 51), [])
  responder.poll(harness.ops)
  assert_eq(responder.pending_fetches(), 0)
  assert_eq(harness.transport.take_calls(), [])
}

///|
test "ReplayResponder discards a queued response on PeerFetchResetNotice" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  let history = TrackHistory::new()
  assert_true(history.append(track, history_test_object(0UL, 0UL, b"a")))
  assert_true(history.append(track, history_test_object(0UL, 1UL, b"bb")))
  let responder = ReplayResponder::new(history)
  harness.peer_fetch(30, 2UL, track, [LocationFilter(AbsoluteStart(0UL, 0UL))])
  assert_eq(harness.handle_notices(responder), 1)
  assert_eq(responder.pending_fetches(), 1)
  ignore(harness.transport.take_calls())
  assert_true(harness.transport.complete_open(Opened(StreamId(50))))
  ignore(harness.transport.take_calls())
  ignore(harness.driver.receive(SendStopped(StreamId(50), 0UL)))
  let stop_calls = harness.transport.take_calls()
  assert_eq(replay_aborts_on(stop_calls, 50), [0UL])
  assert_eq(harness.handle_notices(responder), 1)
  assert_eq(responder.pending_fetches(), 0)
  assert_eq(responder.pending_objects, 0)
  assert_eq(responder.pending_bytes, 0UL)
  assert_eq(harness.transport.take_calls(), [])
}

///|
test "ReplayResponder discards a queued response on PeerFetchCancelledNotice" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  let history = TrackHistory::new()
  assert_true(history.append(track, history_test_object(0UL, 0UL, b"a")))
  assert_true(history.append(track, history_test_object(0UL, 1UL, b"bb")))
  let responder = ReplayResponder::new(history)
  harness.peer_fetch(30, 2UL, track, [LocationFilter(AbsoluteStart(0UL, 0UL))])
  assert_eq(harness.handle_notices(responder), 1)
  assert_eq(responder.pending_fetches(), 1)
  ignore(harness.transport.take_calls())
  assert_true(harness.ops.cancel_request(RequestId(2UL)) is Ok(_))
  ignore(harness.transport.take_calls())
  assert_eq(harness.handle_notices(responder), 1)
  assert_eq(responder.pending_fetches(), 0)
  assert_eq(responder.pending_objects, 0)
  assert_eq(responder.pending_bytes, 0UL)
  assert_eq(harness.transport.take_calls(), [])
}

///|
test "ReplayResponder keeps session fetch bounds for a relative FETCH after history advances" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  let (publisher, _) = harness.register_track(track)
  assert_true(
    harness.ops.set_largest_published_location(publisher, 1UL, 0UL) is Ok(_),
  )
  let history = TrackHistory::new()
  assert_true(history.append(track, history_test_object(1UL, 0UL, b"x")))
  let responder = ReplayResponder::new(history)
  harness.peer_fetch(30, 2UL, track, [LocationFilter(RelativeStart(1UL))])
  assert_true(history.append(track, history_test_object(5UL, 0UL, b"y")))
  assert_true(
    harness.ops.set_largest_published_location(publisher, 5UL, 0UL) is Ok(_),
  )
  assert_eq(harness.handle_notices(responder), 1)
  assert_eq(responder.pending_fetches(), 1)
  let calls = harness.transport.take_calls()
  assert_eq(replay_sends_on(calls, 30), [
    (replay_fetch_ok_bytes({ group: 1UL, object: 0UL, }), false),
  ])
  assert_eq(replay_open_purposes(calls), [FetchData(RequestId(2UL))])
  assert_true(harness.transport.complete_open(Opened(StreamId(50))))
  assert_eq(replay_sends_on(harness.transport.take_calls(), 50), [
    (@protocol.encode_fetch_header({ request_id: 2UL, }), false),
  ])
  responder.poll(harness.ops)
  assert_eq(responder.pending_fetches(), 0)
  let expected = [history_test_object(1UL, 0UL, b"x")]
  assert_eq(
    replay_sends_on(harness.transport.take_calls(), 50),
    replay_data_frames(expected, false),
  )
}

///|
test "ReplayResponder accepts RelativeStart(0) at the maximum group boundary" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  let max = 0xffffffffffffffffUL
  let history = TrackHistory::new()
  assert_true(history.append(track, history_test_object(max, 0UL, b"a")))
  assert_true(history.append(track, history_test_object(max, 1UL, b"bb")))
  assert_true(history.append(track, history_test_object(max, 2UL, b"ccc")))
  let responder = ReplayResponder::new(history)
  harness.peer_fetch(30, 2UL, track, [LocationFilter(RelativeStart(0UL))])
  assert_eq(harness.handle_notices(responder), 1)
  let calls = harness.transport.take_calls()
  assert_eq(replay_sends_on(calls, 30), [
    (replay_fetch_ok_bytes({ group: max, object: 2UL, }), false),
  ])
  assert_true(harness.transport.complete_open(Opened(StreamId(50))))
  assert_eq(replay_sends_on(harness.transport.take_calls(), 50), [
    (@protocol.encode_fetch_header({ request_id: 2UL, }), false),
  ])
  responder.poll(harness.ops)
  assert_eq(responder.pending_fetches(), 0)
  let expected = [
    history_test_object(max, 0UL, b"a"),
    history_test_object(max, 1UL, b"bb"),
    history_test_object(max, 2UL, b"ccc"),
  ]
  assert_eq(
    replay_sends_on(harness.transport.take_calls(), 50),
    replay_data_frames(expected, false),
  )
}

///|
test "ReplayResponder discards fill responses when the peer ends the subscription" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  let (publisher, _) = harness.register_track(track)
  assert_true(
    harness.ops.set_largest_published_location(publisher, 1UL, 2UL) is Ok(_),
  )
  let responder = ReplayResponder::new(replay_fill_history(track))
  harness.peer_subscribe(40, 2UL, track, parameters=[
    FillParameters([LocationFilter(AbsoluteStart(0UL, 0UL))]),
  ])
  assert_eq(harness.handle_notices(responder), 1)
  assert_eq(responder.pending_fetches(), 1)
  assert_eq(responder.pending_objects, 4)
  ignore(harness.transport.take_calls())
  ignore(harness.driver.receive(StreamReset(StreamId(40), 0UL)))
  ignore(harness.transport.take_calls())
  assert_eq(harness.handle_notices(responder), 1)
  assert_eq(responder.pending_fetches(), 0)
  assert_eq(responder.pending_objects, 0)
  assert_eq(responder.pending_bytes, 0UL)
  assert_eq(harness.transport.take_calls(), [])
  let ended : @session.SessionNotice = Subscribe(
    PeerSubscriptionEndedNotice(
      @session.InboundRequest::new(RequestId(2UL), StreamId(40)),
      track,
    ),
  )
  assert_false(responder.handle_notice(ended, harness.ops))
}

///|
test "ReplayResponder discards REQUEST_UPDATE fill responses owned by the ended subscription" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  let (publisher, _) = harness.register_track(track)
  assert_true(
    harness.ops.set_largest_published_location(publisher, 1UL, 2UL) is Ok(_),
  )
  let responder = ReplayResponder::new(replay_fill_history(track))
  harness.peer_subscribe(40, 2UL, track)
  assert_eq(harness.handle_notices(responder), 1)
  ignore(harness.transport.take_calls())
  harness.peer_update(40, 4UL, [
    FillParameters([LocationFilter(AbsoluteStart(0UL, 0UL))]),
  ])
  assert_eq(harness.handle_notices(responder), 1)
  assert_eq(responder.pending_fetches(), 1)
  assert_eq(responder.pending_objects, 4)
  ignore(harness.transport.take_calls())
  ignore(harness.driver.receive(StreamReset(StreamId(40), 0UL)))
  ignore(harness.transport.take_calls())
  assert_eq(harness.handle_notices(responder), 1)
  assert_eq(responder.pending_fetches(), 0)
  assert_eq(responder.pending_objects, 0)
  assert_eq(responder.pending_bytes, 0UL)
  assert_eq(harness.transport.take_calls(), [])
}

///|
test "ReplayResponder aborts a fill fetch stream when max_pending_bytes would be exceeded" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  let (publisher, _) = harness.register_track(track)
  assert_true(
    harness.ops.set_largest_published_location(publisher, 1UL, 2UL) is Ok(_),
  )
  let responder = ReplayResponder::new(replay_fill_history(track), config={
    ..ReplayResponderConfig::default(),
    max_pending_bytes: 5UL,
  })
  harness.peer_subscribe(40, 2UL, track, parameters=[
    FillParameters([LocationFilter(AbsoluteStart(0UL, 0UL))]),
  ])
  assert_eq(harness.handle_notices(responder), 1)
  assert_eq(responder.pending_fetches(), 0)
  assert_eq(responder.pending_objects, 0)
  assert_eq(responder.pending_bytes, 0UL)
  ignore(harness.transport.take_calls())
  assert_true(harness.transport.complete_open(Opened(StreamId(50))))
  let after_open = harness.transport.take_calls()
  assert_eq(replay_aborts_on(after_open, 50), [0x9UL])
  assert_eq(replay_sends_on(after_open, 50), [])
}

///|
test "ReplayResponder aborts a fill fetch stream when max_pending_fetches would be exceeded" {
  let harness = ReplayHarness::new()
  let track = history_test_track(b"video")
  let (publisher, _) = harness.register_track(track)
  assert_true(
    harness.ops.set_largest_published_location(publisher, 0UL, 1UL) is Ok(_),
  )
  let history = TrackHistory::new()
  assert_true(history.append(track, history_test_object(0UL, 0UL, b"a")))
  assert_true(history.append(track, history_test_object(0UL, 1UL, b"bb")))
  let responder = ReplayResponder::new(history, config={
    ..ReplayResponderConfig::default(),
    max_pending_fetches: 1UL,
  })
  harness.peer_fetch(30, 2UL, track, [LocationFilter(AbsoluteStart(0UL, 0UL))])
  assert_eq(harness.handle_notices(responder), 1)
  assert_eq(responder.pending_fetches(), 1)
  ignore(harness.transport.take_calls())
  harness.peer_subscribe(40, 4UL, track, parameters=[
    FillParameters([LocationFilter(AbsoluteStart(0UL, 0UL))]),
  ])
  assert_eq(harness.handle_notices(responder), 1)
  assert_eq(responder.pending_fetches(), 1)
  assert_eq(responder.pending_objects, 2)
  ignore(harness.transport.take_calls())
  assert_true(harness.transport.complete_open(Opened(StreamId(50))))
  assert_true(harness.transport.complete_open(Opened(StreamId(51))))
  let calls = harness.transport.take_calls()
  assert_eq(replay_sends_on(calls, 50), [
    (@protocol.encode_fetch_header({ request_id: 2UL, }), false),
  ])
  assert_eq(replay_aborts_on(calls, 51), [0x9UL])
  assert_eq(replay_sends_on(calls, 51), [])
  responder.poll(harness.ops)
  assert_eq(responder.pending_fetches(), 0)
  let expected = [
    history_test_object(0UL, 0UL, b"a"),
    history_test_object(0UL, 1UL, b"bb"),
  ]
  assert_eq(
    replay_sends_on(harness.transport.take_calls(), 50),
    replay_data_frames(expected, false),
  )
}
