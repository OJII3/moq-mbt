///|
fn budget_wbtest_ready(max_session_buffered_bytes : UInt64) -> Session {
  let session = Session::new(Client, Draft22, { options: [], }, config={
    ..SessionConfig::default(),
    max_session_buffered_bytes,
  }).unwrap()
  ignore(
    session.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=65535),
    ),
  )
  ignore(session.take_notices())
  ignore(session.start())
  ignore(session.take_notices())
  ignore(session.receive(StreamOpened(Control, StreamId(10))))
  ignore(session.take_notices())
  ignore(session.receive(InboundStreamStarted(StreamId(11), Unidirectional)))
  ignore(session.take_notices())
  ignore(session.receive(StreamData(StreamId(11), b"\xaf\x00\x00\x00")))
  ignore(session.take_notices())
  session
}

///|
test "session aggregate receive budget rejects accumulation across streams" {
  let session = budget_wbtest_ready(5UL)
  assert_eq(session.session_buffered_bytes(), 0UL)
  ignore(session.receive(InboundStreamStarted(StreamId(40), Unidirectional)))
  ignore(session.receive(InboundStreamStarted(StreamId(42), Unidirectional)))
  assert_eq(session.receive(StreamData(StreamId(40), b"\xff\x00\x00")), Ok([]))
  assert_eq(session.session_buffered_bytes(), 3UL)
  assert_eq(
    session.receive(StreamData(StreamId(42), b"\xff\x00\x00")),
    Ok([CloseConnection(3UL, b"")]),
  )
  assert_true(session.is_closed())
}

///|
test "session aggregate receive budget is released when a stream buffer is dropped" {
  let session = budget_wbtest_ready(5UL)
  ignore(session.receive(InboundStreamStarted(StreamId(40), Unidirectional)))
  ignore(session.receive(InboundStreamStarted(StreamId(42), Unidirectional)))
  assert_eq(session.receive(StreamData(StreamId(40), b"\xff\x00\x00")), Ok([]))
  assert_eq(session.receive(StreamReset(StreamId(40), 0UL)), Ok([]))
  assert_eq(session.session_buffered_bytes(), 0UL)
  assert_eq(session.receive(StreamData(StreamId(42), b"\xff\x00\x00")), Ok([]))
}

///|
test "session aggregate budget charges retained tombstones and request records" {
  let session = budget_wbtest_ready(64UL)
  assert_eq(session.session_buffered_bytes(), 0UL)
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let (request_id, _) = session.track_status(track).unwrap()
  ignore(session.receive(StreamOpened(Request(request_id), StreamId(20))))
  ignore(session.take_notices())
  ignore(session.cancel_request(request_id))
  ignore(session.take_notices())
  assert_true(session.session_buffered_bytes() >= 64UL)
  assert_eq(
    session.receive(StreamData(StreamId(11), b"\x10\x00")),
    Ok([CloseConnection(3UL, b"")]),
  )
}

///|
test "session aggregate budget charges active request records" {
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let frame = @protocol.encode_subscribe({
    request_id: 1UL,
    track,
    parameters: [],
  }).unwrap()
  let session = budget_wbtest_ready(frame.length().to_uint64())
  assert_eq(session.session_buffered_bytes(), 0UL)
  let stream = StreamId(40)
  ignore(session.receive(InboundStreamStarted(stream, Bidirectional)))
  assert_eq(session.receive(StreamData(stream, frame)), Ok([]))
  let inbound = session.requests.track_requests.inbound_subscriptions
    .get(stream)
    .unwrap()
  assert_true(inbound.core.state.is_pending())
  assert_eq(session.session_buffered_bytes(), 64UL)
  assert_eq(
    session.receive(StreamData(StreamId(11), b"\x10\x00")),
    Ok([CloseConnection(3UL, b"")]),
  )
}

///|
test "default handshake buffer limit matches the default SessionConfig limit" {
  let client = ClientHandshake::new(Draft22, { options: [], }).unwrap()
  let server = ServerHandshake::new(Draft22, { options: [], }).unwrap()
  assert_eq(
    client.state.buffer_limit,
    SessionConfig::default().control_stream_buffer_limit,
  )
  assert_eq(
    server.state.buffer_limit,
    SessionConfig::default().control_stream_buffer_limit,
  )
}

///|
test "aggregate budget charges consumed chunk prefixes still retained by ByteQueue" {
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let frame = @protocol.encode_subscribe({
    request_id: 1UL,
    track,
    parameters: [],
  }).unwrap()
  let chunk = frame + b"\x00"
  let limit = chunk.length().to_uint64() + 64UL + 1UL
  let session = budget_wbtest_ready(limit)
  ignore(session.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  assert_eq(session.receive(StreamData(StreamId(40), chunk)), Ok([]))
  assert_eq(session.session_buffered_bytes(), chunk.length().to_uint64() + 64UL)
  ignore(session.receive(InboundStreamStarted(StreamId(42), Unidirectional)))
  assert_eq(
    session.receive(StreamData(StreamId(42), b"\xff\x00")),
    Ok([CloseConnection(3UL, b"")]),
  )
}

///|
test "aggregate budget releases bytes when an unclassified stream is classified" {
  let session = budget_wbtest_ready(64UL)
  ignore(session.receive(InboundStreamStarted(StreamId(50), Unidirectional)))
  // An incomplete stream-type varint stays in the unclassified buffer.
  ignore(session.receive(StreamData(StreamId(50), b"\x93")))
  assert_eq(session.session_buffered_bytes(), 1UL)
  // Completing the padding stream type releases the unclassified buffer.
  ignore(session.receive(StreamData(StreamId(50), b"\x2b\x3e\x28")))
  assert_eq(session.session_buffered_bytes(), 0UL)
}

///|
test "aggregate budget rejects a new request record when metadata exhausts it" {
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let session = budget_wbtest_ready(64UL)
  let (first_id, _) = session.track_status(track).unwrap()
  ignore(session.take_notices())
  assert_eq(session.session_buffered_bytes(), 64UL)
  ignore(session.receive(StreamOpened(Request(first_id), StreamId(20))))
  ignore(session.take_notices())
  // A second retained record would exceed the 64 byte metadata budget.
  let (second_id, _) = session.track_status(track).unwrap()
  ignore(session.take_notices())
  ignore(session.receive(StreamOpened(Request(second_id), StreamId(22))))
  ignore(session.take_notices())
  assert_eq(
    session.receive(StreamData(StreamId(11), b"\x10\x00")),
    Ok([CloseConnection(3UL, b"")]),
  )
}
