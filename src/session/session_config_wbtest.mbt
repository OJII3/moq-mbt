///|
fn configured_test_session(
  control_stream_buffer_limit~ : UInt64 = 1024UL * 1024UL,
  request_stream_buffer_limit~ : UInt64 = 65546UL,
  fetch_data_buffer_limit~ : UInt64 = 1024UL * 1024UL,
  unclassified_stream_buffer_limit~ : UInt64 = 1024UL * 1024UL,
) -> Session raise {
  let config = SessionConfig::{
    control_stream_buffer_limit,
    request_stream_buffer_limit,
    fetch_data_buffer_limit,
    unclassified_stream_buffer_limit,
    max_object_buffer_bytes: 16UL * 1024UL * 1024UL,
    max_early_datagram_count: 256UL,
    max_early_datagram_bytes: 1024UL * 1024UL,
    max_early_object_streams: 64UL,
    publish_done_drain_timeout_ms: 10000UL,
    max_closed_request_stream_routes: 1024UL,
    max_completed_requests: 1024UL,
    max_peer_update_ids: 1024UL,
    max_pending_peer_updates: 16UL,
    max_active_namespaces: 1024UL,
    max_datagram_token_tracks: 256UL,
    max_session_buffered_bytes: 64UL * 1024UL * 1024UL,
  }
  client_session_ready(config~)
}

///|
fn setup_only_session(control_stream_buffer_limit : UInt64) -> Session {
  Session::new(Client, Draft22, { options: [], }, config={
    control_stream_buffer_limit,
    request_stream_buffer_limit: 65546UL,
    fetch_data_buffer_limit: 1024UL * 1024UL,
    unclassified_stream_buffer_limit: 1024UL * 1024UL,
    max_object_buffer_bytes: 16UL * 1024UL * 1024UL,
    max_early_datagram_count: 256UL,
    max_early_datagram_bytes: 1024UL * 1024UL,
    max_early_object_streams: 64UL,
    publish_done_drain_timeout_ms: 10000UL,
    max_closed_request_stream_routes: 1024UL,
    max_completed_requests: 1024UL,
    max_peer_update_ids: 1024UL,
    max_pending_peer_updates: 16UL,
    max_active_namespaces: 1024UL,
    max_datagram_token_tracks: 256UL,
    max_session_buffered_bytes: 64UL * 1024UL * 1024UL,
  }).unwrap()
}

///|
test "SETUP handshake enforces a small control stream buffer limit at the boundary" {
  let setup = @protocol.Setup::{
    options: [{ kind: 7, value: Data(b"relay"), }],
  }
  let frame = @protocol.encode_setup(setup).unwrap()
  let session = setup_only_session(8UL)
  assert_true(frame.length() > 8)
  assert_eq(
    session.receive(InboundStreamStarted(StreamId(11), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    session.receive(StreamData(StreamId(11), frame[:8].to_owned())),
    Ok([]),
  )
  assert_eq(
    session.receive(StreamData(StreamId(11), frame[8:9].to_owned())),
    Ok([CloseConnection(3UL, b"")]),
  )
  assert_eq(session.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(3UL, b""))),
  ])
}

///|
test "SETUP handshake rejects an oversized frame under a small control stream buffer limit" {
  let setup = @protocol.Setup::{
    options: [{ kind: 7, value: Data(b"relay"), }],
  }
  let frame = @protocol.encode_setup(setup).unwrap()
  let session = setup_only_session(8UL)
  assert_true(frame.length() > 8)
  assert_eq(
    session.receive(InboundStreamStarted(StreamId(11), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    session.receive(StreamData(StreamId(11), frame)),
    Ok([CloseConnection(3UL, b"")]),
  )
  assert_eq(session.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(3UL, b""))),
  ])
}

///|
test "SETUP handshake enforces a zero control stream buffer limit" {
  for bytes in [b"\xaf\x00", b"\xaf\x00\x00\x00"] {
    let session = setup_only_session(0UL)
    assert_eq(
      session.receive(InboundStreamStarted(StreamId(11), Unidirectional)),
      Ok([]),
    )
    assert_eq(
      session.receive(StreamData(StreamId(11), bytes)),
      Ok([CloseConnection(3UL, b"")]),
    )
    assert_eq(session.take_notices(), [
      Lifecycle(SessionEndedNotice(Local(3UL, b""))),
    ])
  }
}

///|
test "SETUP handshake accepts a frame at the configured control stream buffer limit" {
  let setup = @protocol.Setup::{
    options: [{ kind: 7, value: Data(b"relay"), }],
  }
  let frame = @protocol.encode_setup(setup).unwrap()
  let session = setup_only_session(frame.length().to_uint64())
  assert_eq(
    session.receive(InboundStreamStarted(StreamId(11), Unidirectional)),
    Ok([]),
  )
  for index = 0; index < frame.length(); index = index + 1 {
    ignore(
      session.receive(
        StreamData(StreamId(11), frame[index:index + 1].to_owned()),
      ),
    )
  }
  assert_eq(session.take_notices(), [Control(HandshakeCompleteNotice(setup))])
}

///|
test "SessionConfig overrides the control stream receive buffer limit" {
  let session = configured_test_session(control_stream_buffer_limit=8UL)
  assert_eq(session.receive(StreamData(StreamId(11), b"\x10\x05abc")), Ok([]))
  assert_eq(
    session.receive(StreamData(StreamId(11), b"defg")),
    Ok([CloseConnection(3UL, b"")]),
  )
  assert_eq(session.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(3UL, b""))),
  ])
}

///|
test "SessionConfig overrides the unclassified inbound stream header limit" {
  let session = configured_test_session(unclassified_stream_buffer_limit=4UL)
  assert_eq(
    session.receive(InboundStreamStarted(StreamId(40), Unidirectional)),
    Ok([]),
  )
  assert_eq(session.receive(StreamData(StreamId(40), b"\xff\x00\x00")), Ok([]))
  assert_eq(
    session.receive(StreamData(StreamId(40), b"\x00\x00")),
    Ok([CloseConnection(3UL, b"")]),
  )
  assert_eq(session.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(3UL, b""))),
  ])
}

///|
test "SessionConfig overrides the fetch data receive buffer limit" {
  let session = configured_test_session(fetch_data_buffer_limit=4UL)
  let track = client_track(b"archive")
  let start = @protocol.FetchLocation::{ group: 0UL, object: 0UL, }
  let end_location = @protocol.FetchLocation::{ group: 1UL, object: 0UL, }
  let (request_id, _) = session
    .fetch_track(track, start, end_location, [])
    .unwrap()
  ignore(session.receive(StreamOpened(Request(request_id), StreamId(20))))
  ignore(session.take_notices())
  ignore(session.receive(InboundStreamStarted(StreamId(30), Unidirectional)))
  ignore(
    session.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_fetch_header({ request_id: request_id.to_uint64(), }),
      ),
    ),
  )
  assert_eq(
    session.receive(StreamData(StreamId(30), Bytes::make(5, 0))),
    Ok([CloseConnection(3UL, b"")]),
  )
  assert_eq(session.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(3UL, b""))),
  ])
}

///|
test "SessionConfig overrides the request-stream receive buffer limit for responses" {
  let session = configured_test_session(request_stream_buffer_limit=5UL)
  let track = client_track(b"video")
  let (request_id, _) = session.subscribe_track(track).unwrap()
  ignore(
    session.receive(StreamOpened(Request(request_id), StreamId(30))).unwrap(),
  )
  ignore(session.take_notices())
  let subscribe_ok = @protocol.encode_subscribe_ok({
    track_alias: 1UL,
    parameters: [],
    properties: b"",
  }).unwrap()
  assert_eq(
    session.receive(StreamData(StreamId(30), subscribe_ok[:4].to_owned())),
    Ok([]),
  )
  assert_eq(
    session.receive(
      StreamData(StreamId(30), subscribe_ok[4:].to_owned() + b"x"),
    ),
    Ok([AbortSend(StreamId(30), 3UL), StopReceiving(StreamId(30), 3UL)]),
  )
  assert_eq(session.take_notices(), [
    Subscribe(LocalSubscriptionEndedNotice(request_id, StreamId(30), track)),
  ])
}

///|
test "SessionConfig overrides the request-stream receive buffer limit for peer requests" {
  let session = configured_test_session(request_stream_buffer_limit=5UL)
  let track = client_track(b"video")
  ignore(session.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  ignore(session.take_notices())
  let subscribe = @protocol.encode_subscribe({
    request_id: 1UL,
    track,
    parameters: [],
  }).unwrap()
  assert_eq(
    session.receive(StreamData(StreamId(40), subscribe[:4].to_owned())),
    Ok([]),
  )
  assert_eq(
    session.receive(StreamData(StreamId(40), subscribe[4:6].to_owned())),
    Ok([AbortSend(StreamId(40), 3UL), StopReceiving(StreamId(40), 3UL)]),
  )
  assert_eq(session.take_notices(), [])
  assert_eq(session.state(), Active)
}
