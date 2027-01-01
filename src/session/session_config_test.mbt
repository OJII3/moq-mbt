///|
test "SessionConfig default keeps documented limits" {
  let config = @session.SessionConfig::default()
  assert_eq(config.control_stream_buffer_limit, 1024UL * 1024UL)
  assert_eq(
    config.request_stream_buffer_limit,
    @protocol.max_control_message_bytes(),
  )
  assert_eq(config.fetch_data_buffer_limit, 1024UL * 1024UL)
  assert_eq(config.unclassified_stream_buffer_limit, 1024UL * 1024UL)
  assert_eq(config.max_object_buffer_bytes, 16UL * 1024UL * 1024UL)
  assert_eq(config.max_early_datagram_count, 256UL)
  assert_eq(config.max_early_datagram_bytes, 1024UL * 1024UL)
  assert_eq(config.max_early_object_streams, 64UL)
  assert_eq(config.publish_done_drain_timeout_ms, 10000UL)
  assert_eq(config.max_closed_request_stream_routes, 1024UL)
  assert_eq(config.max_completed_requests, 1024UL)
  assert_eq(config.max_peer_update_ids, 1024UL)
  assert_eq(config.max_request_updates, 16UL)
  assert_eq(config.max_active_namespaces, 1024UL)
  assert_eq(config.max_datagram_token_tracks, 256UL)
  assert_eq(config.max_track_validation_entries, 4096UL)
  assert_eq(config.max_session_buffered_bytes, 64UL * 1024UL * 1024UL)
}

///|
fn handshake_session(control_stream_buffer_limit : UInt64) -> @session.Session {
  @session.Session::new(Client, Draft22, { options: [], }, config={
    ..@session.SessionConfig::default(),
    control_stream_buffer_limit,
  }).unwrap()
}

///|
test "client handshake accepts a SETUP frame at the configured control buffer limit" {
  let setup = @protocol.Setup::{
    options: [{ kind: 7, value: Data(b"relay"), }],
  }
  let frame = @protocol.encode_setup(setup).unwrap()
  let session = handshake_session(frame.length().to_uint64())
  ignore(
    session
    .receive_effects(InboundStreamStarted(StreamId(11L), Unidirectional))
    .unwrap(),
  )
  let mut last_notices : Array[@session.SessionNotice] = []
  for index = 0; index < frame.length(); index = index + 1 {
    last_notices = session
      .receive_effects(
        StreamData(StreamId(11L), frame[index:index + 1].to_owned()),
      )
      .unwrap()
      .notices()
  }
  assert_true(last_notices.contains(Control(HandshakeCompleteNotice(setup))))
}

///|
test "client handshake rejects an oversized SETUP under a small control buffer limit" {
  let setup = @protocol.Setup::{
    options: [{ kind: 7, value: Data(b"relay"), }],
  }
  let frame = @protocol.encode_setup(setup).unwrap()
  let session = handshake_session(8UL)
  ignore(
    session
    .receive_effects(InboundStreamStarted(StreamId(11L), Unidirectional))
    .unwrap(),
  )
  ignore(
    session
    .receive_effects(StreamData(StreamId(11L), frame[:8].to_owned()))
    .unwrap(),
  )
  let effects = session
    .receive_effects(StreamData(StreamId(11L), frame[8:9].to_owned()))
    .unwrap()
  assert_true(effects.actions().contains(CloseConnection(3UL, b"")))
  assert_true(
    effects.notices().contains(Lifecycle(SessionEndedNotice(Local(3UL, b"")))),
  )
  assert_eq(session.state(), Closed)
}
