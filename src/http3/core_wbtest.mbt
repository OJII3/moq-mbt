///|
fn parity_core(role : WtRole) -> WtCore {
  {
    role,
    actions: [],
    events: [],
    streams: [],
    peer_control_stream_id: None,
    session_state: SessionIdle,
    session_stream_id: None,
    buffered_stream_count: 0,
    buffered_total_bytes: 0,
    connection_closed: false,
    peer_settings_received: false,
    peer_enable_webtransport: false,
    peer_h3_datagram: false,
    request_stream_id: 1L,
    authority: "example.test",
    path: "/",
    protocol: "moqt-22",
    request_sent: false,
    protocols: ["moqt-22"],
  }
}

///|
fn parity_peer_uni_id(role : WtRole) -> Int64 {
  match role {
    WtServer => 2L
    WtClient => 3L
  }
}

///|
fn stream_role_is_draining(core : WtCore, stream_id : Int64) -> Bool {
  match core.find_stream(stream_id) {
    Some(entry) =>
      match entry.role {
        Draining => true
        _ => false
      }
    None => false
  }
}

///|
test "client and server share stream preamble, buffering, and datagram policy" {
  for role in [WtServer, WtClient] {
    let accepted_uni = parity_peer_uni_id(role)
    let local_uni = if role == WtServer { 3L } else { 2L }
    assert_true(
      peer_stream_direction(role, accepted_uni) is Some(Unidirectional),
    )
    assert_true(peer_stream_direction(role, local_uni) is None)
    // Invalid session-id shape closes the connection with H3_ID_ERROR.
    let bad = parity_core(role)
    let bad_id = parity_peer_uni_id(role)
    bad.on_stream_started(bad_id, Unidirectional)
    bad.on_stream_data(
      bad_id,
      encode_quic_varint(h3_stream_webtransport).unwrap() +
      encode_quic_varint(6UL).unwrap(),
    )
    let actions = bad.take_actions()
    assert_eq(actions.length(), 1)
    match actions[0] {
      CloseConnection(code~) => assert_eq(code, h3_id_error)
      _ => assert_true(false)
    }
    // Unknown unidirectional stream types are drained silently.
    let unknown = parity_core(role)
    let unknown_id = parity_peer_uni_id(role)
    unknown.on_stream_started(unknown_id, Unidirectional)
    unknown.on_stream_data(
      unknown_id,
      encode_quic_varint(0x99UL).unwrap() + b"junk",
    )
    assert_true(unknown.take_actions().is_empty())
    assert_true(unknown.take_events().is_empty())
    assert_true(stream_role_is_draining(unknown, unknown_id))
    // Pre-session data over the per-stream buffer limit rejects the stream.
    let limited = parity_core(role)
    let limited_id = parity_peer_uni_id(role)
    limited.on_stream_started(limited_id, Unidirectional)
    limited.on_stream_data(
      limited_id,
      encode_quic_varint(h3_stream_webtransport).unwrap() +
      encode_quic_varint(4UL).unwrap() +
      Bytes::make(max_buffered_stream_bytes + 1, 0),
    )
    let actions = limited.take_actions()
    assert_eq(actions.length(), 1)
    match actions[0] {
      StopSending(stream_id~, code~) => {
        assert_eq(stream_id, limited_id)
        assert_eq(code, h3_webtransport_buffered_stream_rejected)
      }
      _ => assert_true(false)
    }
    assert_true(limited.take_events().is_empty())
    // Pre-session datagrams are dropped, not buffered.
    let datagrams = parity_core(role)
    datagrams.on_datagram(encode_quic_varint(1UL).unwrap() + b"payload")
    assert_true(datagrams.take_events().is_empty())
  }
}
