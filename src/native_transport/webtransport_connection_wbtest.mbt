///|
test "webtransport error codes map to the http3 range" {
  for code in [0L, 1L, 29L, 30L, 255L, 0xffffffffL] {
    let wire = moq_code_to_webtransport_error_code(code)
    assert_eq(
      webtransport_error_code_to_moq_code(wire.reinterpret_as_uint64()),
      code,
    )
  }
  let zero_wire = moq_code_to_webtransport_error_code(0L)
  assert_eq(moq_code_to_webtransport_error_code(0x100000000L), zero_wire)
  assert_eq(moq_code_to_webtransport_error_code(-1L), zero_wire)
  assert_eq(webtransport_error_code_to_moq_code(0x1UL), 0L)
}

///|
test "webtransport direction conversion is symmetric" {
  let directions : Array[StreamDirection] = [Unidirectional, Bidirectional]
  for direction in directions {
    let h3 = wt_h3_direction_from_transport(direction)
    assert_eq(wt_direction_from_h3(h3), direction)
  }
}

///|
test "webtransport connect rejects an invalid port before networking" {
  let rejected = try {
    ignore(WebTransportConnection::connect_with_trust("127.0.0.1", 0))
    false
  } catch {
    TransportError(_) => true
    _ => false
  }
  assert_true(rejected)
}

///|
fn wt_test_adapter_with_role(
  role : WebTransportRole,
  session_opened : Bool,
  terminal : Bool,
) -> WebTransportAdapter {
  {
    role,
    raw: closed_connection(),
    config: TransportConfig::default(),
    authority: "localhost:4433",
    path: "/",
    offered_protocol: "moqt-22",
    raw_connected: true,
    endpoint: None,
    session_opened,
    terminal,
    close_sent: false,
    handshake_error: None,
    session_id: None,
    session_protocol: if session_opened {
      Some("moqt-22")
    } else {
      None
    },
    events: @deque.from_array([]),
    local_wt_streams: {},
    peer_wt_streams: {},
    last_raw_datagram_capability: None,
    last_emitted_datagram_capability: None,
  }
}

///|
fn wt_test_adapter(
  session_opened : Bool,
  terminal : Bool,
) -> WebTransportAdapter {
  wt_test_adapter_with_role(ClientRole, session_opened, terminal)
}

///|
test "webtransport session state clears on terminal close" {
  let open = wt_test_adapter(true, false)
  assert_true(open.session_established())
  assert_eq(open.negotiated_protocol(), Some("moqt-22"))
  assert_eq(open.negotiated_version(), Some(Draft22))
  let closed = wt_test_adapter(true, true)
  assert_false(closed.session_established())
  assert_eq(closed.negotiated_version(), None)
  let idle = wt_test_adapter(false, false)
  assert_false(idle.session_established())
  assert_eq(idle.negotiated_version(), None)
}

///|
test "webtransport session closed event clears established state" {
  let adapter = wt_test_adapter(true, false)
  adapter.translate_endpoint_event(
    SessionClosed(error_code=5U, reason="bye", local_close=false),
  )
  assert_false(adapter.session_established())
  assert_eq(adapter.negotiated_version(), None)
  assert_eq(adapter.events.length(), 1)
  match adapter.events.pop_front() {
    Some(PeerClosed(code)) => assert_eq(code, 5L)
    _ => assert_true(false)
  }
}

///|
test "local close reports LocalClosed rather than PeerClosed" {
  let adapter = wt_test_adapter(true, false)
  ignore(adapter.apply_action(CloseConnection(code=7UL)))
  match adapter.events.pop_front() {
    Some(LocalClosed(code)) => assert_eq(code, 7L)
    _ => assert_true(false)
  }
  let closing = wt_test_adapter(true, false)
  closing.close_sent = true
  closing.translate_endpoint_event(
    SessionClosed(error_code=5U, reason="bye", local_close=true),
  )
  match closing.events.pop_front() {
    Some(LocalClosed(code)) => assert_eq(code, 5L)
    _ => assert_true(false)
  }
}

///|
test "local protocol error close reports LocalClosed while peer close reports PeerClosed" {
  let local_adapter = wt_test_adapter(true, false)
  local_adapter.translate_endpoint_event(
    SessionClosed(error_code=0U, reason="", local_close=true),
  )
  match local_adapter.events.pop_front() {
    Some(LocalClosed(code)) => assert_eq(code, 0L)
    _ => assert_true(false)
  }
  assert_true(local_adapter.is_terminal())
  let peer = wt_test_adapter(true, false)
  peer.translate_endpoint_event(
    SessionClosed(error_code=5U, reason="bye", local_close=false),
  )
  match peer.events.pop_front() {
    Some(PeerClosed(code)) => assert_eq(code, 5L)
    _ => assert_true(false)
  }
}

///|
test "client role records peer webtransport streams and forwards send completions" {
  let adapter = wt_test_adapter(true, false)
  adapter.translate_endpoint_event(
    StreamStarted(stream_id=8L, direction=Bidirectional),
  )
  assert_true(adapter.peer_wt_streams.contains(8L))
  match adapter.events.pop_front() {
    Some(StreamStarted(StreamId(8L), Bidirectional)) => ()
    _ => assert_true(false)
  }
  adapter.handle_raw_event(SendCompleted(StreamId(8L), false))
  adapter.handle_raw_event(StreamDataCommitted(StreamId(8L)))
  match adapter.events.pop_front() {
    Some(SendCompleted(StreamId(8L), false)) => ()
    _ => assert_true(false)
  }
  match adapter.events.pop_front() {
    Some(StreamDataCommitted(StreamId(8L))) => ()
    _ => assert_true(false)
  }
}

///|
test "server role records peer webtransport streams and forwards send completions" {
  let adapter = wt_test_adapter_with_role(ServerRole, true, false)
  adapter.translate_endpoint_event(
    StreamStarted(stream_id=4L, direction=Unidirectional),
  )
  assert_true(adapter.peer_wt_streams.contains(4L))
  let _ = adapter.events.pop_front()
  adapter.handle_raw_event(SendCompleted(StreamId(4L), true))
  match adapter.events.pop_front() {
    Some(SendCompleted(StreamId(4L), true)) => ()
    _ => assert_true(false)
  }
  adapter.handle_raw_event(StreamClosed(StreamId(4L)))
  assert_false(adapter.peer_wt_streams.contains(4L))
}

///|
test "webtransport adapter closes locally when pending actions exceed the limit" {
  let server = @http3.Server::new(3L, protocols=["moqt-22"])
  server.on_stream_started(0L, Unidirectional)
  server.on_stream_data(0L, b"\x00")
  server.on_stream_finished(0L)
  assert_true(server.action_count() > 1)
  let base = wt_test_adapter_with_role(ServerRole, false, false)
  let adapter = {
    ..base,
    config: { ..TransportConfig::default(), max_pending_actions: 1, },
    endpoint: Some(WtServer(server)),
  }
  adapter.flush_actions()
  assert_true(adapter.is_terminal())
  match adapter.events.pop_front() {
    Some(LocalClosed(code)) => assert_eq(code, 0L)
    _ => assert_true(false)
  }
}

///|
test "webtransport adapter clears local and peer stream maps when close is released" {
  let adapter = wt_test_adapter(true, false)
  adapter.local_wt_streams[4L] = WtSent
  adapter.peer_wt_streams[8L] = Bidirectional
  assert_true(adapter.poll_close_connection(0UL, 0UL))
  assert_true(adapter.local_wt_streams.is_empty())
  assert_true(adapter.peer_wt_streams.is_empty())
}

///|
test "webtransport session opened rejects a mismatched protocol" {
  let adapter = wt_test_adapter(false, false)
  adapter.translate_endpoint_event(
    SessionOpened(
      session_id=0L,
      protocol="moqt-18",
      path="/",
      authority="localhost:4433",
    ),
  )
  assert_false(adapter.session_established())
  assert_true(adapter.handshake_error() is Some(_))
  assert_true(adapter.is_terminal())
}

///|
test "webtransport connect rejects invalid path and authority before networking" {
  let bad_path = try {
    ignore(
      WebTransportConnection::connect_with_trust(
        "127.0.0.1",
        443,
        path="/bad#frag",
      ),
    )
    false
  } catch {
    TransportError(message) => message.contains("path")
    _ => false
  }
  assert_true(bad_path)
  let bad_authority = try {
    ignore(
      WebTransportConnection::connect_with_trust(
        "127.0.0.1",
        443,
        authority=Some("bad authority"),
      ),
    )
    false
  } catch {
    TransportError(message) => message.contains("authority")
    _ => false
  }
  assert_true(bad_authority)
}

///|
test "h3 action errors classify retry, ignore, and fatal" {
  let send = @http3.Action::Send(stream_id=4L, data=b"", fin=false)
  let reset = @http3.Action::ResetStream(stream_id=4L, code=1UL)
  let stop = @http3.Action::StopSending(stream_id=4L, code=1UL)
  assert_true(classify_wt_action_error(send, SendQueueFull) is WtRetryAction)
  assert_true(classify_wt_action_error(reset, SendQueueFull) is WtRetryAction)
  assert_true(
    classify_wt_action_error(send, SendTooLarge(4, 2)) is WtFatalAction,
  )
  assert_true(
    classify_wt_action_error(send, TransportError("unknown stream 4"))
    is WtFatalAction,
  )
  assert_true(
    classify_wt_action_error(
      send,
      TransportError("stream send failed (status 1)"),
    )
    is WtFatalAction,
  )
  assert_true(
    classify_wt_action_error(reset, TransportError("unknown stream 4"))
    is WtIgnoreAction,
  )
  assert_true(
    classify_wt_action_error(stop, TransportError("unknown stream 4"))
    is WtIgnoreAction,
  )
  assert_true(
    classify_wt_action_error(
      reset,
      TransportError("stream send abort failed (status 1)"),
    )
    is WtIgnoreAction,
  )
  assert_true(
    classify_wt_action_error(
      stop,
      TransportError("stream receive stop failed (status 1)"),
    )
    is WtIgnoreAction,
  )
  assert_true(classify_wt_action_error(send, ConnectionClosed) is WtFatalAction)
  assert_true(classify_wt_action_error(reset, ServerClosed) is WtFatalAction)
}
