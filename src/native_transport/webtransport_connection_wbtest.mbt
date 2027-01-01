///|
test "webtransport error codes map to the http3 range" {
  for code in [0L, 1L, 29L, 30L, 255L, 0xffffffffL] {
    let wire = @http3.moq_code_to_webtransport_error_code(code)
    assert_eq(
      @http3.webtransport_error_code_to_moq_code(wire.reinterpret_as_uint64()),
      code,
    )
  }
  let zero_wire = @http3.moq_code_to_webtransport_error_code(0L)
  assert_eq(@http3.moq_code_to_webtransport_error_code(0x100000000L), zero_wire)
  assert_eq(@http3.moq_code_to_webtransport_error_code(-1L), zero_wire)
  assert_eq(@http3.webtransport_error_code_to_moq_code(0x1UL), 0L)
}

///|
test "webtransport direction conversion is symmetric" {
  for direction in [Unidirectional, Bidirectional] {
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
fn wt_test_connection(
  session_opened : Bool,
  terminal : Bool,
) -> WebTransportConnection {
  {
    raw: closed_connection(),
    authority: "localhost:4433",
    path: "/",
    protocol: "moqt-22",
    version: Draft22,
    raw_connected: true,
    client: None,
    session_opened,
    terminal,
    handshake_error: None,
    close_sent: false,
    events: @deque.from_array([]),
    pending_actions: @deque.from_array([]),
    local_wt_streams: {},
    last_raw_datagram_capability: None,
    last_emitted_datagram_capability: None,
  }
}

///|
test "webtransport session state clears on terminal close" {
  let open = wt_test_connection(true, false)
  assert_true(open.session_established())
  assert_eq(open.negotiated_version(), Some(Draft22))
  let closed = wt_test_connection(true, true)
  assert_false(closed.session_established())
  assert_eq(closed.negotiated_version(), None)
  let closed_capacity = ConnectionOps::stream_capacity(closed) catch {
    _ => true
  }
  assert_false(closed_capacity)
  let idle = wt_test_connection(false, false)
  assert_false(idle.session_established())
  assert_eq(idle.negotiated_version(), None)
  let idle_capacity = ConnectionOps::stream_capacity(idle) catch { _ => true }
  assert_false(idle_capacity)
}

///|
test "webtransport session closed event clears established state" {
  let connection = wt_test_connection(true, false)
  connection.translate_client_event(SessionClosed(error_code=5U, reason="bye"))
  assert_false(connection.session_established())
  assert_eq(connection.negotiated_version(), None)
  assert_eq(connection.events.length(), 1)
  match connection.events.pop_front() {
    Some(PeerClosed(code)) => assert_eq(code, 5L)
    _ => assert_true(false)
  }
}

///|
test "webtransport session opened rejects a mismatched protocol" {
  let connection = wt_test_connection(false, false)
  connection.translate_client_event(
    SessionOpened(
      session_id=0L,
      protocol="moqt-18",
      path="/",
      authority="localhost:4433",
    ),
  )
  assert_false(connection.session_established())
  assert_true(connection.handshake_error is Some(_))
  assert_true(connection.terminal)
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
