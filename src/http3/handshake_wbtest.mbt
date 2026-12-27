///|
test "handshake establishes a webtransport session" {
  let server = idle_server()
  server.on_stream_started(2L, Unidirectional)
  server.on_stream_data(2L, client_control_bytes(datagram_settings()))
  assert_true(server.take_events().is_empty())
  assert_true(server.take_actions().is_empty())
  assert_true(!server.session_established())
  assert_eq(server.session_id(), None)
  server.on_stream_started(0L, Bidirectional)
  server.on_stream_data(0L, connect_request_frame())
  let actions = server.take_actions()
  let events = server.take_events()
  assert_eq(events.length(), 1)
  match events[0] {
    SessionOpened(session_id~, protocol~, path~, authority~) => {
      assert_eq(session_id, 0L)
      assert_eq(protocol, "moqt-22")
      assert_eq(path, "/moq")
      assert_eq(authority, "localhost:4433")
    }
    _ => assert_true(false)
  }
  assert_eq(actions.length(), 1)
  match actions[0] {
    Send(stream_id~, data~, fin~) => {
      assert_eq(stream_id, 0L)
      assert_eq(fin, false)
      let fields = response_headers_of(data).unwrap()
      assert_eq(find_header(fields, ":status"), Some("200"))
      assert_eq(find_header(fields, "wt-protocol"), Some("\"moqt-22\""))
      assert_eq(
        find_header(fields, "sec-webtransport-http3-draft"),
        Some("draft02"),
      )
    }
    _ => assert_true(false)
  }
  assert_true(server.session_established())
  assert_eq(server.session_id(), Some(0L))
  assert_true(server.datagrams_enabled())
}

///|
test "connect request before client settings is deferred" {
  let server = idle_server()
  server.on_stream_started(0L, Bidirectional)
  server.on_stream_data(0L, connect_request_frame())
  assert_true(server.take_actions().is_empty())
  assert_true(server.take_events().is_empty())
  assert_true(!server.session_established())
  assert_eq(server.session_id(), None)
  server.on_stream_started(2L, Unidirectional)
  server.on_stream_data(2L, client_control_bytes(datagram_settings()))
  let events = server.take_events()
  let actions = server.take_actions()
  assert_eq(events.length(), 1)
  match events[0] {
    SessionOpened(session_id~, protocol~, ..) => {
      assert_eq(session_id, 0L)
      assert_eq(protocol, "moqt-22")
    }
    _ => assert_true(false)
  }
  assert_eq(actions.length(), 1)
  assert_true(server.session_established())
}

///|
test "connect request FIN before client settings closes after acceptance" {
  let server = idle_server()
  server.on_stream_started(0L, Bidirectional)
  server.on_stream_data(0L, connect_request_frame())
  server.on_stream_finished(0L)
  assert_true(server.take_events().is_empty())
  assert_true(server.take_actions().is_empty())
  server.on_stream_started(2L, Unidirectional)
  server.on_stream_data(2L, client_control_bytes(datagram_settings()))
  let events = server.take_events()
  assert_eq(events.length(), 2)
  match events[0] {
    SessionOpened(session_id~, ..) => assert_eq(session_id, 0L)
    _ => assert_true(false)
  }
  match events[1] {
    SessionClosed(error_code~, reason~) => {
      assert_eq(error_code, 0U)
      assert_eq(reason, "")
    }
    _ => assert_true(false)
  }
  assert_true(!server.session_established())
}

///|
test "handshake parses control stream and request in single-byte chunks" {
  let server = idle_server()
  server.on_stream_started(2L, Unidirectional)
  let control = client_control_bytes(datagram_settings())
  for index in 0..<control.length() {
    server.on_stream_data(2L, control[index:index + 1].to_owned())
    assert_true(server.take_actions().is_empty())
    assert_true(server.take_events().is_empty())
  }
  server.on_stream_started(0L, Bidirectional)
  let request = connect_request_frame()
  for index in 0..<(request.length() - 1) {
    server.on_stream_data(0L, request[index:index + 1].to_owned())
    assert_true(server.take_actions().is_empty())
    assert_true(server.take_events().is_empty())
  }
  assert_true(!server.session_established())
  server.on_stream_data(
    0L,
    request[request.length() - 1:request.length()].to_owned(),
  )
  let events = server.take_events()
  assert_eq(events.length(), 1)
  match events[0] {
    SessionOpened(session_id~, ..) => assert_eq(session_id, 0L)
    _ => assert_true(false)
  }
  assert_true(server.session_established())
  let actions = server.take_actions()
  assert_eq(actions.length(), 1)
}

///|
test "duplicate control stream closes connection" {
  let server = idle_server()
  server.on_stream_started(2L, Unidirectional)
  server.on_stream_data(2L, client_control_bytes(datagram_settings()))
  server.on_stream_started(6L, Unidirectional)
  server.on_stream_data(6L, client_control_bytes(datagram_settings()))
  let actions = server.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    CloseConnection(code~) => assert_eq(code, 0x0103UL)
    _ => assert_true(false)
  }
  // Further peer input is ignored after the connection error.
  server.on_stream_started(10L, Unidirectional)
  server.on_stream_data(10L, client_control_bytes(datagram_settings()))
  assert_true(server.take_actions().is_empty())
  assert_true(server.take_events().is_empty())
}

///|
test "duplicate settings closes connection" {
  let server = idle_server()
  let settings_frame = http3_frame_bytes(
    h3_frame_settings,
    settings_payload_for_test(datagram_settings()),
  )
  server.on_stream_started(2L, Unidirectional)
  server.on_stream_data(
    2L,
    test_concat([b"\x00", settings_frame, settings_frame]),
  )
  let actions = server.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    CloseConnection(code~) => assert_eq(code, 0x0105UL)
    _ => assert_true(false)
  }
}

///|
test "control stream must start with settings" {
  let server = idle_server()
  let unknown_frame = http3_frame_bytes(0x07UL, b"")
  let settings_frame = http3_frame_bytes(
    h3_frame_settings,
    settings_payload_for_test(datagram_settings()),
  )
  server.on_stream_started(2L, Unidirectional)
  server.on_stream_data(
    2L,
    test_concat([b"\x00", unknown_frame, settings_frame]),
  )
  let actions = server.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    CloseConnection(code~) => assert_eq(code, 0x010aUL)
    _ => assert_true(false)
  }
}

///|
test "malformed client settings closes connection" {
  let server = idle_server()
  let bad_settings = settings_payload_for_test([(0x33UL, 1UL), (0x33UL, 1UL)])
  let settings_frame = http3_frame_bytes(h3_frame_settings, bad_settings)
  server.on_stream_started(2L, Unidirectional)
  server.on_stream_data(2L, test_concat([b"\x00", settings_frame]))
  let actions = server.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    CloseConnection(code~) => assert_eq(code, 0x0109UL)
    _ => assert_true(false)
  }
}

///|
test "oversized control frame closes connection" {
  let server = idle_server()
  let header : Array[Byte] = [0x00, 0x04]
  let length = encode_quic_varint(16385UL)
  append_bytes_into(header, length)
  server.on_stream_started(2L, Unidirectional)
  server.on_stream_data(2L, Bytes::from_array(header))
  let actions = server.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    CloseConnection(code~) => assert_eq(code, 0x0107UL)
    _ => assert_true(false)
  }
}

///|
test "connect request before settings tolerates closed data streams" {
  let server = idle_server()
  server.on_stream_started(0L, Bidirectional)
  server.on_stream_data(0L, connect_request_frame())
  server.on_stream_started(6L, Unidirectional)
  server.on_stream_data(6L, b"\x40\x54\x00early")
  server.on_stream_finished(6L)
  server.on_stream_closed(6L)
  server.on_stream_started(10L, Unidirectional)
  server.on_stream_data(10L, b"\x40\x54\x00early")
  server.on_stream_reset(10L, 77UL)
  server.on_stream_closed(10L)
  assert_true(server.take_events().is_empty())
  assert_true(server.take_actions().is_empty())
  server.on_stream_started(2L, Unidirectional)
  server.on_stream_data(2L, client_control_bytes(datagram_settings()))
  let events = server.take_events()
  assert_eq(events.length(), 9)
  match events[0] {
    SessionOpened(session_id~, ..) => assert_eq(session_id, 0L)
    _ => assert_true(false)
  }
  match events[1] {
    StreamStarted(stream_id~, direction~) => {
      assert_eq(stream_id, 6L)
      assert_eq(direction, Unidirectional)
    }
    _ => assert_true(false)
  }
  match events[2] {
    StreamData(stream_id~, data~) => {
      assert_eq(stream_id, 6L)
      assert_eq(data, b"early")
    }
    _ => assert_true(false)
  }
  match events[3] {
    StreamFinished(stream_id~) => assert_eq(stream_id, 6L)
    _ => assert_true(false)
  }
  match events[4] {
    StreamClosed(stream_id~) => assert_eq(stream_id, 6L)
    _ => assert_true(false)
  }
  match events[5] {
    StreamStarted(stream_id~, direction~) => {
      assert_eq(stream_id, 10L)
      assert_eq(direction, Unidirectional)
    }
    _ => assert_true(false)
  }
  match events[6] {
    StreamData(stream_id~, data~) => {
      assert_eq(stream_id, 10L)
      assert_eq(data, b"early")
    }
    _ => assert_true(false)
  }
  match events[7] {
    StreamReset(stream_id~, code~) => {
      assert_eq(stream_id, 10L)
      assert_eq(code, 77UL)
    }
    _ => assert_true(false)
  }
  match events[8] {
    StreamClosed(stream_id~) => assert_eq(stream_id, 10L)
    _ => assert_true(false)
  }
  let actions = server.take_actions()
  assert_eq(actions.length(), 1)
}

///|
test "peer closing the control stream closes the connection" {
  let server = idle_server()
  server.on_stream_started(2L, Unidirectional)
  server.on_stream_data(2L, client_control_bytes(datagram_settings()))
  let _ = server.take_actions()
  server.on_stream_finished(2L)
  let actions = server.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    CloseConnection(code~) => assert_eq(code, 0x0104UL)
    _ => assert_true(false)
  }

  let reset = idle_server()
  reset.on_stream_started(2L, Unidirectional)
  reset.on_stream_data(2L, client_control_bytes(datagram_settings()))
  let _ = reset.take_actions()
  reset.on_stream_reset(2L, 0UL)
  let actions = reset.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    CloseConnection(code~) => assert_eq(code, 0x0104UL)
    _ => assert_true(false)
  }

  let closed = idle_server()
  closed.on_stream_started(2L, Unidirectional)
  closed.on_stream_data(2L, client_control_bytes(datagram_settings()))
  let _ = closed.take_actions()
  closed.on_stream_closed(2L)
  let actions = closed.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    CloseConnection(code~) => assert_eq(code, 0x0104UL)
    _ => assert_true(false)
  }
}

///|
test "qpack streams are drained but closing them is an error" {
  let server = idle_server()
  server.on_stream_started(6L, Unidirectional)
  server.on_stream_data(6L, b"\x02\x00\x00")
  assert_true(server.take_actions().is_empty())
  server.on_stream_data(6L, b"\x00")
  assert_true(server.take_actions().is_empty())
  server.on_stream_finished(6L)
  let actions = server.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    CloseConnection(code~) => assert_eq(code, 0x0104UL)
    _ => assert_true(false)
  }

  let reset = idle_server()
  reset.on_stream_started(10L, Unidirectional)
  reset.on_stream_data(10L, b"\x03")
  assert_true(reset.take_actions().is_empty())
  reset.on_stream_reset(10L, 0UL)
  let actions = reset.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    CloseConnection(code~) => assert_eq(code, 0x0104UL)
    _ => assert_true(false)
  }

  let closed = idle_server()
  closed.on_stream_started(14L, Unidirectional)
  closed.on_stream_data(14L, b"\x02")
  assert_true(closed.take_actions().is_empty())
  closed.on_stream_closed(14L)
  let actions = closed.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    CloseConnection(code~) => assert_eq(code, 0x0104UL)
    _ => assert_true(false)
  }
}
