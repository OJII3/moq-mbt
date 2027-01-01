///|
fn expect_rejected(
  actions : Array[Action],
  expected_stream : Int64,
  status : String,
) -> Unit raise {
  assert_eq(actions.length(), 1)
  match actions[0] {
    Send(stream_id~, data~, fin~) => {
      assert_eq(stream_id, expected_stream)
      assert_eq(fin, true)
      let fields = response_headers_of(data).unwrap()
      assert_eq(find_header(fields, ":status"), Some(status))
      assert_eq(find_header(fields, "wt-protocol"), None)
      assert_eq(find_header(fields, "sec-webtransport-http3-draft"), None)
    }
    _ => assert_true(false)
  }
}

///|
test "non-CONNECT request is rejected" {
  let server = idle_server()
  server.on_stream_started(2L, Unidirectional)
  server.on_stream_data(2L, client_control_bytes(datagram_settings()))
  server.on_stream_started(0L, Bidirectional)
  server.on_stream_data(
    0L,
    request_frame_from_fields([
      (":method", "GET"),
      (":scheme", "https"),
      (":authority", "localhost:4433"),
      (":path", "/moq"),
      ("origin", "https://example.com"),
      ("wt-available-protocols", "\"moqt-22\""),
    ]),
  )
  expect_rejected(server.take_actions(), 0L, "400")
  assert_true(server.take_events().is_empty())
  assert_true(!server.session_established())
}

///|
test "connect request with wrong available protocol is rejected" {
  let server = idle_server()
  server.on_stream_started(2L, Unidirectional)
  server.on_stream_data(2L, client_control_bytes(datagram_settings()))
  server.on_stream_started(0L, Bidirectional)
  let fields : Array[(String, String)] = []
  for field in connect_request_fields() {
    let (name, value) = field
    if name == "wt-available-protocols" {
      fields.push((name, "\"moqt-23\""))
    } else {
      fields.push((name, value))
    }
  }
  server.on_stream_data(0L, request_frame_from_fields(fields))
  expect_rejected(server.take_actions(), 0L, "400")
  assert_true(server.take_events().is_empty())
  assert_true(!server.session_established())
}

///|
test "malformed wt-available-protocols is rejected" {
  let server = idle_server()
  server.on_stream_started(2L, Unidirectional)
  server.on_stream_data(2L, client_control_bytes(datagram_settings()))
  server.on_stream_started(0L, Bidirectional)
  let fields : Array[(String, String)] = []
  for field in connect_request_fields() {
    let (name, value) = field
    if name == "wt-available-protocols" {
      fields.push((name, "moqt-22"))
    } else {
      fields.push((name, value))
    }
  }
  server.on_stream_data(0L, request_frame_from_fields(fields))
  expect_rejected(server.take_actions(), 0L, "400")
  assert_true(server.take_events().is_empty())
  assert_true(!server.session_established())
}

///|
test "connect request without available protocol is rejected" {
  let server = idle_server()
  server.on_stream_started(2L, Unidirectional)
  server.on_stream_data(2L, client_control_bytes(datagram_settings()))
  server.on_stream_started(0L, Bidirectional)
  let fields : Array[(String, String)] = []
  for field in connect_request_fields() {
    let (name, value) = field
    if name != "wt-available-protocols" {
      fields.push((name, value))
    }
  }
  server.on_stream_data(0L, request_frame_from_fields(fields))
  expect_rejected(server.take_actions(), 0L, "400")
  assert_true(server.take_events().is_empty())
  assert_true(!server.session_established())
}

///|
test "connect request with wrong protocol is rejected" {
  let server = idle_server()
  server.on_stream_started(2L, Unidirectional)
  server.on_stream_data(2L, client_control_bytes(datagram_settings()))
  server.on_stream_started(0L, Bidirectional)
  let fields : Array[(String, String)] = []
  for field in connect_request_fields() {
    let (name, value) = field
    if name == ":protocol" {
      fields.push((name, "not-webtransport"))
    } else {
      fields.push((name, value))
    }
  }
  server.on_stream_data(0L, request_frame_from_fields(fields))
  expect_rejected(server.take_actions(), 0L, "400")
  assert_true(server.take_events().is_empty())
  assert_true(!server.session_established())
}

///|
test "additional connect request after session is rejected" {
  let server = established_server()
  server.on_stream_started(4L, Bidirectional)
  server.on_stream_data(4L, connect_request_frame())
  expect_rejected(server.take_actions(), 4L, "400")
  assert_true(server.take_events().is_empty())
  assert_true(server.session_established())
  assert_eq(server.session_id(), Some(0L))
}

///|
test "unknown frames on control and request streams are ignored" {
  let server = idle_server()
  let control = test_concat([
    client_control_bytes(datagram_settings()),
    http3_frame_bytes(0x99UL, b"hi"),
  ])
  server.on_stream_started(2L, Unidirectional)
  server.on_stream_data(2L, control)
  assert_true(server.take_actions().is_empty())
  assert_true(server.take_events().is_empty())
  server.on_stream_started(0L, Bidirectional)
  server.on_stream_data(0L, connect_request_frame())
  assert_true(server.session_established())
  let _ = server.take_actions()
  let _ = server.take_events()
  server.on_stream_data(0L, http3_frame_bytes(0x99UL, b"ignored"))
  assert_true(server.take_actions().is_empty())
  assert_true(server.take_events().is_empty())
  let capsule = close_webtransport_capsule(3U, "done")
  server.on_stream_data(0L, http3_data_frame(capsule))
  let events = server.take_events()
  assert_eq(events.length(), 1)
  match events[0] {
    SessionClosed(error_code~, reason~, ..) => {
      assert_eq(error_code, 3U)
      assert_eq(reason, "done")
    }
    _ => assert_true(false)
  }
}

///|
test "unknown unidirectional and qpack streams are drained" {
  let server = idle_server()
  server.on_stream_started(6L, Unidirectional)
  server.on_stream_data(6L, b"\x21hello")
  assert_true(server.take_actions().is_empty())
  assert_true(server.take_events().is_empty())
  server.on_stream_finished(6L)
  server.on_stream_closed(6L)
  assert_true(server.take_actions().is_empty())
  server.on_stream_started(10L, Unidirectional)
  server.on_stream_data(10L, b"\x02qpack-encoder")
  server.on_stream_started(14L, Unidirectional)
  server.on_stream_data(14L, b"\x03qpack-decoder")
  server.on_stream_data(10L, b"more")
  server.on_stream_data(14L, b"more")
  assert_true(server.take_actions().is_empty())
  assert_true(server.take_events().is_empty())
}

///|
test "qpack decompression failure closes connection" {
  let server = idle_server()
  server.on_stream_started(2L, Unidirectional)
  server.on_stream_data(2L, client_control_bytes(datagram_settings()))
  server.on_stream_started(0L, Bidirectional)
  let section = b"\x01\x00\xd1"
  server.on_stream_data(0L, http3_frame_bytes(h3_frame_headers, section))
  let actions = server.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    CloseConnection(code~) => assert_eq(code, 0x0200UL)
    _ => assert_true(false)
  }
  assert_true(server.take_events().is_empty())
}
