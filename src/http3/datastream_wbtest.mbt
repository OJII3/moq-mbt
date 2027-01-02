///|
test "unidirectional data stream strips the preamble" {
  let server = established_server()
  server.on_stream_started(6L, Unidirectional)
  server.on_stream_data(6L, b"\x40")
  assert_true(server.take_events().is_empty())
  server.on_stream_data(6L, b"\x54\x00hel")
  let events = server.take_events()
  assert_eq(events.length(), 2)
  match events[0] {
    StreamStarted(stream_id~, direction~) => {
      assert_eq(stream_id, 6L)
      assert_eq(direction, Unidirectional)
    }
    _ => assert_true(false)
  }
  match events[1] {
    StreamData(stream_id~, data~) => {
      assert_eq(stream_id, 6L)
      assert_eq(data, b"hel")
    }
    _ => assert_true(false)
  }
  server.on_stream_data(6L, b"lo")
  let events = server.take_events()
  assert_eq(events.length(), 1)
  match events[0] {
    StreamData(stream_id~, data~) => {
      assert_eq(stream_id, 6L)
      assert_eq(data, b"lo")
    }
    _ => assert_true(false)
  }
  server.on_stream_finished(6L)
  let events = server.take_events()
  assert_eq(events.length(), 1)
  match events[0] {
    StreamFinished(stream_id~) => assert_eq(stream_id, 6L)
    _ => assert_true(false)
  }
  server.on_stream_closed(6L)
  let events = server.take_events()
  assert_eq(events.length(), 1)
  match events[0] {
    StreamClosed(stream_id~) => assert_eq(stream_id, 6L)
    _ => assert_true(false)
  }
  assert_true(server.take_actions().is_empty())
}

///|
test "bidirectional data stream is not parsed as http3 frames" {
  let server = established_server()
  server.on_stream_started(8L, Bidirectional)
  server.on_stream_data(8L, b"\x40")
  assert_true(server.take_events().is_empty())
  server.on_stream_data(8L, b"\x41\x00\x01\x02")
  let events = server.take_events()
  assert_eq(events.length(), 2)
  match events[0] {
    StreamStarted(stream_id~, direction~) => {
      assert_eq(stream_id, 8L)
      assert_eq(direction, Bidirectional)
    }
    _ => assert_true(false)
  }
  match events[1] {
    StreamData(stream_id~, data~) => {
      assert_eq(stream_id, 8L)
      assert_eq(data, b"\x01\x02")
    }
    _ => assert_true(false)
  }
  assert_true(server.take_actions().is_empty())
}

///|
test "streams before session acceptance are buffered then started" {
  let server = idle_server()
  server.on_stream_started(6L, Unidirectional)
  server.on_stream_data(6L, b"\x40")
  server.on_stream_data(6L, b"\x54\x00early")
  server.on_stream_started(8L, Bidirectional)
  server.on_stream_data(8L, b"\x40")
  server.on_stream_data(8L, b"\x41\x00bid")
  assert_true(server.take_events().is_empty())
  assert_true(server.take_actions().is_empty())
  server.on_stream_started(2L, Unidirectional)
  server.on_stream_data(2L, client_control_bytes(datagram_settings()))
  server.on_stream_started(0L, Bidirectional)
  server.on_stream_data(0L, connect_request_frame())
  let events = server.take_events()
  assert_eq(events.length(), 5)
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
    StreamStarted(stream_id~, direction~) => {
      assert_eq(stream_id, 8L)
      assert_eq(direction, Bidirectional)
    }
    _ => assert_true(false)
  }
  match events[4] {
    StreamData(stream_id~, data~) => {
      assert_eq(stream_id, 8L)
      assert_eq(data, b"bid")
    }
    _ => assert_true(false)
  }
  let actions = server.take_actions()
  assert_eq(actions.length(), 1)
}

///|
test "pre-session FIN and STOP_SENDING are replayed on stream start" {
  let server = idle_server()
  server.on_stream_started(6L, Unidirectional)
  server.on_stream_data(6L, b"\x40\x54\x00early")
  server.on_stream_finished(6L)
  server.on_stream_started(8L, Bidirectional)
  server.on_stream_data(8L, b"\x40\x41\x00bid")
  server.on_send_stopped(8L, 42UL)
  assert_true(server.take_events().is_empty())
  assert_true(server.take_actions().is_empty())
  server.on_stream_started(2L, Unidirectional)
  server.on_stream_data(2L, client_control_bytes(datagram_settings()))
  server.on_stream_started(0L, Bidirectional)
  server.on_stream_data(0L, connect_request_frame())
  let events = server.take_events()
  assert_eq(events.length(), 7)
  match events[3] {
    StreamFinished(stream_id~) => assert_eq(stream_id, 6L)
    _ => assert_true(false)
  }
  match events[6] {
    SendStopped(stream_id~, code~) => {
      assert_eq(stream_id, 8L)
      assert_eq(code, 42UL)
    }
    _ => assert_true(false)
  }
}

///|
test "session id mismatch resets data streams" {
  let server = established_server()
  server.on_stream_started(10L, Unidirectional)
  server.on_stream_data(10L, webtransport_uni_preamble(4L).unwrap())
  let actions = server.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    StopSending(stream_id~, code~) => {
      assert_eq(stream_id, 10L)
      assert_eq(code, 0x3994bd84UL)
    }
    _ => assert_true(false)
  }
  assert_true(server.take_events().is_empty())

  server.on_stream_started(12L, Bidirectional)
  server.on_stream_data(12L, webtransport_bidi_preamble(4L).unwrap())
  let actions = server.take_actions()
  assert_eq(actions.length(), 2)
  match actions[0] {
    ResetStream(stream_id~, code~) => {
      assert_eq(stream_id, 12L)
      assert_eq(code, 0x3994bd84UL)
    }
    _ => assert_true(false)
  }
  match actions[1] {
    StopSending(stream_id~, code~) => {
      assert_eq(stream_id, 12L)
      assert_eq(code, 0x3994bd84UL)
    }
    _ => assert_true(false)
  }
  assert_true(server.take_events().is_empty())
}

///|
test "invalid session id shape closes the connection" {
  let server = established_server()
  server.on_stream_started(10L, Unidirectional)
  server.on_stream_data(10L, webtransport_uni_preamble(2L).unwrap())
  let actions = server.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    CloseConnection(code~) => assert_eq(code, 0x0108UL)
    _ => assert_true(false)
  }
  assert_true(server.take_events().is_empty())
  server.on_stream_started(12L, Bidirectional)
  server.on_stream_data(12L, webtransport_bidi_preamble(2L).unwrap())
  assert_true(server.take_actions().is_empty())

  let bidi = established_server()
  bidi.on_stream_started(12L, Bidirectional)
  bidi.on_stream_data(12L, webtransport_bidi_preamble(2L).unwrap())
  let actions = bidi.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    CloseConnection(code~) => assert_eq(code, 0x0108UL)
    _ => assert_true(false)
  }
  assert_true(bidi.take_events().is_empty())
}

///|
test "datagram prefix routes to the session payload" {
  let server = established_server()
  server.on_datagram(
    test_concat([http_datagram_prefix(0L).unwrap(), b"payload"]),
  )
  let events = server.take_events()
  assert_eq(events.length(), 1)
  match events[0] {
    Datagram(data) => assert_eq(data, b"payload")
    _ => assert_true(false)
  }
}

///|
test "datagram with wrong quarter stream id is dropped" {
  let server = established_server()
  server.on_datagram(
    test_concat([http_datagram_prefix(4L).unwrap(), b"payload"]),
  )
  server.on_datagram(b"\x40")
  server.on_datagram(b"")
  assert_true(server.take_events().is_empty())
}

///|
test "datagram before session is dropped" {
  let server = idle_server()
  server.on_datagram(
    test_concat([http_datagram_prefix(0L).unwrap(), b"payload"]),
  )
  assert_true(server.take_events().is_empty())
}

///|
test "datagrams require client SETTINGS_H3_DATAGRAM" {
  let server = idle_server()
  server.on_stream_started(2L, Unidirectional)
  server.on_stream_data(2L, client_control_bytes([(0x2b603742UL, 1UL)]))
  server.on_stream_started(0L, Bidirectional)
  server.on_stream_data(0L, connect_request_frame())
  assert_true(server.take_events().length() == 1)
  assert_true(server.take_actions().length() == 1)
  assert_true(server.session_established())
  assert_true(!server.datagrams_enabled())
  server.on_datagram(
    test_concat([http_datagram_prefix(0L).unwrap(), b"payload"]),
  )
  assert_true(server.take_events().is_empty())
}

///|
test "connect stream FIN closes the session and resets streams" {
  let server = established_server()
  server.on_stream_started(6L, Unidirectional)
  server.on_stream_data(
    6L,
    test_concat([webtransport_uni_preamble(0L).unwrap(), b"u"]),
  )
  server.on_stream_started(8L, Bidirectional)
  server.on_stream_data(
    8L,
    test_concat([webtransport_bidi_preamble(0L).unwrap(), b"b"]),
  )
  let _ = server.take_events()
  let _ = server.take_actions()
  server.on_stream_finished(0L)
  let events = server.take_events()
  assert_eq(events.length(), 1)
  match events[0] {
    SessionClosed(error_code~, reason~, ..) => {
      assert_eq(error_code, 0U)
      assert_eq(reason, "")
    }
    _ => assert_true(false)
  }
  let actions = server.take_actions()
  assert_eq(actions.length(), 4)
  match actions[0] {
    StopSending(stream_id~, code~) => {
      assert_eq(stream_id, 6L)
      assert_eq(code, 0x010cUL)
    }
    _ => assert_true(false)
  }
  match actions[1] {
    ResetStream(stream_id~, code~) => {
      assert_eq(stream_id, 8L)
      assert_eq(code, 0x010cUL)
    }
    _ => assert_true(false)
  }
  match actions[2] {
    StopSending(stream_id~, code~) => {
      assert_eq(stream_id, 8L)
      assert_eq(code, 0x010cUL)
    }
    _ => assert_true(false)
  }
  match actions[3] {
    Send(stream_id~, data~, fin~) => {
      assert_eq(stream_id, 0L)
      assert_eq(data, b"")
      assert_eq(fin, true)
    }
    _ => assert_true(false)
  }
  assert_true(!server.session_established())
  assert_eq(server.session_id(), Some(0L))
  assert_true(!server.datagrams_enabled())
  server.on_datagram(test_concat([http_datagram_prefix(0L).unwrap(), b"x"]))
  server.on_stream_finished(0L)
  assert_true(server.take_events().is_empty())
  assert_true(server.take_actions().is_empty())
}

///|
test "close capsule closes the session" {
  let server = established_server()
  let capsule = close_webtransport_capsule(0x01020304U, "bye")
  let frame = http3_data_frame(capsule)
  server.on_stream_data(0L, frame[:3].to_owned())
  assert_true(server.take_events().is_empty())
  assert_true(server.take_actions().is_empty())
  server.on_stream_data(0L, frame[3:].to_owned())
  let events = server.take_events()
  assert_eq(events.length(), 1)
  match events[0] {
    SessionClosed(error_code~, reason~, ..) => {
      assert_eq(error_code, 0x01020304U)
      assert_eq(reason, "bye")
    }
    _ => assert_true(false)
  }
  let actions = server.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    Send(stream_id~, data~, fin~) => {
      assert_eq(stream_id, 0L)
      assert_eq(data, b"")
      assert_eq(fin, true)
    }
    _ => assert_true(false)
  }
}

///|
test "server initiated session close sends capsule and resets streams" {
  let server = established_server()
  server.on_stream_started(6L, Unidirectional)
  server.on_stream_data(
    6L,
    test_concat([webtransport_uni_preamble(0L).unwrap(), b"u"]),
  )
  server.on_stream_started(8L, Bidirectional)
  server.on_stream_data(
    8L,
    test_concat([webtransport_bidi_preamble(0L).unwrap(), b"b"]),
  )
  let _ = server.take_events()
  let _ = server.take_actions()
  server.close_webtransport_session(0x01020304U, "bye")
  let events = server.take_events()
  assert_eq(events.length(), 1)
  match events[0] {
    SessionClosed(error_code~, reason~, ..) => {
      assert_eq(error_code, 0x01020304U)
      assert_eq(reason, "bye")
    }
    _ => assert_true(false)
  }
  let actions = server.take_actions()
  assert_eq(actions.length(), 4)
  match actions[0] {
    StopSending(stream_id~, code~) => {
      assert_eq(stream_id, 6L)
      assert_eq(code, 0x010cUL)
    }
    _ => assert_true(false)
  }
  match actions[1] {
    ResetStream(stream_id~, code~) => {
      assert_eq(stream_id, 8L)
      assert_eq(code, 0x010cUL)
    }
    _ => assert_true(false)
  }
  match actions[2] {
    StopSending(stream_id~, code~) => {
      assert_eq(stream_id, 8L)
      assert_eq(code, 0x010cUL)
    }
    _ => assert_true(false)
  }
  match actions[3] {
    Send(stream_id~, data~, fin~) => {
      assert_eq(stream_id, 0L)
      assert_eq(data, close_webtransport_data_frame(0x01020304U, "bye"))
      assert_eq(fin, true)
    }
    _ => assert_true(false)
  }
  assert_true(!server.session_established())
  server.close_webtransport_session(1U, "again")
  assert_true(server.take_actions().is_empty())
  assert_true(server.take_events().is_empty())
  let idle = idle_server()
  idle.close_webtransport_session(1U, "idle")
  assert_true(idle.take_actions().is_empty())
  assert_true(idle.take_events().is_empty())
}

///|
test "data frame after close capsule resets the connect stream" {
  let server = established_server()
  server.on_stream_data(0L, close_webtransport_data_frame(5U, "bye"))
  let events = server.take_events()
  assert_eq(events.length(), 1)
  let _ = server.take_actions()
  server.on_stream_data(0L, http3_data_frame(b"x"))
  let actions = server.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    ResetStream(stream_id~, code~) => {
      assert_eq(stream_id, 0L)
      assert_eq(code, 0x010eUL)
    }
    _ => assert_true(false)
  }
  assert_true(server.take_events().is_empty())
  server.on_stream_data(0L, http3_data_frame(b"y"))
  assert_true(server.take_actions().is_empty())
}

///|
test "trailing payload after close capsule resets the connect stream" {
  let server = established_server()
  let capsule = close_webtransport_capsule(5U, "bye")
  let frame = http3_data_frame(test_concat([capsule, b"extra"]))
  server.on_stream_data(0L, frame)
  let events = server.take_events()
  assert_eq(events.length(), 1)
  match events[0] {
    SessionClosed(error_code~, reason~, ..) => {
      assert_eq(error_code, 5U)
      assert_eq(reason, "bye")
    }
    _ => assert_true(false)
  }
  let actions = server.take_actions()
  assert_eq(actions.length(), 2)
  match actions[0] {
    Send(stream_id~, data~, fin~) => {
      assert_eq(stream_id, 0L)
      assert_eq(data, b"")
      assert_eq(fin, true)
    }
    _ => assert_true(false)
  }
  match actions[1] {
    ResetStream(stream_id~, code~) => {
      assert_eq(stream_id, 0L)
      assert_eq(code, 0x010eUL)
    }
    _ => assert_true(false)
  }
}

///|
test "capsule may span DATA frames" {
  let server = established_server()
  let capsule = close_webtransport_capsule(7U, "split")
  let first = http3_data_frame(capsule[:5].to_owned())
  let second = http3_data_frame(capsule[5:].to_owned())
  server.on_stream_data(0L, first)
  assert_true(server.take_events().is_empty())
  server.on_stream_data(0L, second)
  let events = server.take_events()
  assert_eq(events.length(), 1)
  match events[0] {
    SessionClosed(error_code~, reason~, ..) => {
      assert_eq(error_code, 7U)
      assert_eq(reason, "split")
    }
    _ => assert_true(false)
  }
}

///|
test "unknown capsule is drained before close capsule" {
  let server = established_server()
  let unknown = capsule_for_test(0x1234UL, b"abc")
  let close = close_webtransport_capsule(9U, "ok")
  let frame = http3_data_frame(test_concat([unknown, close]))
  server.on_stream_data(0L, frame)
  let events = server.take_events()
  assert_eq(events.length(), 1)
  match events[0] {
    SessionClosed(error_code~, reason~, ..) => {
      assert_eq(error_code, 9U)
      assert_eq(reason, "ok")
    }
    _ => assert_true(false)
  }
}

///|
test "connect stream reset closes the session with low 32 bits" {
  let server = established_server()
  server.on_stream_reset(0L, 0x0000000100000007UL)
  let events = server.take_events()
  assert_eq(events.length(), 1)
  match events[0] {
    SessionClosed(error_code~, reason~, ..) => {
      assert_eq(error_code, 7U)
      assert_eq(reason, "")
    }
    _ => assert_true(false)
  }
  assert_true(server.take_actions().is_empty())
}

///|
test "connect stream STOP_SENDING closes the session" {
  let server = established_server()
  server.on_send_stopped(0L, 5UL)
  let events = server.take_events()
  assert_eq(events.length(), 1)
  match events[0] {
    SessionClosed(error_code~, reason~, ..) => {
      assert_eq(error_code, 0U)
      assert_eq(reason, "")
    }
    _ => assert_true(false)
  }
}

///|
test "data stream reset and stop pass codes through unchanged" {
  let server = established_server()
  server.on_stream_started(6L, Unidirectional)
  server.on_stream_data(
    6L,
    test_concat([webtransport_uni_preamble(0L).unwrap(), b"data"]),
  )
  let _ = server.take_events()
  server.on_send_stopped(6L, 42UL)
  let events = server.take_events()
  assert_eq(events.length(), 1)
  match events[0] {
    SendStopped(stream_id~, code~) => {
      assert_eq(stream_id, 6L)
      assert_eq(code, 42UL)
    }
    _ => assert_true(false)
  }
  let reset_code = 0x52e4a40fa8dbUL
  server.on_stream_reset(6L, reset_code)
  let events = server.take_events()
  assert_eq(events.length(), 1)
  match events[0] {
    StreamReset(stream_id~, code~) => {
      assert_eq(stream_id, 6L)
      assert_eq(code, reset_code)
    }
    _ => assert_true(false)
  }
  server.on_stream_closed(6L)
  let events = server.take_events()
  assert_eq(events.length(), 1)
  match events[0] {
    StreamClosed(stream_id~) => assert_eq(stream_id, 6L)
    _ => assert_true(false)
  }
}

///|
test "stream closed before session acceptance is replayed" {
  let server = idle_server()
  server.on_stream_started(6L, Unidirectional)
  server.on_stream_data(6L, b"\x40\x54\x00early")
  server.on_stream_finished(6L)
  server.on_stream_closed(6L)
  assert_true(server.take_events().is_empty())
  assert_true(server.take_actions().is_empty())
  server.on_stream_started(2L, Unidirectional)
  server.on_stream_data(2L, client_control_bytes(datagram_settings()))
  server.on_stream_started(0L, Bidirectional)
  server.on_stream_data(0L, connect_request_frame())
  let events = server.take_events()
  assert_eq(events.length(), 5)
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
  let actions = server.take_actions()
  assert_eq(actions.length(), 1)
}

///|
test "stream reset before session acceptance is replayed" {
  let server = idle_server()
  server.on_stream_started(10L, Unidirectional)
  server.on_stream_data(10L, b"\x40\x54\x00early")
  server.on_stream_reset(10L, 77UL)
  server.on_stream_closed(10L)
  assert_true(server.take_events().is_empty())
  assert_true(server.take_actions().is_empty())
  server.on_stream_started(2L, Unidirectional)
  server.on_stream_data(2L, client_control_bytes(datagram_settings()))
  server.on_stream_started(0L, Bidirectional)
  server.on_stream_data(0L, connect_request_frame())
  let events = server.take_events()
  assert_eq(events.length(), 5)
  match events[1] {
    StreamStarted(stream_id~, direction~) => {
      assert_eq(stream_id, 10L)
      assert_eq(direction, Unidirectional)
    }
    _ => assert_true(false)
  }
  match events[2] {
    StreamData(stream_id~, data~) => {
      assert_eq(stream_id, 10L)
      assert_eq(data, b"early")
    }
    _ => assert_true(false)
  }
  match events[3] {
    StreamReset(stream_id~, code~) => {
      assert_eq(stream_id, 10L)
      assert_eq(code, 77UL)
    }
    _ => assert_true(false)
  }
  match events[4] {
    StreamClosed(stream_id~) => assert_eq(stream_id, 10L)
    _ => assert_true(false)
  }
  let actions = server.take_actions()
  assert_eq(actions.length(), 1)
}

///|
test "buffered wt stream data arriving in many chunks is emitted intact" {
  let server = idle_server()
  server.on_stream_started(6L, Unidirectional)
  server.on_stream_data(6L, webtransport_uni_preamble(0L).unwrap())
  let expected : Array[Byte] = []
  for index in 0..<128 {
    let byte = (index % 251).to_byte()
    expected.push(byte)
    server.on_stream_data(6L, Bytes::from_array([byte]))
  }
  let tail = b"tail"
  server.on_stream_data(6L, tail)
  for index in 0..<tail.length() {
    expected.push(tail[index])
  }
  assert_true(server.take_events().is_empty())
  assert_true(server.take_actions().is_empty())
  server.on_stream_started(2L, Unidirectional)
  server.on_stream_data(2L, client_control_bytes(datagram_settings()))
  server.on_stream_started(0L, Bidirectional)
  server.on_stream_data(0L, connect_request_frame())
  let events = server.take_events()
  assert_eq(events.length(), 3)
  match events[2] {
    StreamData(stream_id~, data~) => {
      assert_eq(stream_id, 6L)
      assert_eq(data, Bytes::from_array(expected))
    }
    _ => assert_true(false)
  }
}
