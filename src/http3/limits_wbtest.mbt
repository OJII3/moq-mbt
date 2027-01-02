///|
test "buffered stream count is bounded" {
  let server = idle_server()
  for index in 0..<max_buffered_streams {
    let stream_id = 6L + index.to_int64() * 4L
    server.on_stream_started(stream_id, Unidirectional)
    server.on_stream_data(stream_id, webtransport_uni_preamble(0L).unwrap())
  }
  assert_true(server.take_actions().is_empty())
  assert_true(server.take_events().is_empty())
  let overflow_id = 6L + max_buffered_streams.to_int64() * 4L
  server.on_stream_started(overflow_id, Unidirectional)
  server.on_stream_data(overflow_id, webtransport_uni_preamble(0L).unwrap())
  let actions = server.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    StopSending(stream_id~, code~) => {
      assert_eq(stream_id, overflow_id)
      assert_eq(code, 0x3994bd84UL)
    }
    _ => assert_true(false)
  }
  assert_true(server.take_events().is_empty())
}

///|
test "buffered stream bytes are bounded" {
  let server = idle_server()
  let big = @utf8.encode("a".repeat(max_buffered_stream_bytes + 1))
  server.on_stream_started(6L, Unidirectional)
  server.on_stream_data(
    6L,
    test_concat([webtransport_uni_preamble(0L).unwrap(), big]),
  )
  let actions = server.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    StopSending(stream_id~, code~) => {
      assert_eq(stream_id, 6L)
      assert_eq(code, 0x3994bd84UL)
    }
    _ => assert_true(false)
  }
  assert_true(server.take_events().is_empty())
}

///|
test "buffered total bytes are bounded" {
  let server = idle_server()
  let chunk = @utf8.encode("a".repeat(max_buffered_stream_bytes))
  let full_streams = max_buffered_total_bytes / max_buffered_stream_bytes
  for index in 0..<full_streams {
    let stream_id = 6L + index.to_int64() * 4L
    server.on_stream_started(stream_id, Unidirectional)
    server.on_stream_data(stream_id, webtransport_uni_preamble(0L).unwrap())
    server.on_stream_data(stream_id, chunk)
  }
  assert_true(server.take_actions().is_empty())
  assert_true(server.take_events().is_empty())
  let overflow_id = 6L + full_streams.to_int64() * 4L
  server.on_stream_started(overflow_id, Unidirectional)
  server.on_stream_data(overflow_id, webtransport_uni_preamble(0L).unwrap())
  server.on_stream_data(overflow_id, b"x")
  let actions = server.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    StopSending(stream_id~, code~) => {
      assert_eq(stream_id, overflow_id)
      assert_eq(code, 0x3994bd84UL)
    }
    _ => assert_true(false)
  }
  assert_true(server.take_events().is_empty())
  server.on_stream_data(6L, b"x")
  let actions = server.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    StopSending(stream_id~, code~) => {
      assert_eq(stream_id, 6L)
      assert_eq(code, 0x3994bd84UL)
    }
    _ => assert_true(false)
  }
  let replacement_id = overflow_id + 4L
  server.on_stream_started(replacement_id, Unidirectional)
  server.on_stream_data(replacement_id, webtransport_uni_preamble(0L).unwrap())
  server.on_stream_data(replacement_id, chunk)
  assert_true(server.take_actions().is_empty())
  assert_true(server.take_events().is_empty())
  let next_id = replacement_id + 4L
  server.on_stream_started(next_id, Unidirectional)
  server.on_stream_data(next_id, webtransport_uni_preamble(0L).unwrap())
  server.on_stream_data(next_id, b"x")
  let actions = server.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    StopSending(stream_id~, code~) => {
      assert_eq(stream_id, next_id)
      assert_eq(code, 0x3994bd84UL)
    }
    _ => assert_true(false)
  }
  assert_true(server.take_events().is_empty())
}

///|
test "oversized field section closes connection" {
  let server = idle_server()
  server.on_stream_started(0L, Bidirectional)
  let data = test_concat([
    b"\x01",
    encode_quic_varint((max_field_section_bytes + 1).to_uint64()).unwrap(),
  ])
  server.on_stream_data(0L, data)
  let actions = server.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    CloseConnection(code~) => assert_eq(code, 0x0107UL)
    _ => assert_true(false)
  }
}

///|
test "oversized close capsule aborts the connect stream" {
  let server = established_server()
  let header = test_concat([
    encode_quic_varint(0x2843UL).unwrap(),
    encode_quic_varint((max_close_capsule_bytes + 1).to_uint64()).unwrap(),
  ])
  server.on_stream_data(0L, http3_data_frame(header))
  let events = server.take_events()
  assert_eq(events.length(), 1)
  match events[0] {
    SessionClosed(error_code~, reason~, local_close~) => {
      assert_eq(error_code, 0U)
      assert_eq(reason, "")
      assert_true(local_close)
    }
    _ => assert_true(false)
  }
  let actions = server.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    ResetStream(stream_id~, code~) => {
      assert_eq(stream_id, 0L)
      assert_eq(code, 0x010eUL)
    }
    _ => assert_true(false)
  }
}

///|
test "close capsule shorter than the error code aborts the connect stream" {
  let server = established_server()
  let capsule = test_concat([
    encode_quic_varint(0x2843UL).unwrap(),
    encode_quic_varint(3UL).unwrap(),
    b"abc",
  ])
  server.on_stream_data(0L, http3_data_frame(capsule))
  let events = server.take_events()
  assert_eq(events.length(), 1)
  match events[0] {
    SessionClosed(error_code~, reason~, local_close~) => {
      assert_eq(error_code, 0U)
      assert_eq(reason, "")
      assert_true(local_close)
    }
    _ => assert_true(false)
  }
  let actions = server.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    ResetStream(stream_id~, code~) => {
      assert_eq(stream_id, 0L)
      assert_eq(code, 0x010eUL)
    }
    _ => assert_true(false)
  }
}

///|
test "close capsule accepts the maximum reason length" {
  let server = established_server()
  let reason = "b".repeat(max_close_reason_bytes)
  let capsule = close_webtransport_capsule(11U, reason)
  server.on_stream_data(0L, http3_data_frame(capsule))
  let events = server.take_events()
  assert_eq(events.length(), 1)
  match events[0] {
    SessionClosed(error_code~, reason~, local_close~) => {
      assert_eq(error_code, 11U)
      assert_eq(reason.length(), max_close_reason_bytes)
      assert_false(local_close)
    }
    _ => assert_true(false)
  }
}

///|
test "oversized control frame closes the connection" {
  let server = idle_server()
  let header = test_concat([
    b"\x00",
    encode_quic_varint(h3_frame_settings).unwrap(),
    encode_quic_varint((max_control_frame_bytes + 1).to_uint64()).unwrap(),
  ])
  server.on_stream_started(2L, Unidirectional)
  server.on_stream_data(2L, header)
  let actions = server.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    CloseConnection(code~) => assert_eq(code, 0x0107UL)
    _ => assert_true(false)
  }
}

///|
test "control frame at the byte limit waits for the full payload" {
  let server = idle_server()
  let header = test_concat([
    b"\x00",
    encode_quic_varint(h3_frame_settings).unwrap(),
    encode_quic_varint(max_control_frame_bytes.to_uint64()).unwrap(),
  ])
  server.on_stream_started(2L, Unidirectional)
  server.on_stream_data(2L, header)
  assert_true(server.take_actions().is_empty())
  assert_true(server.take_events().is_empty())
}

///|
test "buffered stream byte limit counts chunks incrementally" {
  let server = idle_server()
  server.on_stream_started(6L, Unidirectional)
  server.on_stream_data(6L, webtransport_uni_preamble(0L).unwrap())
  let chunk = Bytes::make(1024, 0x61)
  let chunks = max_buffered_stream_bytes / 1024
  for _ in 0..<chunks {
    server.on_stream_data(6L, chunk)
  }
  assert_true(server.take_actions().is_empty())
  assert_true(server.take_events().is_empty())
  server.on_stream_data(6L, b"x")
  let actions = server.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    StopSending(stream_id~, code~) => {
      assert_eq(stream_id, 6L)
      assert_eq(code, 0x3994bd84UL)
    }
    _ => assert_true(false)
  }
  assert_true(server.take_events().is_empty())
}
