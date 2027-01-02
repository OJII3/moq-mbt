///|
fn test_concat(parts : Array[Bytes]) -> Bytes {
  let output : Array[Byte] = []
  for part in parts {
    append_bytes_into(output, part)
  }
  Bytes::from_array(output)
}

///|
fn datagram_settings() -> Array[(UInt64, UInt64)] {
  [(0x2b603742UL, 1UL), (0x33UL, 1UL)]
}

///|
fn client_control_bytes(entries : Array[(UInt64, UInt64)]) -> Bytes {
  let payload = settings_payload_for_test(entries)
  let frame = http3_frame_bytes(h3_frame_settings, payload)
  test_concat([b"\x00", frame])
}

///|
fn connect_request_fields() -> Array[(String, String)] {
  [
    (":method", "CONNECT"),
    (":scheme", "https"),
    (":authority", "localhost:4433"),
    (":path", "/moq"),
    (":protocol", "webtransport"),
    ("origin", "https://example.com"),
    ("sec-webtransport-http3-draft02", "1"),
    ("wt-available-protocols", "\"moqt-22\""),
  ]
}

///|
fn request_frame_from_fields(fields : Array[(String, String)]) -> Bytes {
  let section = encode_qpack_field_section(fields)
  http3_frame_bytes(h3_frame_headers, section)
}

///|
fn connect_request_frame() -> Bytes {
  request_frame_from_fields(connect_request_fields())
}

///|
fn established_server() -> Server {
  let server = Server::new(3L, protocols=["moqt-22"])
  let _ = server.take_actions()
  server.on_stream_started(2L, Unidirectional)
  server.on_stream_data(2L, client_control_bytes(datagram_settings()))
  server.on_stream_started(0L, Bidirectional)
  server.on_stream_data(0L, connect_request_frame())
  let _ = server.take_actions()
  let _ = server.take_events()
  server
}

///|
fn idle_server() -> Server {
  let server = Server::new(3L, protocols=["moqt-22"])
  let _ = server.take_actions()
  server
}

///|
fn find_header(fields : Array[(String, String)], name : String) -> String? {
  for field in fields {
    let (field_name, value) = field
    if field_name == name {
      return Some(value)
    }
  }
  None
}

///|
fn response_headers_of(send_data : Bytes) -> Array[(String, String)]? {
  let (frame_type, after_type) = match decode_quic_varint(send_data, 0) {
    Some(value) => value
    None => return None
  }
  if frame_type != h3_frame_headers {
    return None
  }
  let (length, after_length) = match decode_quic_varint(send_data, after_type) {
    Some(value) => value
    None => return None
  }
  if length != (send_data.length() - after_length).to_uint64() {
    return None
  }
  decode_qpack_field_section(send_data[after_length:].to_owned())
}

///|
fn capsule_for_test(capsule_type : UInt64, payload : Bytes) -> Bytes {
  let output : Array[Byte] = []
  append_varint_into(output, capsule_type)
  append_varint_into(output, payload.length().to_uint64())
  append_bytes_into(output, payload)
  Bytes::from_array(output)
}

///|
test "server queues control stream and settings" {
  let server = Server::new(3L, protocols=["moqt-22"])
  let actions = server.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    Send(stream_id~, data~, fin~) => {
      assert_eq(stream_id, 3L)
      assert_eq(fin, false)
      let (stream_type, after_type) = decode_quic_varint(data, 0).unwrap()
      assert_eq(stream_type, 0UL)
      let (frame_type, after_frame) = decode_quic_varint(data, after_type).unwrap()
      assert_eq(frame_type, 0x04UL)
      let (length, after_length) = decode_quic_varint(data, after_frame).unwrap()
      let payload = data[after_length:].to_owned()
      assert_eq(length, payload.length().to_uint64())
      let entries : Array[(UInt64, UInt64)] = []
      let mut pos = 0
      while pos < payload.length() {
        let (identifier, next) = decode_quic_varint(payload, pos).unwrap()
        let (value, next) = decode_quic_varint(payload, next).unwrap()
        entries.push((identifier, value))
        pos = next
      }
      assert_eq(entries, [
        (0x01UL, 0UL),
        (0x07UL, 0UL),
        (0x08UL, 1UL),
        (0x33UL, 1UL),
        (0x2b603742UL, 1UL),
      ])
    }
    _ => assert_true(false)
  }
  assert_true(server.take_events().is_empty())
  assert_true(server.take_actions().is_empty())
}

///|
test "server initiated and negative stream ids are ignored" {
  let server = established_server()
  server.on_stream_started(3L, Unidirectional)
  server.on_stream_data(3L, webtransport_uni_preamble(0L).unwrap())
  server.on_stream_started(-1L, Bidirectional)
  server.on_stream_data(-1L, webtransport_bidi_preamble(0L).unwrap())
  assert_true(server.take_events().is_empty())
  assert_true(server.take_actions().is_empty())
}

///|
test "stream direction comes from the stream id" {
  let server = established_server()
  server.on_stream_data(10L, webtransport_uni_preamble(0L).unwrap())
  server.on_stream_data(8L, webtransport_bidi_preamble(0L).unwrap())
  assert_eq(server.take_events(), [
    StreamStarted(stream_id=10L, direction=Unidirectional),
    StreamStarted(stream_id=8L, direction=Bidirectional),
  ])
}

///|
test "queued actions are peeked and popped in order without draining" {
  let server = Server::new(3L, protocols=["moqt-22"])
  assert_eq(server.action_count(), 1)
  match server.peek_action() {
    Some(Send(stream_id~, ..)) => assert_eq(stream_id, 3L)
    _ => fail("expected the control stream send action")
  }
  assert_eq(server.action_count(), 1)
  assert_true(server.pop_action() is Some(_))
  assert_eq(server.action_count(), 0)
  assert_true(server.peek_action() is None)
  assert_true(server.pop_action() is None)
}
