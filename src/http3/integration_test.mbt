///|
fn blackbox_concat(parts : Array[Bytes]) -> Bytes {
  let output : Array[Byte] = []
  for part in parts {
    for index in 0..<part.length() {
      output.push(part[index])
    }
  }
  Bytes::from_array(output)
}

///|
fn blackbox_prefix_int(
  output : Array[Byte],
  value : Int32,
  prefix_bits : Int32,
  high_bits : Int32,
) -> Unit {
  let mask = (1 << prefix_bits) - 1
  if value < mask {
    output.push((high_bits | value).to_byte())
    return
  }
  output.push((high_bits | mask).to_byte())
  let mut remaining = value - mask
  while remaining >= 128 {
    output.push(((remaining & 0x7f) | 0x80).to_byte())
    remaining = remaining >> 7
  }
  output.push(remaining.to_byte())
}

///|
fn blackbox_qpack_literal_fields(fields : Array[(String, String)]) -> Bytes {
  let output : Array[Byte] = []
  output.push((0 : Byte))
  output.push((0 : Byte))
  for field in fields {
    let (name, value) = field
    let name_bytes = @utf8.encode(name)
    blackbox_prefix_int(output, name_bytes.length(), 3, 0x20)
    for index in 0..<name_bytes.length() {
      output.push(name_bytes[index])
    }
    let value_bytes = @utf8.encode(value)
    blackbox_prefix_int(output, value_bytes.length(), 7, 0)
    for index in 0..<value_bytes.length() {
      output.push(value_bytes[index])
    }
  }
  Bytes::from_array(output)
}

///|
fn blackbox_frame(frame_type : UInt64, payload : Bytes) -> Bytes {
  blackbox_concat([
    @http3.encode_quic_varint(frame_type).unwrap(),
    @http3.encode_quic_varint(payload.length().to_uint64()).unwrap(),
    payload,
  ])
}

///|
fn blackbox_settings(entries : Array[(UInt64, UInt64)]) -> Bytes {
  let payload : Array[Byte] = []
  for entry in entries {
    let (identifier, value) = entry
    let id_bytes = @http3.encode_quic_varint(identifier).unwrap()
    let value_bytes = @http3.encode_quic_varint(value).unwrap()
    for index in 0..<id_bytes.length() {
      payload.push(id_bytes[index])
    }
    for index in 0..<value_bytes.length() {
      payload.push(value_bytes[index])
    }
  }
  blackbox_frame(0x04UL, Bytes::from_array(payload))
}

///|
fn blackbox_connect_request() -> Bytes {
  let section = blackbox_qpack_literal_fields([
    (":method", "CONNECT"),
    (":scheme", "https"),
    (":authority", "localhost:4433"),
    (":path", "/moq"),
    (":protocol", "webtransport"),
    ("origin", "https://example.com"),
    ("sec-webtransport-http3-draft02", "1"),
    ("wt-available-protocols", "\"moqt-22\""),
  ])
  blackbox_frame(0x01UL, section)
}

///|
fn blackbox_response_headers() -> Bytes {
  let section = blackbox_qpack_literal_fields([
    (":status", "200"),
    ("sec-webtransport-http3-draft", "draft02"),
    ("wt-protocol", "\"moqt-22\""),
  ])
  blackbox_frame(0x01UL, section)
}

///|
test "public api webtransport handshake" {
  let server = @http3.Server::new(3L, protocols=["moqt-22"])
  let initial = server.take_actions()
  assert_eq(initial.length(), 1)
  match initial[0] {
    Send(stream_id~, data~, fin~) => {
      assert_eq(stream_id, 3L)
      assert_eq(fin, false)
      let (stream_type, _) = @http3.decode_quic_varint(data, 0).unwrap()
      assert_eq(stream_type, 0UL)
    }
    _ => assert_true(false)
  }
  let control = blackbox_concat([
    b"\x00",
    blackbox_settings([(0x2b603742UL, 1UL), (0x33UL, 1UL)]),
  ])
  server.on_stream_started(2L, Unidirectional)
  server.on_stream_data(2L, control)
  assert_true(server.take_actions().is_empty())
  assert_true(server.take_events().is_empty())
  server.on_stream_started(0L, Bidirectional)
  let request = blackbox_connect_request()
  server.on_stream_data(0L, request[:request.length() - 1].to_owned())
  assert_true(server.take_events().is_empty())
  server.on_stream_data(
    0L,
    request[request.length() - 1:request.length()].to_owned(),
  )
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
  let actions = server.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    Send(stream_id~, data~, fin~) => {
      assert_eq(stream_id, 0L)
      assert_eq(fin, false)
      let text = @utf8.decode_lossy(data)
      assert_true(text.contains(":status"))
      assert_true(text.contains("200"))
      assert_true(text.contains("sec-webtransport-http3-draft"))
      assert_true(text.contains("draft02"))
      assert_true(text.contains("wt-protocol"))
      assert_true(text.contains("\"moqt-22\""))
    }
    _ => assert_true(false)
  }
  assert_true(server.session_established())
  assert_eq(server.session_id(), Some(0L))
  assert_true(server.datagrams_enabled())
}

///|
test "public api data streams and datagrams" {
  let server = @http3.Server::new(3L, protocols=["moqt-22"])
  let _ = server.take_actions()
  let control = blackbox_concat([
    b"\x00",
    blackbox_settings([(0x2b603742UL, 1UL), (0x33UL, 1UL)]),
  ])
  server.on_stream_started(2L, Unidirectional)
  server.on_stream_data(2L, control)
  server.on_stream_started(0L, Bidirectional)
  server.on_stream_data(0L, blackbox_connect_request())
  let _ = server.take_actions()
  let _ = server.take_events()
  server.on_stream_started(6L, Unidirectional)
  server.on_stream_data(
    6L,
    blackbox_concat([@http3.webtransport_uni_preamble(0L).unwrap(), b"hi"]),
  )
  assert_eq(server.take_events(), [
    StreamStarted(stream_id=6L, direction=Unidirectional),
    StreamData(stream_id=6L, data=b"hi"),
  ])
  let datagram = blackbox_concat([
    @http3.http_datagram_prefix(0L).unwrap(),
    b"payload",
  ])
  server.on_datagram(datagram)
  assert_eq(server.take_events(), [Datagram(b"payload")])
  server.on_stream_data(0L, @http3.close_webtransport_data_frame(5U, "bye"))
  assert_eq(server.take_events(), [
    SessionClosed(error_code=5U, reason="bye", local_close=false),
  ])
  assert_true(!server.session_established())
}

///|
test "public api webtransport client handshake" {
  let client = @http3.Client::new(2L, 0L, "localhost:4433", "/moq", "moqt-22")
  let initial = client.take_actions()
  assert_eq(initial.length(), 1)
  match initial[0] {
    Send(stream_id~, data~, fin~) => {
      assert_eq(stream_id, 2L)
      assert_eq(fin, false)
      let (stream_type, _) = @http3.decode_quic_varint(data, 0).unwrap()
      assert_eq(stream_type, 0UL)
    }
    _ => assert_true(false)
  }
  let control = blackbox_concat([
    b"\x00",
    blackbox_settings([(0x2b603742UL, 1UL), (0x33UL, 1UL)]),
  ])
  client.on_stream_started(3L, Unidirectional)
  client.on_stream_data(3L, control)
  let actions = client.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    Send(stream_id~, data~, fin~) => {
      assert_eq(stream_id, 0L)
      assert_eq(fin, false)
      let text = @utf8.decode_lossy(data)
      assert_true(text.contains("CONNECT"))
      assert_true(text.contains("webtransport"))
      assert_true(text.contains("moqt-22"))
    }
    _ => assert_true(false)
  }
  client.on_stream_data(0L, blackbox_response_headers())
  let events = client.take_events()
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
  assert_true(client.session_established())
  assert_true(client.datagrams_enabled())
  assert_eq(client.negotiated_protocol(), Some("moqt-22"))
  let datagram = blackbox_concat([
    @http3.http_datagram_prefix(0L).unwrap(),
    b"payload",
  ])
  client.on_datagram(datagram)
  assert_eq(client.take_events(), [Datagram(b"payload")])
  client.close_webtransport_session(5U, "bye")
  assert_eq(client.take_events(), [
    SessionClosed(error_code=5U, reason="bye", local_close=true),
  ])
  let close_actions = client.take_actions()
  assert_eq(close_actions.length(), 1)
  match close_actions[0] {
    Send(stream_id~, data~, fin~) => {
      assert_eq(stream_id, 0L)
      assert_eq(data, @http3.close_webtransport_data_frame(5U, "bye"))
      assert_eq(fin, true)
    }
    _ => assert_true(false)
  }
}
