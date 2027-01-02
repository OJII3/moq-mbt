///|
fn client_test_concat(parts : Array[Bytes]) -> Bytes {
  let output : Array[Byte] = []
  for part in parts {
    append_bytes_into(output, part)
  }
  Bytes::from_array(output)
}

///|
fn client_test_settings(entries : Array[(UInt64, UInt64)]) -> Bytes {
  let payload : Array[Byte] = []
  for entry in entries {
    let (identifier, value) = entry
    append_varint_into(payload, identifier)
    append_varint_into(payload, value)
  }
  http3_frame_bytes(h3_frame_settings, Bytes::from_array(payload))
}

///|
fn client_test_control(entries : Array[(UInt64, UInt64)]) -> Bytes {
  client_test_concat([b"\x00", client_test_settings(entries)])
}

///|
fn client_test_wt_settings() -> Array[(UInt64, UInt64)] {
  [
    (0x01UL, 0UL),
    (0x07UL, 0UL),
    (0x08UL, 1UL),
    (0x33UL, 1UL),
    (0x2b603742UL, 1UL),
  ]
}

///|
fn client_test_response_fields(
  status : String,
  protocol : String?,
  draft : String?,
) -> Array[(String, String)] {
  let fields : Array[(String, String)] = [(":status", status)]
  match draft {
    Some(value) => fields.push(("sec-webtransport-http3-draft", value))
    None => ()
  }
  match protocol {
    Some(value) => fields.push(("wt-protocol", "\"" + value + "\""))
    None => ()
  }
  fields
}

///|
fn client_test_response_frame(fields : Array[(String, String)]) -> Bytes {
  http3_frame_bytes(h3_frame_headers, encode_qpack_field_section(fields))
}

///|
fn client_test_ok_response() -> Bytes {
  client_test_response_frame(
    client_test_response_fields("200", Some("moqt-22"), Some("draft02")),
  )
}

///|
fn client_test_header_fields(data : Bytes) -> Array[(String, String)]? {
  let (frame_type, after_type) = match decode_quic_varint(data, 0) {
    Some(value) => value
    None => return None
  }
  if frame_type != h3_frame_headers {
    return None
  }
  let (length, after_length) = match decode_quic_varint(data, after_type) {
    Some(value) => value
    None => return None
  }
  if length != (data.length() - after_length).to_uint64() {
    return None
  }
  decode_qpack_field_section(data[after_length:].to_owned())
}

///|
fn client_test_header(
  fields : Array[(String, String)],
  name : String,
) -> String? {
  for field in fields {
    let (field_name, value) = field
    if field_name == name {
      return Some(value)
    }
  }
  None
}

///|
fn client_test_new() -> Client {
  Client::new(2L, 0L, "localhost:4433", "/moq", "moqt-22")
}

///|
fn client_test_feed_server_settings(
  client : Client,
  entries : Array[(UInt64, UInt64)],
) -> Unit {
  client.on_stream_started(3L, Unidirectional)
  client.on_stream_data(3L, client_test_control(entries))
}

///|
fn client_test_handshake() -> Client {
  let client = client_test_new()
  let _ = client.take_actions()
  client_test_feed_server_settings(client, client_test_wt_settings())
  let _ = client.take_actions()
  client.on_stream_data(0L, client_test_ok_response())
  let _ = client.take_actions()
  let _ = client.take_events()
  client
}

///|
test "client queues control stream and defers connect request" {
  let client = client_test_new()
  let actions = client.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    Send(stream_id~, data~, fin~) => {
      assert_eq(stream_id, 2L)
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
  assert_true(client.take_events().is_empty())
  assert_true(!client.session_established())
  client_test_feed_server_settings(client, client_test_wt_settings())
  let request_actions = client.take_actions()
  assert_eq(request_actions.length(), 1)
  match request_actions[0] {
    Send(stream_id~, data~, fin~) => {
      assert_eq(stream_id, 0L)
      assert_eq(fin, false)
      let fields = client_test_header_fields(data).unwrap()
      assert_eq(client_test_header(fields, ":method"), Some("CONNECT"))
      assert_eq(client_test_header(fields, ":protocol"), Some("webtransport"))
      assert_eq(client_test_header(fields, ":scheme"), Some("https"))
      assert_eq(
        client_test_header(fields, ":authority"),
        Some("localhost:4433"),
      )
      assert_eq(client_test_header(fields, ":path"), Some("/moq"))
      assert_eq(
        client_test_header(fields, "origin"),
        Some("https://localhost:4433"),
      )
      assert_eq(
        client_test_header(fields, "sec-webtransport-http3-draft02"),
        Some("1"),
      )
      assert_eq(
        client_test_header(fields, "wt-available-protocols"),
        Some("\"moqt-22\""),
      )
    }
    _ => assert_true(false)
  }
  assert_true(client.take_events().is_empty())
}

///|
test "client establishes session on valid response" {
  let client = client_test_new()
  let _ = client.take_actions()
  client_test_feed_server_settings(client, client_test_wt_settings())
  let _ = client.take_actions()
  assert_true(!client.session_established())
  assert_true(!client.datagrams_enabled())
  client.on_stream_data(0L, client_test_ok_response())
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
  assert_eq(client.session_id(), Some(0L))
  assert_eq(client.negotiated_protocol(), Some("moqt-22"))
  assert_true(client.datagrams_enabled())
}

///|
test "client rejects non-200 response" {
  let client = client_test_new()
  let _ = client.take_actions()
  client_test_feed_server_settings(client, client_test_wt_settings())
  let _ = client.take_actions()
  client.on_stream_data(
    0L,
    client_test_response_frame(
      client_test_response_fields("400", Some("moqt-22"), Some("draft02")),
    ),
  )
  let events = client.take_events()
  assert_eq(events.length(), 1)
  match events[0] {
    SessionClosed(error_code~, reason~, ..) => {
      assert_eq(error_code, 0U)
      assert_true(reason.contains("HTTP 400"))
    }
    _ => assert_true(false)
  }
  assert_true(!client.session_established())
  let actions = client.take_actions()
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
test "client rejects mismatched or missing wt-protocol" {
  let wrong = client_test_new()
  let _ = wrong.take_actions()
  client_test_feed_server_settings(wrong, client_test_wt_settings())
  let _ = wrong.take_actions()
  wrong.on_stream_data(
    0L,
    client_test_response_frame(
      client_test_response_fields("200", Some("moqt-18"), Some("draft02")),
    ),
  )
  assert_true(!wrong.session_established())
  let wrong_events = wrong.take_events()
  assert_eq(wrong_events.length(), 1)
  match wrong_events[0] {
    SessionClosed(..) => assert_true(true)
    _ => assert_true(false)
  }
  let missing = client_test_new()
  let _ = missing.take_actions()
  client_test_feed_server_settings(missing, client_test_wt_settings())
  let _ = missing.take_actions()
  missing.on_stream_data(
    0L,
    client_test_response_frame(
      client_test_response_fields("200", None, Some("draft02")),
    ),
  )
  assert_true(!missing.session_established())
  assert_eq(missing.take_events().length(), 1)
}

///|
test "client rejects unsupported draft response" {
  let client = client_test_new()
  let _ = client.take_actions()
  client_test_feed_server_settings(client, client_test_wt_settings())
  let _ = client.take_actions()
  client.on_stream_data(
    0L,
    client_test_response_frame(
      client_test_response_fields("200", Some("moqt-22"), Some("draft01")),
    ),
  )
  assert_true(!client.session_established())
  let events = client.take_events()
  assert_eq(events.length(), 1)
  match events[0] {
    SessionClosed(reason~, ..) => assert_true(reason.contains("draft01"))
    _ => assert_true(false)
  }
}

///|
test "client requires server WebTransport setting before request" {
  let client = client_test_new()
  let _ = client.take_actions()
  client_test_feed_server_settings(client, [(0x33UL, 1UL)])
  assert_true(client.take_actions().is_empty())
  let events = client.take_events()
  assert_eq(events.length(), 1)
  match events[0] {
    SessionClosed(reason~, ..) =>
      assert_true(reason.contains("did not enable WebTransport"))
    _ => assert_true(false)
  }
  assert_true(!client.session_established())
}

///|
test "client buffers server webtransport stream until session opens" {
  let client = client_test_new()
  let _ = client.take_actions()
  client_test_feed_server_settings(client, client_test_wt_settings())
  let _ = client.take_actions()
  client.on_stream_started(7L, Unidirectional)
  client.on_stream_data(
    7L,
    client_test_concat([webtransport_uni_preamble(0L).unwrap(), b"hi"]),
  )
  assert_true(client.take_events().is_empty())
  client.on_stream_data(0L, client_test_ok_response())
  assert_eq(client.take_events(), [
    SessionOpened(
      session_id=0L,
      protocol="moqt-22",
      path="/moq",
      authority="localhost:4433",
    ),
    StreamStarted(stream_id=7L, direction=Unidirectional),
    StreamData(stream_id=7L, data=b"hi"),
  ])
}

///|
test "client rejects webtransport streams for another session" {
  let client = client_test_handshake()
  client.on_stream_started(7L, Unidirectional)
  client.on_stream_data(
    7L,
    client_test_concat([webtransport_uni_preamble(4L).unwrap(), b"x"]),
  )
  assert_true(client.take_events().is_empty())
  let uni_actions = client.take_actions()
  assert_eq(uni_actions.length(), 1)
  match uni_actions[0] {
    StopSending(stream_id~, code~) => {
      assert_eq(stream_id, 7L)
      assert_eq(code, 0x3994bd84UL)
    }
    _ => assert_true(false)
  }
  client.on_stream_started(5L, Bidirectional)
  client.on_stream_data(
    5L,
    client_test_concat([webtransport_bidi_preamble(4L).unwrap(), b"x"]),
  )
  let bidi_actions = client.take_actions()
  assert_eq(bidi_actions.length(), 2)
  match bidi_actions[0] {
    ResetStream(stream_id~, code~) => {
      assert_eq(stream_id, 5L)
      assert_eq(code, 0x3994bd84UL)
    }
    _ => assert_true(false)
  }
  match bidi_actions[1] {
    StopSending(stream_id~, code~) => {
      assert_eq(stream_id, 5L)
      assert_eq(code, 0x3994bd84UL)
    }
    _ => assert_true(false)
  }
}

///|
test "client invalid session id in preamble closes connection" {
  let client = client_test_handshake()
  client.on_stream_started(7L, Unidirectional)
  client.on_stream_data(
    7L,
    client_test_concat([webtransport_uni_preamble(2L).unwrap(), b"x"]),
  )
  let actions = client.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    CloseConnection(code~) => assert_eq(code, 0x0108UL)
    _ => assert_true(false)
  }
}

///|
test "client datagrams require session and server h3 datagram setting" {
  let disabled = client_test_new()
  let _ = disabled.take_actions()
  client_test_feed_server_settings(disabled, [(0x2b603742UL, 1UL)])
  let _ = disabled.take_actions()
  disabled.on_stream_data(0L, client_test_ok_response())
  let _ = disabled.take_events()
  assert_true(disabled.session_established())
  assert_true(!disabled.datagrams_enabled())
  disabled.on_datagram(
    client_test_concat([http_datagram_prefix(0L).unwrap(), b"payload"]),
  )
  assert_true(disabled.take_events().is_empty())
  let client = client_test_handshake()
  assert_true(client.datagrams_enabled())
  client.on_datagram(
    client_test_concat([http_datagram_prefix(0L).unwrap(), b"payload"]),
  )
  assert_eq(client.take_events(), [Datagram(b"payload")])
  client.on_datagram(
    client_test_concat([http_datagram_prefix(4L).unwrap(), b"other"]),
  )
  assert_true(client.take_events().is_empty())
}

///|
test "client receives close webtransport capsule" {
  let client = client_test_handshake()
  client.on_stream_data(0L, close_webtransport_data_frame(5U, "bye"))
  assert_eq(client.take_events(), [
    SessionClosed(error_code=5U, reason="bye", local_close=false),
  ])
  let actions = client.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    Send(stream_id~, data~, fin~) => {
      assert_eq(stream_id, 0L)
      assert_eq(data, b"")
      assert_eq(fin, true)
    }
    _ => assert_true(false)
  }
  assert_true(!client.session_established())
  client.on_stream_data(0L, b"extra")
  let after = client.take_actions()
  assert_eq(after.length(), 1)
  match after[0] {
    ResetStream(stream_id~, code~) => {
      assert_eq(stream_id, 0L)
      assert_eq(code, 0x010eUL)
    }
    _ => assert_true(false)
  }
}

///|
test "client closes webtransport session with capsule and fin" {
  let client = client_test_handshake()
  client.on_stream_started(7L, Unidirectional)
  client.on_stream_data(
    7L,
    client_test_concat([webtransport_uni_preamble(0L).unwrap(), b"x"]),
  )
  let _ = client.take_events()
  client.close_webtransport_session(7U, "bye")
  assert_eq(client.take_events(), [
    SessionClosed(error_code=7U, reason="bye", local_close=true),
  ])
  let actions = client.take_actions()
  assert_eq(actions.length(), 2)
  match actions[0] {
    StopSending(stream_id~, code~) => {
      assert_eq(stream_id, 7L)
      assert_eq(code, 0x010cUL)
    }
    _ => assert_true(false)
  }
  match actions[1] {
    Send(stream_id~, data~, fin~) => {
      assert_eq(stream_id, 0L)
      assert_eq(data, close_webtransport_data_frame(7U, "bye"))
      assert_eq(fin, true)
    }
    _ => assert_true(false)
  }
  assert_true(!client.session_established())
}

///|
test "client forwards stream reset and stop codes" {
  let client = client_test_handshake()
  client.on_stream_started(7L, Unidirectional)
  client.on_stream_data(
    7L,
    client_test_concat([webtransport_uni_preamble(0L).unwrap(), b"x"]),
  )
  let _ = client.take_events()
  let wire_reset = webtransport_error_to_http3(5U)
  let wire_stop = webtransport_error_to_http3(6U)
  client.on_stream_reset(7L, wire_reset)
  assert_eq(client.take_events(), [StreamReset(stream_id=7L, code=wire_reset)])
  client.on_send_stopped(7L, wire_stop)
  assert_eq(client.take_events(), [SendStopped(stream_id=7L, code=wire_stop)])
}

///|
test "client closes connection when critical stream closes" {
  let client = client_test_handshake()
  client.on_stream_finished(3L)
  let actions = client.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    CloseConnection(code~) => assert_eq(code, 0x0104UL)
    _ => assert_true(false)
  }
}

///|
test "client rejects non-webtransport server bidi stream" {
  let client = client_test_handshake()
  client.on_stream_started(5L, Bidirectional)
  client.on_stream_data(5L, b"\x00")
  let actions = client.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    CloseConnection(code~) => assert_eq(code, 0x0103UL)
    _ => assert_true(false)
  }
}

///|
test "client fails session when connect stream finishes before response" {
  let client = client_test_new()
  let _ = client.take_actions()
  client_test_feed_server_settings(client, client_test_wt_settings())
  let _ = client.take_actions()
  client.on_stream_finished(0L)
  let events = client.take_events()
  assert_eq(events.length(), 1)
  match events[0] {
    SessionClosed(..) => assert_true(true)
    _ => assert_true(false)
  }
  let actions = client.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    ResetStream(stream_id~, code~) => {
      assert_eq(stream_id, 0L)
      assert_eq(code, 0x010dUL)
    }
    _ => assert_true(false)
  }
}

///|
test "client closes connection on malformed server settings" {
  let duplicate = client_test_new()
  let _ = duplicate.take_actions()
  let settings = client_test_settings(client_test_wt_settings())
  duplicate.on_stream_started(3L, Unidirectional)
  duplicate.on_stream_data(
    3L,
    client_test_concat([b"\x00", settings, settings]),
  )
  let duplicate_actions = duplicate.take_actions()
  assert_eq(duplicate_actions.length(), 2)
  match duplicate_actions[1] {
    CloseConnection(code~) => assert_eq(code, 0x0105UL)
    _ => assert_true(false)
  }
  let missing = client_test_new()
  let _ = missing.take_actions()
  let unknown_frame = http3_frame_bytes(0x07UL, b"")
  missing.on_stream_started(3L, Unidirectional)
  missing.on_stream_data(
    3L,
    client_test_concat([b"\x00", unknown_frame, settings]),
  )
  let missing_actions = missing.take_actions()
  assert_eq(missing_actions.length(), 1)
  match missing_actions[0] {
    CloseConnection(code~) => assert_eq(code, 0x010aUL)
    _ => assert_true(false)
  }
}

///|
test "client parses response across single-byte chunks" {
  let client = client_test_new()
  let _ = client.take_actions()
  client_test_feed_server_settings(client, client_test_wt_settings())
  let _ = client.take_actions()
  let response = client_test_ok_response()
  for index in 0..<(response.length() - 1) {
    client.on_stream_data(0L, response[index:index + 1].to_owned())
    assert_true(client.take_events().is_empty())
  }
  assert_true(!client.session_established())
  client.on_stream_data(
    0L,
    response[response.length() - 1:response.length()].to_owned(),
  )
  assert_true(client.session_established())
  assert_eq(client.take_events().length(), 1)
}

///|
test "client accepts any 2xx response status" {
  for status in ["201", "204", "299"] {
    let client = client_test_new()
    let _ = client.take_actions()
    client_test_feed_server_settings(client, client_test_wt_settings())
    let _ = client.take_actions()
    client.on_stream_data(
      0L,
      client_test_response_frame(
        client_test_response_fields(status, Some("moqt-22"), Some("draft02")),
      ),
    )
    assert_true(client.session_established())
    assert_eq(client.take_events().length(), 1)
  }
  for status in ["199", "300", "404"] {
    let client = client_test_new()
    let _ = client.take_actions()
    client_test_feed_server_settings(client, client_test_wt_settings())
    let _ = client.take_actions()
    client.on_stream_data(
      0L,
      client_test_response_frame(
        client_test_response_fields(status, Some("moqt-22"), Some("draft02")),
      ),
    )
    assert_false(client.session_established())
    assert_eq(client.take_events().length(), 1)
  }
}

///|
test "client clears session state after connection close" {
  let client = client_test_handshake()
  assert_true(client.session_established())
  assert_eq(client.session_id(), Some(0L))
  client.on_stream_finished(3L)
  assert_false(client.session_established())
  assert_eq(client.session_id(), None)
  assert_eq(client.negotiated_protocol(), None)
  assert_false(client.datagrams_enabled())
}

///|
test "client session id is unavailable before establishment" {
  let client = client_test_new()
  assert_eq(client.session_id(), None)
  assert_eq(client.negotiated_protocol(), None)
}

///|
test "client does not establish after a rejected response" {
  let client = client_test_new()
  let _ = client.take_actions()
  client_test_feed_server_settings(client, client_test_wt_settings())
  let _ = client.take_actions()
  client.on_stream_data(
    0L,
    client_test_response_frame(
      client_test_response_fields("400", Some("moqt-22"), Some("draft02")),
    ),
  )
  let _ = client.take_events()
  let _ = client.take_actions()
  client.on_stream_data(0L, client_test_ok_response())
  assert_false(client.session_established())
  assert_eq(client.session_id(), None)
  assert_true(client.take_events().is_empty())
}

///|
test "client ignores responses after a connection close" {
  let client = client_test_new()
  let _ = client.take_actions()
  client_test_feed_server_settings(client, client_test_wt_settings())
  let _ = client.take_actions()
  client.on_stream_finished(3L)
  let _ = client.take_actions()
  client.on_stream_data(0L, client_test_ok_response())
  assert_false(client.session_established())
  assert_eq(client.session_id(), None)
  assert_true(client.take_events().is_empty())
}

///|
test "client rejects a pre-session stream over the byte limit" {
  let client = client_test_new()
  let _ = client.take_actions()
  client_test_feed_server_settings(client, client_test_wt_settings())
  let _ = client.take_actions()
  client.on_stream_started(7L, Unidirectional)
  client.on_stream_data(
    7L,
    client_test_concat([
      webtransport_uni_preamble(0L).unwrap(),
      Bytes::make(max_buffered_stream_bytes + 1, 0x61),
    ]),
  )
  let actions = client.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    StopSending(stream_id~, code~) => {
      assert_eq(stream_id, 7L)
      assert_eq(code, 0x3994bd84UL)
    }
    _ => assert_true(false)
  }
}

///|
test "client rejects pre-session streams beyond the stream limit" {
  let client = client_test_new()
  let _ = client.take_actions()
  client_test_feed_server_settings(client, client_test_wt_settings())
  let _ = client.take_actions()
  let mut index = 0
  while index < max_buffered_streams {
    let id = 7L + index.to_int64() * 4L
    client.on_stream_started(id, Unidirectional)
    client.on_stream_data(
      id,
      client_test_concat([webtransport_uni_preamble(0L).unwrap(), b"x"]),
    )
    index += 1
  }
  assert_true(client.take_actions().is_empty())
  let overflow_id = 7L + max_buffered_streams.to_int64() * 4L
  client.on_stream_started(overflow_id, Unidirectional)
  client.on_stream_data(
    overflow_id,
    client_test_concat([webtransport_uni_preamble(0L).unwrap(), b"x"]),
  )
  let actions = client.take_actions()
  assert_eq(actions.length(), 1)
  match actions[0] {
    StopSending(stream_id~, code~) => {
      assert_eq(stream_id, overflow_id)
      assert_eq(code, 0x3994bd84UL)
    }
    _ => assert_true(false)
  }
}

///|
test "client handles a close capsule split across chunks" {
  let client = client_test_handshake()
  let frame = close_webtransport_data_frame(5U, "bye")
  for index in 0..<(frame.length() - 1) {
    client.on_stream_data(0L, frame[index:index + 1].to_owned())
    assert_true(client.take_events().is_empty())
  }
  client.on_stream_data(0L, frame[frame.length() - 1:frame.length()].to_owned())
  assert_eq(client.take_events(), [
    SessionClosed(error_code=5U, reason="bye", local_close=false),
  ])
}

///|
test "client skips unknown capsules before the close capsule" {
  let client = client_test_handshake()
  let capsule = client_test_concat([
    b"\x01\x00",
    close_webtransport_capsule(9U, "x"),
  ])
  client.on_stream_data(0L, http3_data_frame(capsule))
  assert_eq(client.take_events(), [
    SessionClosed(error_code=9U, reason="x", local_close=false),
  ])
}

///|
test "client drops datagrams before the session opens" {
  let client = client_test_new()
  let _ = client.take_actions()
  client.on_datagram(
    client_test_concat([http_datagram_prefix(0L).unwrap(), b"early"]),
  )
  assert_true(client.take_events().is_empty())
}
