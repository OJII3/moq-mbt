///|
test "webtransport application error codes round-trip through the http3 range" {
  for code in [0U, 1U, 29U, 30U, 255U, 0xffffffffU] {
    let wire = @http3.webtransport_error_to_http3(code)
    assert_eq(
      @native_transport.moq_code_to_webtransport_error_code(
        code.to_uint64().reinterpret_as_int64(),
      ),
      wire.reinterpret_as_int64(),
    )
    assert_eq(
      @native_transport.webtransport_error_code_to_moq_code(wire),
      code.to_uint64().reinterpret_as_int64(),
    )
  }
}

///|
test "webtransport error codes outside 32-bit range map to zero" {
  let zero_wire = @http3.webtransport_error_to_http3(0U).reinterpret_as_int64()
  assert_eq(
    @native_transport.moq_code_to_webtransport_error_code(0x100000000L),
    zero_wire,
  )
  assert_eq(
    @native_transport.moq_code_to_webtransport_error_code(-1L),
    zero_wire,
  )
  assert_eq(@native_transport.webtransport_error_code_to_moq_code(0x1UL), 0L)
}

///|
test "server role h3 connection completes webtransport handshake and carries streams" {
  let config = @native_transport.TransportConfig::default()
  let server = @native_transport.Server::listen_tls(
    @native_transport.ServerTls::generate(["localhost", "127.0.0.1"]),
    "127.0.0.1",
    0,
    config~,
    webtransport=true,
  )
  defer server.close()
  let port = server.port()
  let fingerprint = server.certificate_sha256()
  let client_raw = @native_transport.Connection::connect_h3_with_trust(
    "127.0.0.1",
    port,
    trust=@native_transport.Trust::fingerprints([fingerprint]),
    config~,
  )
  defer client_raw.close()
  let deadline = @native_transport.monotonic_now_ms() + 5000UL
  let mut client_connected = false
  while !client_connected && @native_transport.monotonic_now_ms() < deadline {
    let event = client_raw.next_event(50) catch { _ => break }
    match event {
      Connected => client_connected = true
      _ => ()
    }
  }
  assert_true(client_connected)
  let mut server_raw : @native_transport.Connection? = None
  while server_raw is None && @native_transport.monotonic_now_ms() < deadline {
    server_raw = server.accept(50)
  }
  let server_raw = server_raw.unwrap()
  defer server_raw.close()
  let mut server_connected = false
  while !server_connected && @native_transport.monotonic_now_ms() < deadline {
    let event = server_raw.next_event(50) catch { _ => break }
    match event {
      Connected => server_connected = true
      _ => ()
    }
  }
  assert_true(server_connected)
  let connection = NativeConnection::new(server_raw, config)
  connection.process_raw_event(Connected)
  assert_true(connection.mode is H3Mode)
  let client_adapter = @native_transport.WebTransportAdapter::new_client(
    client_raw, "localhost:4433", "/moq", "moqt-22", config,
  )
  client_adapter.on_raw_event(Connected)
  let mut server_opened = false
  let mut client_opened = false
  let handshake_deadline = @native_transport.monotonic_now_ms() + 5000UL
  while !(server_opened && client_opened) &&
        @native_transport.monotonic_now_ms() < handshake_deadline {
    let server_event = connection.next_connection_event() catch { _ => Timeout }
    match server_event {
      Connected => server_opened = true
      _ => ()
    }
    let client_event = client_adapter.next_event(0) catch { _ => Timeout }
    match client_event {
      Connected => client_opened = true
      _ => ()
    }
  }
  assert_true(server_opened)
  assert_true(client_opened)
  let adapter = connection.adapter.unwrap()
  assert_true(adapter.session_established())
  assert_eq(adapter.negotiated_protocol(), Some("moqt-22"))
  assert_eq(
    RelayConnectionOps::negotiated_alpn(connection),
    Some(@protocol.alpn_bytes_for(Draft22)),
  )
  // Server-role stream sends reach the client adapter with the preamble stripped.
  let server_stream = @native_transport.ConnectionOps::open_uni_stream(
    connection,
  ) catch {
    _ => fail("server failed to open a WebTransport stream")
  }
  @native_transport.ConnectionOps::send_bytes(
    connection, server_stream, b"hello", true,
  ) catch {
    _ => fail("server failed to send on its WebTransport stream")
  }
  let mut server_data = false
  let stream_deadline = @native_transport.monotonic_now_ms() + 5000UL
  while !server_data && @native_transport.monotonic_now_ms() < stream_deadline {
    let event = client_adapter.next_event(0) catch { _ => Timeout }
    match event {
      StreamData(_, data) if data == b"hello" => server_data = true
      _ => ()
    }
  }
  assert_true(server_data)
  // Client-role stream sends reach the server connection.
  let client_stream = client_adapter.open_uni_stream() catch {
    _ => fail("client failed to open a WebTransport stream")
  }
  client_adapter.send_bytes(client_stream, b"world", fin=true) catch {
    _ => fail("client failed to send on its WebTransport stream")
  }
  let mut client_data = false
  let reply_deadline = @native_transport.monotonic_now_ms() + 5000UL
  while !client_data && @native_transport.monotonic_now_ms() < reply_deadline {
    let event = connection.next_connection_event() catch { _ => Timeout }
    match event {
      StreamData(_, data) if data == b"world" => client_data = true
      _ => ()
    }
  }
  assert_true(client_data)
  connection.close_now()
}

///|
test "low32 code mapping truncates to the WebTransport error code range" {
  assert_eq(@native_transport.moq_code_to_application_error_code(0L), 0U)
  assert_eq(@native_transport.moq_code_to_application_error_code(29L), 29U)
  assert_eq(
    @native_transport.moq_code_to_application_error_code(0x100000001L),
    1U,
  )
  assert_eq(
    @native_transport.moq_code_to_application_error_code(-1L),
    0xffffffffU,
  )
}
