///|
fn expect_listen_error(
  cert_path : String,
  key_path : String,
  bind_host : String,
  port : Int32,
) -> String {
  try {
    ignore(
      Server::listen_tls(ServerTls::files(cert_path, key_path), bind_host, port),
    )
    "accepted invalid inputs"
  } catch {
    TransportError(message) => message
    _ => "unexpected error"
  }
}

///|
test "server listen validates paths, host, and port before native setup" {
  assert_eq(
    expect_listen_error("", "key.pem", "127.0.0.1", 0),
    "invalid certificate path",
  )
  assert_eq(
    expect_listen_error("cert\u0000.pem", "key.pem", "127.0.0.1", 0),
    "invalid certificate path",
  )
  assert_eq(
    expect_listen_error("cert.pem", "", "127.0.0.1", 0),
    "invalid private key path",
  )
  assert_eq(
    expect_listen_error("cert.pem", "key\u0000.pem", "127.0.0.1", 0),
    "invalid private key path",
  )
  assert_eq(
    expect_listen_error("cert.pem", "key.pem", "", 0),
    "invalid bind host",
  )
  assert_eq(
    expect_listen_error("cert.pem", "key.pem", "local\u0000host", 0),
    "invalid bind host",
  )
  assert_eq(
    expect_listen_error("cert.pem", "key.pem", "127.0.0.1", -1),
    "invalid server port",
  )
  assert_eq(
    expect_listen_error("cert.pem", "key.pem", "127.0.0.1", 65536),
    "invalid server port",
  )
}

///|
test "webtransport listen offers h3 alongside the MoQ ALPN" {
  assert_eq(server_extra_alpn(true), @protocol.http3_alpn_bytes())
  assert_eq(server_extra_alpn(false), b"")
  assert_true(webtransport_listen_supported(Draft22, b"moqt-22"))
  assert_false(webtransport_listen_supported(Draft22, b"moqt-21"))
  assert_false(webtransport_listen_supported(Draft22, b"h3"))
  let message = try {
    ignore(
      Server::listen_tls(
        ServerTls::files("", "key.pem"),
        "127.0.0.1",
        0,
        webtransport=true,
      ),
    )
    "accepted invalid inputs"
  } catch {
    TransportError(message) => message
    _ => "unexpected error"
  }
  assert_eq(message, "invalid certificate path")
}

///|
test "server listen status codes format user-facing messages" {
  assert_eq(
    server_listen_error_message(
      server_status_codes.cert_missing,
      0,
      "cert.pem",
      "key.pem",
      "127.0.0.1",
    ),
    "certificate file not found: cert.pem",
  )
  assert_eq(
    server_listen_error_message(
      server_status_codes.cert_inaccessible,
      13,
      "cert.pem",
      "key.pem",
      "127.0.0.1",
    ),
    "certificate file is inaccessible: cert.pem (errno 13)",
  )
  assert_eq(
    server_listen_error_message(
      server_status_codes.key_not_file,
      0,
      "cert.pem",
      "key.pem",
      "127.0.0.1",
    ),
    "private key path is not a regular file: key.pem",
  )
  assert_eq(
    server_listen_error_message(
      server_status_codes.key_unreadable,
      13,
      "cert.pem",
      "key.pem",
      "127.0.0.1",
    ),
    "private key file is not readable: key.pem (errno 13)",
  )
  assert_eq(
    server_listen_error_message(
      server_status_codes.invalid_host,
      -2,
      "cert.pem",
      "key.pem",
      "bad.example",
    ),
    "invalid bind host 'bad.example': resolution error -2",
  )
  assert_eq(
    server_listen_error_message(
      server_status_codes.host_no_address,
      0,
      "cert.pem",
      "key.pem",
      "bad.example",
    ),
    "bind host 'bad.example' did not resolve to an IPv4 or IPv6 address",
  )
  assert_eq(
    server_listen_error_message(
      server_status_codes.credential,
      42,
      "cert.pem",
      "key.pem",
      "127.0.0.1",
    ),
    "TLS credential load failed (status 42); check certificate and key files",
  )
  assert_eq(
    server_listen_error_message(999, 0, "cert.pem", "key.pem", "127.0.0.1"),
    "MsQuic server initialization failed",
  )
}

///|
test "closed server rejects lifecycle operations" {
  let server = Server::{
    raw: None,
    config: TransportConfig::default(),
    version: Draft22,
    certificate_fingerprint: Bytes::make(32, 0),
  }
  server.close()
  server.close()
  let accept_closed = try {
    ignore(server.accept(0))
    false
  } catch {
    ServerClosed => true
    _ => false
  }
  assert_true(accept_closed)
  let activity_closed = try {
    ignore(server.activity())
    false
  } catch {
    ServerClosed => true
    _ => false
  }
  assert_true(activity_closed)
  let wait_closed = try {
    ignore(server.wait(0UL, -1))
    false
  } catch {
    ServerClosed => true
    _ => false
  }
  assert_true(wait_closed)
  let port_closed = try {
    ignore(server.port())
    false
  } catch {
    ServerClosed => true
    _ => false
  }
  assert_true(port_closed)
}

///|
fn server_test_concat_bytes(parts : Array[Bytes]) -> Bytes {
  let out : Array[Byte] = []
  for part in parts {
    for byte in part {
      out.push(byte)
    }
  }
  Bytes::from_array(out)
}

///|
test "server certificate fingerprint rejects a non-standard first certificate block" {
  let data = server_test_concat_bytes([
    @pem.encode("TRUSTED CERTIFICATE", b"trusted"),
    @pem.encode("CERTIFICATE", b"leaf"),
  ])
  let message = try {
    ignore(certificate_fingerprint_from_pem("cert.pem", data))
    ""
  } catch {
    TransportError(message) => message
    _ => "unexpected error"
  }
  assert_true(message.contains("unsupported certificate PEM block"))
  assert_true(message.contains("TRUSTED CERTIFICATE"))
  let normal = @pem.encode("CERTIFICATE", b"leaf")
  let fingerprint = certificate_fingerprint_from_pem("cert.pem", normal) catch {
    _ => Bytes::make(0, 0)
  }
  assert_eq(fingerprint, @sha256.sum256(b"leaf"))
}

///|
test "server status codes are packed from the single MoonBit definition" {
  let codes = ServerStatusCodes::new()
  assert_eq(codes.ok, 0)
  assert_eq(codes.cert_missing, 1)
  assert_eq(codes.invalid_argument, 18)
  assert_eq(codes.to_bytes().length(), 76)
  let values : Array[Int32] = [
    codes.ok,
    codes.cert_missing,
    codes.cert_inaccessible,
    codes.cert_not_file,
    codes.cert_unreadable,
    codes.key_missing,
    codes.key_inaccessible,
    codes.key_not_file,
    codes.key_unreadable,
    codes.invalid_host,
    codes.host_no_address,
    codes.out_of_memory,
    codes.msquic_open,
    codes.registration,
    codes.configuration,
    codes.credential,
    codes.listener_open,
    codes.listener_start,
    codes.invalid_argument,
  ]
  let seen : Map[Int32, Bool] = Map([])
  for value in values {
    assert_true(value >= 0 && value <= 18)
    assert_false(seen.contains(value))
    seen[value] = true
  }
}
