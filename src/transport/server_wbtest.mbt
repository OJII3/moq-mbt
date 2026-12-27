///|
fn expect_listen_error(
  cert_path : String,
  key_path : String,
  bind_host : String,
  port : Int32,
) -> String {
  try {
    ignore(Server::listen(cert_path, key_path, bind_host, port))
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
  assert_eq(server_extra_alpn(true), b"h3")
  assert_eq(server_extra_alpn(false), b"")
  assert_true(webtransport_listen_supported(Draft22, b"moqt-22"))
  assert_false(webtransport_listen_supported(Draft22, b"moqt-21"))
  assert_false(webtransport_listen_supported(Draft22, b"h3"))
  let message = try {
    ignore(Server::listen("", "key.pem", "127.0.0.1", 0, webtransport=true))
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
      server_status_cert_missing, 0, "cert.pem", "key.pem", "127.0.0.1",
    ),
    "certificate file not found: cert.pem",
  )
  assert_eq(
    server_listen_error_message(
      server_status_cert_inaccessible, 13, "cert.pem", "key.pem", "127.0.0.1",
    ),
    "certificate file is inaccessible: cert.pem (errno 13)",
  )
  assert_eq(
    server_listen_error_message(
      server_status_key_not_file, 0, "cert.pem", "key.pem", "127.0.0.1",
    ),
    "private key path is not a regular file: key.pem",
  )
  assert_eq(
    server_listen_error_message(
      server_status_key_unreadable, 13, "cert.pem", "key.pem", "127.0.0.1",
    ),
    "private key file is not readable: key.pem (errno 13)",
  )
  assert_eq(
    server_listen_error_message(
      server_status_invalid_host, -2, "cert.pem", "key.pem", "bad.example",
    ),
    "invalid bind host 'bad.example': resolution error -2",
  )
  assert_eq(
    server_listen_error_message(
      server_status_host_no_address, 0, "cert.pem", "key.pem", "bad.example",
    ),
    "bind host 'bad.example' did not resolve to an IPv4 or IPv6 address",
  )
  assert_eq(
    server_listen_error_message(
      server_status_credential, 42, "cert.pem", "key.pem", "127.0.0.1",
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
