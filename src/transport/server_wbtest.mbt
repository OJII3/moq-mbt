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
test "server error buffer decoding stops at NUL" {
  assert_eq(
    server_error_message(b"useful message\x00ignored"),
    "useful message",
  )
  assert_eq(server_error_message(b"\x00"), "")
  assert_eq(server_error_message(b""), "")
}

///|
test "closed server rejects lifecycle operations" {
  let server = Server::{ raw: None, }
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
