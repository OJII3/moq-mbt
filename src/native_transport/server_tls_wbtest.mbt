///|
test "generated certificate listener completes a pinned handshake" {
  let server = Server::listen_tls(
    ServerTls::generate(["localhost", "127.0.0.1"]),
    "127.0.0.1",
    0,
  )
  defer server.close()
  let port = server.port()
  assert_true(port > 0)
  let fingerprint = server.certificate_sha256()
  assert_eq(fingerprint.length(), 32)
  let client = Connection::connect_with_trust(
    "127.0.0.1",
    port,
    trust=Trust::fingerprints([fingerprint]),
  )
  defer client.close()
  let deadline = monotonic_now_ms() + 5000UL
  let mut connected = false
  let mut failure = ""
  while !connected && monotonic_now_ms() < deadline {
    let event = client.next_event(50) catch {
      error => {
        match error {
          TransportError(message) => failure = message
          _ => failure = "\{error.to_repr()}"
        }
        break
      }
    }
    match event {
      Connected => connected = true
      TransportClosed(status) => {
        failure = "transport closed (\{status})"
        break
      }
      PeerClosed(code) => {
        failure = "closed (\{code})"
        break
      }
      AllocationFailed => {
        failure = "allocation failed"
        break
      }
      _ => ()
    }
  }
  assert_eq(failure, "")
  assert_true(connected)
}

///|
test "fingerprint-pinned client rejects a mismatched certificate" {
  let server = Server::listen_tls(
    ServerTls::generate(["localhost", "127.0.0.1"]),
    "127.0.0.1",
    0,
  )
  defer server.close()
  let port = server.port()
  let wrong = Bytes::make(32, 0)
  let client = Connection::connect_with_trust(
    "127.0.0.1",
    port,
    trust=Trust::fingerprints([wrong]),
  )
  defer client.close()
  let deadline = monotonic_now_ms() + 5000UL
  let mut connected = false
  let mut error_message = ""
  while monotonic_now_ms() < deadline && error_message.is_empty() && !connected {
    let event = client.next_event(50) catch {
      error => {
        match error {
          TransportError(message) => error_message = message
          _ => error_message = "\{error.to_repr()}"
        }
        break
      }
    }
    match event {
      Connected => connected = true
      TransportClosed(_) | PeerClosed(_) | AllocationFailed => break
      _ => ()
    }
  }
  assert_false(connected)
  assert_true(error_message.contains("does not match"))
}

///|
test "connect_with_alpn offers the extra ALPN after the primary" {
  let server = Server::listen_tls(
    ServerTls::generate(["localhost", "127.0.0.1"]),
    "127.0.0.1",
    0,
  )
  defer server.close()
  let port = server.port()
  let fingerprint = server.certificate_sha256()
  let client = Connection::connect_with_alpn(
    "127.0.0.1",
    port,
    alpn=@protocol.http3_alpn_bytes(),
    extra_alpn=@protocol.alpn_bytes_for(Draft22),
    trust=Trust::fingerprints([fingerprint]),
  )
  defer client.close()
  let deadline = monotonic_now_ms() + 5000UL
  let mut connected = false
  let mut failure = ""
  while !connected && monotonic_now_ms() < deadline {
    let event = client.next_event(50) catch {
      error => {
        match error {
          TransportError(message) => failure = message
          _ => failure = "\{error.to_repr()}"
        }
        break
      }
    }
    match event {
      Connected => connected = true
      TransportClosed(_) => {
        failure = "transport closed"
        break
      }
      PeerClosed(_) => {
        failure = "closed"
        break
      }
      AllocationFailed => {
        failure = "allocation failed"
        break
      }
      _ => ()
    }
  }
  assert_eq(failure, "")
  assert_true(connected)
  let negotiated = client.negotiated_alpn() catch { _ => None }
  assert_eq(negotiated, Some(@protocol.alpn_bytes_for(Draft22)))
}

///|
test "ServerTls validates sources before listening" {
  let empty_files = try {
    ServerTls::files("", "key.pem").validate()
    ""
  } catch {
    TransportError(message) => message
    _ => "unexpected error"
  }
  assert_eq(empty_files, "invalid certificate path")
  let empty_key = try {
    ServerTls::files("cert.pem", "").validate()
    ""
  } catch {
    TransportError(message) => message
    _ => "unexpected error"
  }
  assert_eq(empty_key, "invalid private key path")
  let empty_hosts = try {
    ServerTls::generate([]).validate()
    ""
  } catch {
    TransportError(message) => message
    _ => "unexpected error"
  }
  assert_true(empty_hosts.contains("at least one host"))
  let bad_host = try {
    ServerTls::generate(["host name"]).validate()
    ""
  } catch {
    TransportError(message) => message
    _ => "unexpected error"
  }
  assert_true(bad_host.contains("invalid TLS host name"))
  ServerTls::generate(["localhost", "127.0.0.1", "::1"]).validate()
}
