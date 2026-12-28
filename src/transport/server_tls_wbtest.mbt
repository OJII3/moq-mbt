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
      Closed(code) => {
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
      TransportClosed(_) | Closed(_) | AllocationFailed => break
      _ => ()
    }
  }
  assert_false(connected)
  assert_true(error_message.contains("does not match"))
}

///|
#warnings("-deprecated")
test "Connection::connect wrapper maps insecure and default trust like the new API" {
  let server = Server::listen_tls(
    ServerTls::generate(["localhost", "127.0.0.1"]),
    "127.0.0.1",
    0,
  )
  defer server.close()
  let port = server.port()
  let insecure_client = Connection::connect("127.0.0.1", port, insecure=true)
  defer insecure_client.close()
  let deadline = monotonic_now_ms() + 5000UL
  let mut insecure_connected = false
  while !insecure_connected && monotonic_now_ms() < deadline {
    let event = insecure_client.next_event(50) catch {
      error => fail("compatibility connect failed: \{error.to_repr()}")
    }
    match event {
      Connected => insecure_connected = true
      TransportClosed(_) | Closed(_) | AllocationFailed => break
      _ => ()
    }
  }
  assert_true(insecure_connected)
  let system_client = Connection::connect("127.0.0.1", port)
  defer system_client.close()
  let mut system_connected = false
  let mut system_failed = false
  let deadline = monotonic_now_ms() + 5000UL
  while monotonic_now_ms() < deadline && !system_connected && !system_failed {
    let event = system_client.next_event(50) catch {
      error => {
        let _ = error
        break
      }
    }
    match event {
      Connected => system_connected = true
      TransportClosed(_) | Closed(_) | AllocationFailed => system_failed = true
      _ => ()
    }
  }
  assert_false(system_connected)
  assert_true(system_failed)
}
