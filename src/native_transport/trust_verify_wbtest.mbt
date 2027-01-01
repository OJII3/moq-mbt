///|
fn test_tls_random(length : Int32) -> Bytes? {
  let out = Bytes::make(length, 0)
  if native_secure_random(out, length) != 0 {
    None
  } else {
    Some(out)
  }
}

///|
fn generate_test_cert(
  hosts : Array[String],
  now : UInt64,
) -> @tls_generate.GeneratedCertificate {
  @tls_generate.generate_self_signed_certificate(
    hosts,
    now,
    random=test_tls_random,
  ) catch {
    TlsGenerateError(message) => abort(message)
  }
}

///|
fn write_test_pem_file(prefix : String, data : Bytes) -> String {
  let status = Bytes::make(8, 0)
  let path = native_file_write_temp(
    @utf8.encode(prefix) + b"\x00",
    data,
    data.length(),
    private_temp_file_mode,
    status,
  )
  if read_i32_le(status, 0) != 0 {
    abort("could not write test PEM file")
  }
  @utf8.decode_lossy(path)
}

///|
fn verify_test_chain(
  leaf : Bytes,
  roots : Bytes,
  host : String,
  host_is_ip : Bool,
  verify_time_seconds : UInt64,
) -> (Int32, Int32) {
  let result = Bytes::make(8, 0)
  let host_bytes = @utf8.encode(host)
  native_tls_verify_server_chain(
    leaf,
    leaf.length(),
    b"",
    0,
    roots,
    roots.length(),
    host_bytes,
    host_bytes.length(),
    host_is_ip,
    tls_host_flag_no_partial_wildcards,
    verify_time_seconds,
    result,
  )
  (read_i32_le(result, 0), read_i32_le(result, 4))
}

///|
fn attempt_trusted_connect(
  host : String,
  port : Int32,
  trust : Trust,
) -> (Bool, String) {
  let client = Connection::connect_with_trust(host, port, trust~) catch {
    TransportError(message) => return (false, message)
    _ => return (false, "unexpected error")
  }
  defer client.close()
  let deadline = monotonic_now_ms() + 5000UL
  let mut connected = false
  let mut failure = ""
  while !connected && failure.is_empty() && monotonic_now_ms() < deadline {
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
        failure = "peer closed"
        break
      }
      AllocationFailed => {
        failure = "allocation failed"
        break
      }
      _ => ()
    }
  }
  if !connected && failure.is_empty() {
    failure = "timed out"
  }
  (connected, failure)
}

///|
test "tls host classification separates DNS names from IP literals" {
  assert_false(tls_host_is_ip("example.com"))
  assert_false(tls_host_is_ip("localhost"))
  assert_false(tls_host_is_ip("123"))
  assert_true(tls_host_is_ip("127.0.0.1"))
  assert_true(tls_host_is_ip("::1"))
  assert_true(tls_host_is_ip("2001:db8::1"))
  // Malformed dotted literals stay classified as IP and fail closed.
  assert_true(tls_host_is_ip("999.1.1.1"))
}

///|
test "tls verify primitive enforces hostname, validity, and custom roots" {
  let now = native_unix_time_seconds()
  let cert = generate_test_cert(["localhost", "127.0.0.1"], now)
  let (status, _) = verify_test_chain(
    cert.cert_der,
    cert.cert_pem,
    "localhost",
    false,
    now,
  )
  assert_eq(status, tls_verify_status_ok)
  let (ip_status, _) = verify_test_chain(
    cert.cert_der,
    cert.cert_pem,
    "127.0.0.1",
    true,
    now,
  )
  assert_eq(ip_status, tls_verify_status_ok)
  // Hostname mismatch is rejected by OpenSSL host verification.
  let (bad_host, host_detail) = verify_test_chain(
    cert.cert_der,
    cert.cert_pem,
    "wrong.example",
    false,
    now,
  )
  assert_eq(bad_host, tls_verify_status_verify_failed)
  assert_eq(host_detail, 62)
  // An IP literal against a DNS-only certificate is rejected.
  let dns_only = generate_test_cert(["localhost"], now)
  let (ip_mismatch, ip_detail) = verify_test_chain(
    dns_only.cert_der,
    dns_only.cert_pem,
    "127.0.0.1",
    true,
    now,
  )
  assert_eq(ip_mismatch, tls_verify_status_verify_failed)
  assert_eq(ip_detail, 64)
  // Validity comes from the time supplied by MoonBit.
  let (expired, expired_detail) = verify_test_chain(
    cert.cert_der,
    cert.cert_pem,
    "localhost",
    false,
    now + 15UL * 24UL * 3600UL,
  )
  assert_eq(expired, tls_verify_status_verify_failed)
  assert_eq(expired_detail, 10)
  let (early, early_detail) = verify_test_chain(
    cert.cert_der,
    cert.cert_pem,
    "localhost",
    false,
    now - 2UL * 24UL * 3600UL,
  )
  assert_eq(early, tls_verify_status_verify_failed)
  assert_eq(early_detail, 9)
  // Only the supplied root verifies the chain.
  let other = generate_test_cert(["localhost"], now)
  let (wrong_root, _) = verify_test_chain(
    cert.cert_der,
    other.cert_pem,
    "localhost",
    false,
    now,
  )
  assert_eq(wrong_root, tls_verify_status_verify_failed)
  // Malformed inputs and host-mode mismatches fail closed.
  let (invalid, _) = verify_test_chain(
    b"",
    cert.cert_pem,
    "localhost",
    false,
    now,
  )
  assert_eq(invalid, tls_verify_status_invalid_input)
  let (bad_mode, _) = verify_test_chain(
    cert.cert_der,
    cert.cert_pem,
    "localhost",
    true,
    now,
  )
  assert_eq(bad_mode, tls_verify_status_param)
  let (bad_leaf, _) = verify_test_chain(
    b"\x30",
    cert.cert_pem,
    "localhost",
    false,
    now,
  )
  assert_eq(bad_leaf, tls_verify_status_leaf_parse)
}

///|
test "roots trust with system=false verifies hostname and custom root end to end" {
  let now = native_unix_time_seconds()
  let cert = generate_test_cert(["localhost", "127.0.0.1"], now)
  let cert_path = write_test_pem_file("moq-test-cert-", cert.cert_pem)
  let key_path = write_test_pem_file("moq-test-key-", cert.key_pem)
  defer remove_temp_file(cert_path)
  defer remove_temp_file(key_path)
  let server = Server::listen_tls(
    ServerTls::files(cert_path, key_path),
    "127.0.0.1",
    0,
  )
  defer server.close()
  let port = server.port()
  let (connected, failure) = attempt_trusted_connect(
    "127.0.0.1",
    port,
    Trust::roots([cert_path], system=false),
  )
  assert_eq(failure, "")
  assert_true(connected)
  let dns_cert = generate_test_cert(["localhost"], now)
  let dns_cert_path = write_test_pem_file("moq-test-cert-", dns_cert.cert_pem)
  let dns_key_path = write_test_pem_file("moq-test-key-", dns_cert.key_pem)
  defer remove_temp_file(dns_cert_path)
  defer remove_temp_file(dns_key_path)
  let dns_server = Server::listen_tls(
    ServerTls::files(dns_cert_path, dns_key_path),
    "127.0.0.1",
    0,
  )
  defer dns_server.close()
  let (dns_connected, dns_failure) = attempt_trusted_connect(
    "127.0.0.1",
    dns_server.port(),
    Trust::roots([dns_cert_path], system=false),
  )
  assert_false(dns_connected)
  assert_true(dns_failure.contains("verification failed"))
  // A different root must not trust the first server's certificate.
  let (wrong_connected, wrong_failure) = attempt_trusted_connect(
    "127.0.0.1",
    port,
    Trust::roots([dns_cert_path], system=false),
  )
  assert_false(wrong_connected)
  assert_true(wrong_failure.contains("verification failed"))
}
