///|
fn http_test_request(text : String) -> Array[Byte] {
  let out : Array[Byte] = []
  for byte in @utf8.encode(text) {
    out.push(byte)
  }
  out
}

///|
fn http_test_route(request : String) -> HttpCertificateRoute {
  let bytes = http_test_request(request)
  let header_end = match find_http_header_end(bytes) {
    Some(value) => value
    None => return BadRequest
  }
  classify_http_request(bytes, header_end)
}

///|
test "HTTP certificate route accepts GET with optional query only" {
  assert_true(
    http_test_route(
      "GET /certificate.sha256 HTTP/1.1\r\nHost: localhost\r\n\r\n",
    )
    is Fingerprint,
  )
  assert_true(
    http_test_route("GET /certificate.sha256?x=1 HTTP/1.0\r\n\r\n")
    is Fingerprint,
  )
  assert_true(http_test_route("GET /other HTTP/1.1\r\n\r\n") is NotFound)
  assert_true(
    http_test_route("POST /certificate.sha256 HTTP/1.1\r\n\r\n")
    is MethodNotAllowed,
  )
  assert_true(
    http_test_route("GET /certificate.sha256 HTTP/2.0\r\n\r\n") is BadRequest,
  )
  assert_true(http_test_route("garbage\r\n\r\n") is BadRequest)
  assert_true(
    http_test_route("GET /certificate.sha256 HTTP/1.1\r\n") is BadRequest,
  )
  assert_true(
    find_http_header_end(http_test_request("GET /\r\n\r\n")) is Some(_),
  )
  assert_true(find_http_header_end(http_test_request("GET /\r\n")) is None)
}

///|
test "HTTP certificate response carries the lowercase fingerprint body" {
  let fingerprint = @utf8.encode(
    "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
  )
  let response = http_certificate_response(Fingerprint, fingerprint)
  let text = @utf8.decode_lossy(response)
  assert_true(text.has_prefix("HTTP/1.1 200 OK\r\n"))
  assert_true(text.contains("Content-Type: text/plain; charset=utf-8\r\n"))
  assert_true(text.contains("Content-Length: 64\r\n"))
  assert_true(text.contains("Connection: close\r\n\r\n"))
  assert_true(
    text.has_suffix(
      "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
    ),
  )
  let not_found = @utf8.decode_lossy(
    http_certificate_response(NotFound, fingerprint),
  )
  assert_true(not_found.has_prefix("HTTP/1.1 404 Not Found\r\n"))
  let not_allowed = @utf8.decode_lossy(
    http_certificate_response(MethodNotAllowed, fingerprint),
  )
  assert_true(not_allowed.has_prefix("HTTP/1.1 405 Method Not Allowed\r\n"))
  assert_true(not_allowed.contains("Allow: GET\r\n"))
  let bad = @utf8.decode_lossy(
    http_certificate_response(BadRequest, fingerprint),
  )
  assert_true(bad.has_prefix("HTTP/1.1 400 Bad Request\r\n"))
  let large = @utf8.decode_lossy(
    http_certificate_response(HeaderTooLarge, fingerprint),
  )
  assert_true(
    large.has_prefix("HTTP/1.1 431 Request Header Fields Too Large\r\n"),
  )
}
