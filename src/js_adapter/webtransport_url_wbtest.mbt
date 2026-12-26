///|
test "webtransport url validation accepts https and translates moqt" {
  assert_eq(
    resolve_webtransport_url("https://example.test/path?x=1"),
    Ok("https://example.test/path?x=1"),
  )
  assert_eq(
    resolve_webtransport_url("moqt://example.test/live?q=1"),
    Ok("https://example.test/live?q=1"),
  )
  assert_eq(
    resolve_webtransport_url("https://example.test:8443/p"),
    Ok("https://example.test:8443/p"),
  )
  assert_eq(
    resolve_webtransport_url("moqt://example.test:8443/p?q=2"),
    Ok("https://example.test:8443/p?q=2"),
  )
  assert_eq(
    resolve_webtransport_url("moqt://example.test"),
    Ok("https://example.test"),
  )
}

///|
test "webtransport url validation rejects unsupported schemes" {
  assert_eq(
    resolve_webtransport_url("http://example.test/p"),
    Err(UnsupportedScheme("http:")),
  )
  assert_eq(
    resolve_webtransport_url("ftp://example.test/p"),
    Err(UnsupportedScheme("ftp:")),
  )
  assert_eq(
    resolve_webtransport_url("data:text/plain,hello"),
    Err(UnsupportedScheme("data:")),
  )
}

///|
test "webtransport url validation rejects credentials fragments and missing hosts" {
  assert_eq(
    resolve_webtransport_url("https://user:pass@example.test/p"),
    Err(UrlHasCredentials("https://user:pass@example.test/p")),
  )
  assert_eq(
    resolve_webtransport_url("https://example.test/p#fragment"),
    Err(UrlHasFragment("https://example.test/p#fragment")),
  )
  assert_eq(
    resolve_webtransport_url("moqt:path"),
    Err(MissingHost("moqt:path")),
  )
  assert_eq(
    resolve_webtransport_url("moqt:///path"),
    Err(MissingHost("moqt:///path")),
  )
}

///|
test "webtransport url validation rejects malformed input" {
  assert_eq(resolve_webtransport_url("not a url"), Err(InvalidUrl("not a url")))
  assert_eq(resolve_webtransport_url(""), Err(InvalidUrl("")))
}

///|
test "webtransport url errors carry user-facing messages" {
  assert_eq(
    UnsupportedScheme("ftp:").message(),
    "expected an https:// or moqt:// URL, got scheme ftp:",
  )
  assert_eq(
    InvalidUrl("not a url").message(),
    "invalid WebTransport URL: not a url",
  )
  assert_eq(
    MissingHost("moqt:path").message(),
    "WebTransport URL has no host name: moqt:path",
  )
  assert_eq(
    UrlHasCredentials("https://u@example.test/p").message(),
    "WebTransport URL must not contain credentials: https://u@example.test/p",
  )
  assert_eq(
    UrlHasFragment("https://example.test/p#f").message(),
    "WebTransport URL must not contain a fragment: https://example.test/p#f",
  )
  assert_eq(
    ApiUnavailable.message(),
    "WebTransport API is unavailable; use a supporting browser in a secure context",
  )
  assert_eq(
    ConnectionFailed("boom").message(),
    "WebTransport connection failed: boom",
  )
  assert_eq(
    InvalidCloseCode(-1L).message(),
    "WebTransport close code must be an unsigned 32-bit integer, got -1",
  )
  assert_eq(
    CloseReasonTooLong(1025).message(),
    "WebTransport close reason is 1025 UTF-8 bytes; the limit is 1024",
  )
}
