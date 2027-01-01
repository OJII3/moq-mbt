///|
fn interop_url_parse(url : String) -> InteropEndpoint? {
  Some(parse_interop_endpoint(url)) catch {
    _ => None
  }
}

///|
test "interop endpoint parses raw quic and webtransport URLs" {
  let raw = interop_url_parse("moqt://127.0.0.1:4443/interop").unwrap()
  assert_eq(raw.host, "127.0.0.1")
  assert_eq(raw.port, 4443)
  assert_eq(raw.path, "/interop")
  assert_eq(raw.webtransport, false)
  let wt = interop_url_parse("https://127.0.0.1:4443/").unwrap()
  assert_eq(wt.host, "127.0.0.1")
  assert_eq(wt.port, 4443)
  assert_eq(wt.path, "/")
  assert_eq(wt.webtransport, true)
  let default_port = interop_url_parse("https://relay.example/interop?x=1").unwrap()
  assert_eq(default_port.host, "relay.example")
  assert_eq(default_port.port, 443)
  assert_eq(default_port.path, "/interop?x=1")
  let query_only = interop_url_parse("https://relay.example?x=1").unwrap()
  assert_eq(query_only.path, "/?x=1")
}

///|
test "interop endpoint parses IPv6 authorities" {
  let with_port = interop_url_parse("https://[::1]:4443/moq").unwrap()
  assert_eq(with_port.host, "::1")
  assert_eq(with_port.port, 4443)
  assert_eq(with_port.path, "/moq")
  let default_port = interop_url_parse("https://[::1]/").unwrap()
  assert_eq(default_port.host, "::1")
  assert_eq(default_port.port, 443)
  let raw = interop_url_parse("moqt://[::1]:443/interop").unwrap()
  assert_eq(raw.host, "::1")
  assert_eq(raw.port, 443)
  assert_eq(raw.path, "/interop")
  assert_eq(raw.webtransport, false)
}

///|
test "interop endpoint rejects unsupported schemes and invalid ports" {
  assert_true(interop_url_parse("http://127.0.0.1:4443/") is None)
  assert_true(interop_url_parse("https://127.0.0.1:0/") is None)
  assert_true(interop_url_parse("https://127.0.0.1:70000/") is None)
  assert_true(interop_url_parse("https://") is None)
  assert_true(interop_url_parse("https://[::1:4443/") is None)
}

///|
test "interop endpoint rejects userinfo and fragments" {
  assert_true(interop_url_parse("https://user@relay.example/") is None)
  assert_true(interop_url_parse("https://relay.example/#frag") is None)
  assert_true(interop_url_parse("moqt://relay.example/#frag") is None)
  assert_true(interop_url_parse("moqt://relay.example/path#frag") is None)
}

///|
test "interop endpoint scheme matching is case-insensitive" {
  let wt = interop_url_parse("HTTPS://relay.example:4443/interop").unwrap()
  assert_eq(wt.host, "relay.example")
  assert_eq(wt.port, 4443)
  assert_eq(wt.path, "/interop")
  assert_eq(wt.webtransport, true)
  let raw = interop_url_parse("MoQt://relay.example/interop").unwrap()
  assert_eq(raw.host, "relay.example")
  assert_eq(raw.path, "/interop")
  assert_eq(raw.webtransport, false)
}

///|
test "interop endpoint splits a query from the raw authority" {
  let raw = interop_url_parse("moqt://relay.example?x=1").unwrap()
  assert_eq(raw.host, "relay.example")
  assert_eq(raw.port, 443)
  assert_eq(raw.path, "/?x=1")
  assert_eq(raw.webtransport, false)
}

///|
test "setup_for_webtransport removes path and authority options" {
  let setup = @protocol.Setup::{
    options: [
      { kind: @protocol.setup_option_path, value: Data(b"/moq"), },
      { kind: @protocol.setup_option_authority, value: Data(b"localhost:443"), },
      {
        kind: @protocol.setup_option_moqt_implementation,
        value: Data(
          @protocol.implementation_name_bytes(
            @protocol.native_probe_product_name,
          ),
        ),
      },
    ],
  }
  let filtered = setup_for_webtransport(setup)
  assert_eq(filtered.options.length(), 1)
  assert_eq(
    filtered.options[0].kind,
    @protocol.setup_option_moqt_implementation,
  )
}
