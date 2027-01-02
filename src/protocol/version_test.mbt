///|
test "Draft 22 version table maps ALPN and implementation names" {
  assert_eq(@protocol.alpn_for(Draft22), "moqt-22")
  assert_eq(@protocol.alpn_bytes_for(Draft22), b"moqt-22")
  assert_eq(@protocol.http3_alpn, "h3")
  assert_eq(@protocol.http3_alpn_bytes(), b"h3")
  assert_true(@protocol.implementation_version.length() > 0)
  assert_eq(@protocol.native_probe_product_name, "moq-mbt")
  assert_eq(@protocol.relay_product_name, "moq-mbt-relay")
  assert_eq(@protocol.native_example_product_name, "moq-mbt-example")
  assert_eq(
    @protocol.implementation_name(@protocol.native_probe_product_name),
    "moq-mbt/\{@protocol.implementation_version}",
  )
  assert_eq(
    @protocol.implementation_name_bytes(@protocol.relay_product_name),
    @utf8.encode("moq-mbt-relay/\{@protocol.implementation_version}"),
  )
}

///|
test "ALPN negotiation result maps back to the version table" {
  assert_eq(@protocol.version_from_alpn("moqt-22"), Some(Draft22))
  assert_eq(@protocol.version_from_alpn_bytes(b"moqt-22"), Some(Draft22))
  assert_eq(@protocol.version_from_alpn("moqt-21"), None)
  assert_eq(@protocol.version_from_alpn(""), None)
  assert_eq(@protocol.version_from_alpn_bytes(b"moqt-99"), None)
  assert_eq(@protocol.version_from_alpn_bytes(b"\xff\xfe"), None)
  assert_eq(
    @protocol.version_from_alpn(@protocol.alpn_for(Draft22)),
    Some(Draft22),
  )
}

///|
test "supported version table drives ALPN and validation" {
  let versions = @protocol.supported_versions()
  assert_eq(versions, [Draft22])
  assert_eq(@protocol.default_version(), versions[versions.length() - 1])
  for version in versions {
    let alpn = @protocol.alpn_for(version)
    assert_true(alpn.length() > 0)
    assert_eq(@protocol.version_from_alpn(alpn), Some(version))
    assert_eq(
      @protocol.version_from_alpn_bytes(@protocol.alpn_bytes_for(version)),
      Some(version),
    )
    assert_true(@protocol.is_supported_version_alpn(alpn))
  }
  assert_false(@protocol.is_supported_version_alpn("moqt-21"))
  assert_false(@protocol.is_supported_version_alpn(""))
}
