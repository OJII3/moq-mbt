///|
fn settings_payload_for_test(entries : Array[(UInt64, UInt64)]) -> Bytes {
  let output : Array[Byte] = []
  for entry in entries {
    let (identifier, value) = entry
    append_varint_into(output, identifier)
    append_varint_into(output, value)
  }
  Bytes::from_array(output)
}

///|
test "parse client settings" {
  let empty = parse_client_settings(b"").unwrap()
  assert_true(!empty.h3_datagram && !empty.enable_webtransport)
  let payload = settings_payload_for_test([
    (0x01UL, 0UL),
    (0x07UL, 0UL),
    (0x08UL, 1UL),
    (0x33UL, 1UL),
    (0x2b603742UL, 1UL),
  ])
  let settings = parse_client_settings(payload).unwrap()
  assert_true(settings.h3_datagram)
  assert_true(settings.enable_webtransport)
  // Unknown settings are ignored.
  let payload = settings_payload_for_test([(0x4242UL, 123UL), (0x33UL, 1UL)])
  let settings = parse_client_settings(payload).unwrap()
  assert_true(settings.h3_datagram)
  assert_true(!settings.enable_webtransport)
  // The client may advertise a QPACK capacity; this server still uses zero.
  let payload = settings_payload_for_test([(0x01UL, 4096UL)])
  assert_true(parse_client_settings(payload) is Some(_))
}

///|
test "parse client settings rejects malformed input" {
  // Duplicate identifiers.
  assert_true(
    parse_client_settings(
      settings_payload_for_test([(0x33UL, 1UL), (0x33UL, 1UL)]),
    )
    is None,
  )
  // HTTP/2 reserved setting identifiers 0x02..0x05.
  for identifier in [0x02UL, 0x03UL, 0x04UL, 0x05UL] {
    assert_true(
      parse_client_settings(settings_payload_for_test([(identifier, 1UL)]))
      is None,
    )
  }
  // Boolean settings accept only 0 and 1.
  assert_true(
    parse_client_settings(settings_payload_for_test([(0x33UL, 2UL)])) is None,
  )
  assert_true(
    parse_client_settings(settings_payload_for_test([(0x2b603742UL, 2UL)]))
    is None,
  )
  assert_true(
    parse_client_settings(settings_payload_for_test([(0x08UL, 2UL)])) is None,
  )
  // Truncated identifier or value.
  assert_true(parse_client_settings(b"\x33") is None)
  assert_true(parse_client_settings(b"\x33\x80") is None)
  assert_true(parse_client_settings(b"\x01") is None)
}

///|
test "parse client settings detects duplicates across many entries" {
  let entries : Array[(UInt64, UInt64)] = []
  for index in 0..<200 {
    entries.push((0x1000UL + index.to_uint64(), 0UL))
  }
  assert_true(
    parse_client_settings(settings_payload_for_test(entries)) is Some(_),
  )
  entries.push((0x1000UL, 0UL))
  assert_true(parse_client_settings(settings_payload_for_test(entries)) is None)
}
