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
  let payload = settings_payload_for_test([(0x4242UL, 123UL), (0x33UL, 1UL)])
  let settings = parse_client_settings(payload).unwrap()
  assert_true(settings.h3_datagram)
  assert_true(!settings.enable_webtransport)
  let payload = settings_payload_for_test([(0x01UL, 4096UL)])
  assert_true(parse_client_settings(payload) is Some(_))
}

///|
test "parse client settings rejects malformed input" {
  assert_true(
    parse_client_settings(
      settings_payload_for_test([(0x33UL, 1UL), (0x33UL, 1UL)]),
    )
    is None,
  )
  for identifier in [0x02UL, 0x03UL, 0x04UL, 0x05UL] {
    assert_true(
      parse_client_settings(settings_payload_for_test([(identifier, 1UL)]))
      is None,
    )
  }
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

///|
test "server settings payload has exact bytes" {
  assert_eq(
    server_settings_payload(),
    b"\x01\x00\x07\x00\x08\x01\x33\x01\xab\x60\x37\x42\x01",
  )
}

///|
test "server and client control streams have exact bytes" {
  let expected = b"\x00\x04\x0d\x01\x00\x07\x00\x08\x01\x33\x01\xab\x60\x37\x42\x01"
  assert_eq(server_control_stream_bytes(), expected)
  assert_eq(client_control_stream_bytes(), expected)
}
