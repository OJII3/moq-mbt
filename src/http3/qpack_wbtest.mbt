///|
test "qpack static table has all 99 entries" {
  assert_eq(qpack_static_table_length, 99)
  assert_eq(qpack_static_entry(0UL), Some((":authority", "")))
  assert_eq(qpack_static_entry(15UL), Some((":method", "CONNECT")))
  assert_eq(qpack_static_entry(25UL), Some((":status", "200")))
  assert_eq(qpack_static_entry(90UL), Some(("origin", "")))
  assert_eq(qpack_static_entry(98UL), Some(("x-frame-options", "sameorigin")))
  assert_eq(qpack_static_entry(99UL), None)
}

///|
test "huffman decode rfc 7541 examples" {
  assert_eq(
    huffman_decode(b"\xf1\xe3\xc2\xe5\xf2\x3a\x6b\xa0\xab\x90\xf4\xff"),
    Some(b"www.example.com"),
  )
  assert_eq(huffman_decode(b"\xa8\xeb\x10\x64\x9c\xbf"), Some(b"no-cache"))
  assert_eq(huffman_decode(b"\xae\xc3\x77\x1a\x4b"), Some(b"private"))
  assert_eq(huffman_decode(b""), Some(b""))
  // EOS and invalid padding.
  assert_eq(huffman_decode(b"\xff"), None)
  assert_eq(huffman_decode(b"\xff\xff\xff\xff"), None)
  assert_eq(huffman_decode(b"\x00"), None)
}

///|
test "huffman decode all ascii symbols" {
  // Every octet encodes through the trie back to itself; the encoder is not
  // part of the package, so use the table lengths to build the bit stream.
  let input : Array[Byte] = []
  let mut accumulator = 0UL
  let mut bits = 0
  for symbol in 0..<256 {
    let code = huffman_codes[symbol]
    let length = huffman_lengths[symbol]
    accumulator = (accumulator << length) | code
    bits += length
    while bits >= 8 {
      bits -= 8
      input.push(((accumulator >> bits) & 0xffUL).to_byte())
    }
    accumulator = accumulator & ((1UL << bits) - 1UL)
  }
  if bits > 0 {
    let padding = 8 - bits
    let all_ones = (1UL << padding) - 1UL
    input.push(((accumulator << padding) | all_ones).to_byte())
  }
  let decoded = huffman_decode(Bytes::from_array(input))
  assert_true(decoded is Some(bytes) && bytes.length() == 256)
  match decoded {
    Some(bytes) =>
      for symbol in 0..<256 {
        assert_eq(bytes[symbol].to_int(), symbol)
      }
    None => assert_true(false)
  }
}

///|
test "qpack prefix integer boundaries" {
  assert_eq(qpack_decode_prefix_int(b"\x00", 0, 8), Some((0UL, 1)))
  assert_eq(qpack_decode_prefix_int(b"\xfe", 0, 8), Some((254UL, 1)))
  assert_eq(qpack_decode_prefix_int(b"\xff\x00", 0, 8), Some((255UL, 2)))
  assert_eq(qpack_decode_prefix_int(b"\xff\x01", 0, 8), Some((256UL, 2)))
  assert_eq(qpack_decode_prefix_int(b"\x07\x00", 0, 3), Some((7UL, 2)))
  assert_eq(qpack_decode_prefix_int(b"\x07\x05", 0, 3), Some((12UL, 2)))
  // Truncated continuation.
  assert_eq(qpack_decode_prefix_int(b"\x07", 0, 3), None)
  assert_eq(qpack_decode_prefix_int(b"\xff", 0, 8), None)
  assert_eq(qpack_decode_prefix_int(b"\xff\x80", 0, 8), None)
}

///|
test "qpack prefix integer encode roundtrip" {
  let values : Array[UInt64] = [
    0UL, 1UL, 6UL, 7UL, 8UL, 14UL, 15UL, 16UL, 127UL, 128UL, 1337UL, 0xffffffffUL,
    0x3fffffffffffffffUL,
  ]
  for bits in [3, 4, 5, 6, 7, 8] {
    for value in values {
      let encoded : Array[Byte] = []
      qpack_encode_prefix_int_into(encoded, value, bits, 0)
      let bytes = Bytes::from_array(encoded)
      assert_eq(
        qpack_decode_prefix_int(bytes, 0, bits),
        Some((value, bytes.length())),
      )
    }
  }
}

///|
test "qpack decode static indexed field lines" {
  // :method GET (17) and :path / (1), both static indexed.
  let fields = decode_qpack_field_section(b"\x00\x00\xd1\xc1")
  assert_eq(fields, Some([(":method", "GET"), (":path", "/")]))
}

///|
test "qpack decode literal with static name reference" {
  let fields = decode_qpack_field_section(b"\x00\x00\x50\x0bexample.com")
  assert_eq(fields, Some([(":authority", "example.com")]))
  // origin is static index 90, requiring a continuation byte.
  let fields = decode_qpack_field_section(
    b"\x00\x00\x5f\x4b\x13https://example.com",
  )
  assert_eq(fields, Some([("origin", "https://example.com")]))
}

///|
test "qpack decode literal with literal name" {
  let fields = decode_qpack_field_section(b"\x00\x00\x26x-test\x03yes")
  assert_eq(fields, Some([("x-test", "yes")]))
  // Long literal name (prefix integer continuation).
  let fields = decode_qpack_field_section(
    b"\x00\x00\x27\x17sec-webtransport-http3-draft02\x011",
  )
  assert_eq(fields, Some([("sec-webtransport-http3-draft02", "1")]))
}

///|
test "qpack decode huffman-coded name and value" {
  let fields = decode_qpack_field_section(
    b"\x00\x00\x2f\x05\xf1\xe3\xc2\xe5\xf2\x3a\x6b\xa0\xab\x90\xf4\xff\x01x",
  )
  assert_eq(fields, Some([("www.example.com", "x")]))
  let fields = decode_qpack_field_section(
    b"\x00\x00\x50\x85\xae\xc3\x77\x1a\x4b",
  )
  assert_eq(fields, Some([(":authority", "private")]))
}

///|
test "qpack rejects dynamic table references" {
  // Required Insert Count 1.
  assert_eq(decode_qpack_field_section(b"\x01\x00\xd1"), None)
  // Non-zero Delta Base and sign bit.
  assert_eq(decode_qpack_field_section(b"\x00\x01\xd1"), None)
  assert_eq(decode_qpack_field_section(b"\x00\x80\xd1"), None)
  // Indexed field line with a dynamic index.
  assert_eq(decode_qpack_field_section(b"\x00\x00\x80"), None)
  // Literal with a dynamic name reference.
  assert_eq(decode_qpack_field_section(b"\x00\x00\x40\x00"), None)
  // Post-base indexed and post-base literal name reference.
  assert_eq(decode_qpack_field_section(b"\x00\x00\x10\x00"), None)
  assert_eq(decode_qpack_field_section(b"\x00\x00\x00\x00"), None)
}

///|
test "qpack response field section roundtrips" {
  let fields : Array[(String, String)] = [
    (":status", "200"),
    ("sec-webtransport-http3-draft", "draft02"),
    ("wt-protocol", "\"moqt-22\""),
  ]
  let encoded = encode_qpack_field_section(fields)
  // Empty dynamic table prefix.
  assert_eq(encoded[0].to_int(), 0)
  assert_eq(encoded[1].to_int(), 0)
  assert_eq(decode_qpack_field_section(encoded), Some(fields))
}

///|
test "qpack malformed field sections fail" {
  // Truncated prefix.
  assert_eq(decode_qpack_field_section(b"\x00"), None)
  // Static index out of range.
  assert_eq(decode_qpack_field_section(b"\x00\x00\xff\x24"), None)
  // Truncated string value.
  assert_eq(decode_qpack_field_section(b"\x00\x00\x50\x05ab"), None)
  // Truncated literal name.
  assert_eq(decode_qpack_field_section(b"\x00\x00\x2f\x05ab"), None)
}
