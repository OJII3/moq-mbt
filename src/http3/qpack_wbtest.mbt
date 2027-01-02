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
  assert_eq(huffman_decode(b"\xff"), None)
  assert_eq(huffman_decode(b"\xff\xff\xff\xff"), None)
  assert_eq(huffman_decode(b"\x00"), None)
}

///|
test "huffman decode rejects padding longer than seven bits" {
  assert_eq(huffman_decode(b"\x07\xff"), None)
}

///|
test "huffman decode all ascii symbols" {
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
      let length = qpack_prefix_int_length(value, bits)
      let encoded = FixedArray::make(length, (0 : Byte))
      let next = qpack_write_prefix_int_at(encoded, 0, value, bits, 0)
      assert_eq(next, length)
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
  let fields = decode_qpack_field_section(b"\x00\x00\xd1\xc1")
  assert_eq(fields, Some([(":method", "GET"), (":path", "/")]))
}

///|
test "qpack decode literal with static name reference" {
  let fields = decode_qpack_field_section(b"\x00\x00\x50\x0bexample.com")
  assert_eq(fields, Some([(":authority", "example.com")]))
  let fields = decode_qpack_field_section(
    b"\x00\x00\x5f\x4b\x13https://example.com",
  )
  assert_eq(fields, Some([("origin", "https://example.com")]))
}

///|
test "qpack decode literal with literal name" {
  let fields = decode_qpack_field_section(b"\x00\x00\x26x-test\x03yes")
  assert_eq(fields, Some([("x-test", "yes")]))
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
  assert_eq(decode_qpack_field_section(b"\x01\x00\xd1"), None)
  assert_eq(decode_qpack_field_section(b"\x00\x01\xd1"), None)
  assert_eq(decode_qpack_field_section(b"\x00\x80\xd1"), None)
  assert_eq(decode_qpack_field_section(b"\x00\x00\x80"), None)
  assert_eq(decode_qpack_field_section(b"\x00\x00\x40\x00"), None)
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
  assert_eq(encoded[0].to_int(), 0)
  assert_eq(encoded[1].to_int(), 0)
  assert_eq(decode_qpack_field_section(encoded), Some(fields))
}

///|
/// Reference encoder using the Array-based prefix writer, kept independent of
/// the preallocated FixedArray path in `encode_qpack_field_section`.
fn qpack_reference_prefix_int_into(
  output : Array[Byte],
  value : UInt64,
  prefix_bits : Int32,
  first_byte_flags : Int32,
) -> Unit {
  let mask = (1 << prefix_bits) - 1
  if value < mask.to_uint64() {
    output.push((first_byte_flags | value.to_int()).to_byte())
    return
  }
  output.push((first_byte_flags | mask).to_byte())
  let mut remaining = value - mask.to_uint64()
  while remaining >= 128UL {
    output.push(((remaining & 0x7fUL) | 0x80UL).to_byte())
    remaining = remaining >> 7
  }
  output.push(remaining.to_byte())
}

///|
fn qpack_reference_field_section(fields : Array[(String, String)]) -> Bytes {
  let output : Array[Byte] = [(0 : Byte), (0 : Byte)]
  for name_and_value in fields {
    let (name, value) = name_and_value
    let name_bytes = @utf8.encode(name)
    qpack_reference_prefix_int_into(
      output,
      name_bytes.length().to_uint64(),
      3,
      0x20,
    )
    for index in 0..<name_bytes.length() {
      output.push(name_bytes[index])
    }
    let value_bytes = @utf8.encode(value)
    qpack_reference_prefix_int_into(
      output,
      value_bytes.length().to_uint64(),
      7,
      0,
    )
    for index in 0..<value_bytes.length() {
      output.push(value_bytes[index])
    }
  }
  Bytes::from_array(output)
}

///|
test "qpack field section encoding matches reference at prefix boundaries" {
  let fields : Array[(String, String)] = []
  for length in [0, 1, 6, 7, 8, 133, 134, 135, 136] {
    fields.push(("a".repeat(length), "v"))
  }
  for length in [0, 1, 126, 127, 128, 254, 255, 256, 257] {
    fields.push(("x", "b".repeat(length)))
  }
  fields.push(("a" + "あ".repeat(2), "b" + "い".repeat(42)))
  fields.push(("aa" + "あ".repeat(2), "bb" + "い".repeat(42)))
  let encoded = encode_qpack_field_section(fields)
  assert_eq(encoded, qpack_reference_field_section(fields))
  assert_eq(decode_qpack_field_section(encoded), Some(fields))
  assert_eq(encode_qpack_field_section([]), b"\x00\x00")
}

///|
test "qpack field section prefix integer wire bytes" {
  let name_7 = encode_qpack_field_section([("a".repeat(7), "v")])
  assert_eq(name_7[2], (0x27 : Byte))
  assert_eq(name_7[3], (0x00 : Byte))
  let name_8 = encode_qpack_field_section([("a".repeat(8), "v")])
  assert_eq(name_8[2], (0x27 : Byte))
  assert_eq(name_8[3], (0x01 : Byte))
  let name_134 = encode_qpack_field_section([("a".repeat(134), "v")])
  assert_eq(name_134[2], (0x27 : Byte))
  assert_eq(name_134[3], (0x7f : Byte))
  let name_135 = encode_qpack_field_section([("a".repeat(135), "v")])
  assert_eq(name_135[2], (0x27 : Byte))
  assert_eq(name_135[3], (0x80 : Byte))
  assert_eq(name_135[4], (0x01 : Byte))
  let value_127 = encode_qpack_field_section([("n", "b".repeat(127))])
  assert_eq(value_127[4], (0x7f : Byte))
  assert_eq(value_127[5], (0x00 : Byte))
  let value_128 = encode_qpack_field_section([("n", "b".repeat(128))])
  assert_eq(value_128[4], (0x7f : Byte))
  assert_eq(value_128[5], (0x01 : Byte))
  let value_254 = encode_qpack_field_section([("n", "b".repeat(254))])
  assert_eq(value_254[4], (0x7f : Byte))
  assert_eq(value_254[5], (0x7f : Byte))
  let value_255 = encode_qpack_field_section([("n", "b".repeat(255))])
  assert_eq(value_255[4], (0x7f : Byte))
  assert_eq(value_255[5], (0x80 : Byte))
  assert_eq(value_255[6], (0x01 : Byte))
}

///|
test "qpack malformed field sections fail" {
  assert_eq(decode_qpack_field_section(b"\x00"), None)
  assert_eq(decode_qpack_field_section(b"\x00\x00\xff\x24"), None)
  assert_eq(decode_qpack_field_section(b"\x00\x00\x50\x05ab"), None)
  assert_eq(decode_qpack_field_section(b"\x00\x00\x2f\x05ab"), None)
  assert_eq(decode_qpack_field_section(b"\x00\x00\x29\xff\x00"), None)
  assert_eq(decode_qpack_field_section(b"\x00\x00\x20\x81\xff"), None)
}

///|
fn qpack_test_huffman_encode(bytes : Bytes) -> Bytes {
  let output : Array[Byte] = []
  let mut accumulator = 0UL
  let mut bits = 0
  for index in 0..<bytes.length() {
    let symbol = bytes[index].to_int()
    let code = huffman_codes[symbol]
    let length = huffman_lengths[symbol]
    accumulator = (accumulator << length) | code
    bits += length
    while bits >= 8 {
      bits -= 8
      output.push(((accumulator >> bits) & 0xffUL).to_byte())
    }
    accumulator = accumulator & ((1UL << bits) - 1UL)
  }
  if bits > 0 {
    let padding = 8 - bits
    let all_ones = (1UL << padding) - 1UL
    output.push(((accumulator << padding) | all_ones).to_byte())
  }
  Bytes::from_array(output)
}

///|
test "huffman view decode all symbols roundtrip" {
  let bytes : Array[Byte] = []
  for symbol in 0..<256 {
    bytes.push(symbol.to_byte())
  }
  let plain = Bytes::from_array(bytes)
  let encoded = qpack_test_huffman_encode(plain)
  let decoded = huffman_decode_view(encoded)
  assert_eq(decoded, Some(plain))
  assert_eq(decoded, huffman_decode(encoded))
  let framed = b"\x00" + encoded + b"\x00"
  assert_eq(huffman_decode_view(framed[1:1 + encoded.length()]), Some(plain))
}

///|
test "huffman view decode rejects same invalid input as byte decoder" {
  let cases : Array[Bytes] = [
    b"", b"\xff", b"\xff\xff\xff\xff", b"\x00", b"\x07\xff", b"\xf1\xe3\xc2\xe5\xf2\x3a\x6b\xa0\xab\x90\xf4\xff",
    b"\xa8\xeb\x10\x64\x9c\xbf", b"\xfe", b"\xff\x00",
  ]
  for input in cases {
    assert_eq(huffman_decode_view(input), huffman_decode(input))
  }
  assert_eq(huffman_decode_view(b""), Some(b""))
  assert_eq(huffman_decode_view(b"\xff\xff\xff\xff"), None)
  assert_eq(huffman_decode_view(b"\x07\xff"), None)
  assert_eq(huffman_decode_view(b"\x00"), None)
}

///|
fn qpack_test_literal_field_section(
  name : String,
  value : String,
  huffman_name : Bool,
  huffman_value : Bool,
) -> Bytes {
  let output : Array[Byte] = [(0 : Byte), (0 : Byte)]
  let name_bytes = @utf8.encode(name)
  let name_wire = if huffman_name {
    qpack_test_huffman_encode(name_bytes)
  } else {
    name_bytes
  }
  qpack_reference_prefix_int_into(
    output,
    name_wire.length().to_uint64(),
    3,
    if huffman_name {
      0x28
    } else {
      0x20
    },
  )
  for index in 0..<name_wire.length() {
    output.push(name_wire[index])
  }
  let value_bytes = @utf8.encode(value)
  let value_wire = if huffman_value {
    qpack_test_huffman_encode(value_bytes)
  } else {
    value_bytes
  }
  qpack_reference_prefix_int_into(
    output,
    value_wire.length().to_uint64(),
    7,
    if huffman_value {
      0x80
    } else {
      0x00
    },
  )
  for index in 0..<value_wire.length() {
    output.push(value_wire[index])
  }
  Bytes::from_array(output)
}

///|
test "qpack literal name and value huffman parity across lengths and utf8" {
  let names : Array[String] = [
    "",
    "a",
    "x-test",
    "a".repeat(7),
    "a".repeat(8),
    "a".repeat(127),
    "a".repeat(128),
    "あいう",
    "header-" + "あ".repeat(10),
  ]
  let values : Array[String] = [
    "",
    "v",
    "hello world",
    "b".repeat(126),
    "b".repeat(127),
    "b".repeat(128),
    "値" + "い".repeat(42),
    "\"moqt-22\"",
  ]
  for name in names {
    for value in values {
      let expected = Some([(name, value)])
      for huffman_name in [false, true] {
        for huffman_value in [false, true] {
          let section = qpack_test_literal_field_section(
            name, value, huffman_name, huffman_value,
          )
          assert_eq(decode_qpack_field_section(section), expected)
        }
      }
    }
  }
}
