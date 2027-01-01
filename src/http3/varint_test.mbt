///|
test "quic varint boundary encodings" {
  let cases : Array[(UInt64, Bytes)] = [
    (0UL, b"\x00"),
    (63UL, b"\x3f"),
    (64UL, b"\x40\x40"),
    (16383UL, b"\x7f\xff"),
    (16384UL, b"\x80\x00\x40\x00"),
    (1073741823UL, b"\xbf\xff\xff\xff"),
    (1073741824UL, b"\xc0\x00\x00\x00\x40\x00\x00\x00"),
    (0x3fffffffffffffffUL, b"\xff\xff\xff\xff\xff\xff\xff\xff"),
  ]
  for pair in cases {
    let (value, expected) = pair
    assert_eq(@http3.encode_quic_varint(value).unwrap(), expected)
    assert_eq(
      @http3.decode_quic_varint(expected, 0),
      Some((value, expected.length())),
    )
  }
}

///|
test "quic varint rejects truncated input" {
  let cases : Array[Bytes] = [
    b"\x40", b"\x7f", b"\x80\x00\x40", b"\xbf\xff\xff", b"\xc0\x00\x00\x00\x40\x00\x00",
    b"\xff\xff\xff\xff\xff\xff\xff",
  ]
  for bytes in cases {
    assert_eq(@http3.decode_quic_varint(bytes, 0), None)
  }
  assert_eq(@http3.decode_quic_varint(b"", 0), None)
  assert_eq(@http3.decode_quic_varint(b"\x00", 1), None)
  assert_eq(@http3.decode_quic_varint(b"\x00", -1), None)
}

///|
test "quic varint decodes at an offset" {
  assert_eq(@http3.decode_quic_varint(b"\x00\x40\x40", 1), Some((64UL, 3)))
  assert_eq(
    @http3.decode_quic_varint(b"\x00\xff\xff\xff\xff\xff\xff\xff\xff", 1),
    Some((0x3fffffffffffffffUL, 9)),
  )
}
