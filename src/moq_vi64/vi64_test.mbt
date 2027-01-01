///|
test "encoded_width byte boundaries" {
  assert_eq(@moq_vi64.encoded_width(0UL), 1)
  assert_eq(@moq_vi64.encoded_width(127UL), 1)
  assert_eq(@moq_vi64.encoded_width(128UL), 2)
  assert_eq(@moq_vi64.encoded_width(16383UL), 2)
  assert_eq(@moq_vi64.encoded_width(16384UL), 3)
}

///|
test "encoded_width wider boundaries" {
  assert_eq(@moq_vi64.encoded_width(2097151UL), 3)
  assert_eq(@moq_vi64.encoded_width(2097152UL), 4)
  assert_eq(@moq_vi64.encoded_width(72057594037927935UL), 8)
  assert_eq(@moq_vi64.encoded_width(72057594037927936UL), 9)
  assert_eq(@moq_vi64.encoded_width(18446744073709551615UL), 9)
}

///|
test "decoded_width first byte boundaries" {
  assert_eq(@moq_vi64.decoded_width(0x00), 1)
  assert_eq(@moq_vi64.decoded_width(0x7f), 1)
  assert_eq(@moq_vi64.decoded_width(0x80), 2)
  assert_eq(@moq_vi64.decoded_width(0xbf), 2)
  assert_eq(@moq_vi64.decoded_width(0xc0), 3)
  assert_eq(@moq_vi64.decoded_width(0xfe), 8)
  assert_eq(@moq_vi64.decoded_width(0xff), 9)
}

///|
test "encode_vi64 and decode_vi64 round-trip every width" {
  let values = [
    0UL, 127UL, 128UL, 16383UL, 16384UL, 2097151UL, 2097152UL, 72057594037927935UL,
    72057594037927936UL, 18446744073709551615UL,
  ]
  for value in values {
    let encoded = @moq_vi64.encode_vi64(value)
    assert_eq(encoded.length(), @moq_vi64.encoded_width(value))
    assert_eq(
      @moq_vi64.decode_vi64(encoded, 0, encoded.length()),
      Some((value, encoded.length())),
    )
    assert_eq(
      @moq_vi64.decode_vi64_view(encoded, 0, encoded.length()),
      Some((value, encoded.length())),
    )
  }
}

///|
test "decode_vi64 accepts non-minimal encodings permitted by Draft 22" {
  assert_eq(@moq_vi64.decode_vi64(b"\x80\x7f", 0, 2), Some((127UL, 2)))
  assert_eq(@moq_vi64.decode_vi64(b"\xc0\x00\x7f", 0, 3), Some((127UL, 3)))
  assert_eq(@moq_vi64.decode_vi64(b"\x80\x00", 0, 2), Some((0UL, 2)))
}

///|
test "write_vi64_at returns the encoded width" {
  let data = FixedArray::make(9, b'\x00')
  let width = @moq_vi64.write_vi64_at(data, 0, 16384UL)
  assert_eq(width, 3)
  assert_eq(
    @moq_vi64.decode_vi64_view(Bytes::from_array(data), 0, width),
    Some((16384UL, 3)),
  )
}

///|
test "QUIC varint helpers round-trip RFC 9000 boundaries" {
  let values = [
    0UL, 63UL, 64UL, 16383UL, 16384UL, 1073741823UL, 1073741824UL, 4611686018427387903UL,
  ]
  for value in values {
    let encoded = @moq_vi64.encode_quic_varint(value)
    assert_eq(
      @moq_vi64.decode_quic_varint(encoded, 0),
      Some((value, encoded.length())),
    )
  }
}

///|
test "validated width helpers agree with the proven width functions" {
  assert_eq(@moq_vi64.encoded_width_of(128UL).to_int(), 2)
  assert_eq(@moq_vi64.encoded_width_of(18446744073709551615UL).to_int(), 9)
  assert_eq(@moq_vi64.decoded_width_of(0x80).to_int(), 2)
  assert_eq(@moq_vi64.decoded_width_of(0xff).to_int(), 9)
}
