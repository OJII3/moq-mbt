///|
/// Draft 22 §8.1 Table 4 (including a nonminimal encoding).
test "vi64 specification examples" {
  let examples : Array[(Bytes, UInt64)] = [
    (b"\x25", 37UL),
    (b"\x80\x25", 37UL),
    (b"\xbb\xbd", 15293UL),
    (b"\xed\x7f\x3e\x7d", 226442877UL),
    (b"\xfa\xa1\xa0\xe4\x03\xd8", 2893212287960UL),
    (b"\xfc\x89\x98\xab\xc6\x6b\xc0", 151288809941952UL),
    (b"\xfe\xfa\x31\x8f\xa8\xe3\xca\x11", 70423237261249041UL),
    (b"\xff\xff\xff\xff\xff\xff\xff\xff\xff", 0xffffffffffffffffUL),
  ]
  for (bytes, value) in examples {
    assert_eq(@protocol.decode_vi64(bytes), Complete(value, bytes.length()))
    for length = 0; length < bytes.length(); length = length + 1 {
      assert_true(
        @protocol.decode_vi64(bytes[:length].to_owned()) is Incomplete(_),
      )
    }
  }
}

///|
test "vi64 width boundaries and full UInt64 range" {
  let encodings : Array[(UInt64, Bytes)] = [
    (0UL, b"\x00"),
    (127UL, b"\x7f"),
    (128UL, b"\x80\x80"),
    (16383UL, b"\xbf\xff"),
    (16384UL, b"\xc0\x40\x00"),
    (2097151UL, b"\xdf\xff\xff"),
    (2097152UL, b"\xe0\x20\x00\x00"),
    (268435455UL, b"\xef\xff\xff\xff"),
    (268435456UL, b"\xf0\x10\x00\x00\x00"),
    (34359738367UL, b"\xf7\xff\xff\xff\xff"),
    (34359738368UL, b"\xf8\x08\x00\x00\x00\x00"),
    (4398046511103UL, b"\xfb\xff\xff\xff\xff\xff"),
    (4398046511104UL, b"\xfc\x04\x00\x00\x00\x00\x00"),
    (562949953421311UL, b"\xfd\xff\xff\xff\xff\xff\xff"),
    (562949953421312UL, b"\xfe\x02\x00\x00\x00\x00\x00\x00"),
    (72057594037927935UL, b"\xfe\xff\xff\xff\xff\xff\xff\xff"),
    (72057594037927936UL, b"\xff\x01\x00\x00\x00\x00\x00\x00\x00"),
    (0xffffffffffffffffUL, b"\xff\xff\xff\xff\xff\xff\xff\xff\xff"),
  ]
  for (value, bytes) in encodings {
    assert_eq(@protocol.encode_vi64(value), bytes)
    assert_eq(@protocol.decode_vi64(bytes), Complete(value, bytes.length()))
  }
  assert_eq(
    @protocol.decode_vi64(b"\xff\x00\x00\x00\x00\x00\x00\x00\x25"),
    Complete(37UL, 9),
  )
}

///|
test "property_varint_values collects repeated and mixed property kinds" {
  let properties = b"\x02\x0f\x00\x14\x03\x01x"
  assert_eq(@protocol.property_varint_values(properties, 2UL), Ok([15UL, 20UL]))
  assert_eq(@protocol.property_varint_values(properties, 3UL), Ok([]))
  assert_eq(@protocol.property_varint_values(properties, 99UL), Ok([]))
  assert_decode_result_cause(
    @protocol.property_varint_values(b"\x02", 2UL),
    InvalidTrackProperties,
  )
}

///|
test "property_varint_matches_spans matches, misses, and rejects malformed" {
  let properties = b"\x02\x0f\x00\x14\x03\x01x"
  let spans = FixedArray::from_array([
    @protocol.FilterSpan::{ start: 10UL, end: Some(15UL), },
    { start: 30UL, end: None, },
  ])
  assert_eq(
    @protocol.property_varint_matches_spans(properties, 2UL, spans),
    Ok(true),
  )
  let miss_spans = FixedArray::from_array([
    @protocol.FilterSpan::{ start: 16UL, end: Some(19UL), },
  ])
  assert_eq(
    @protocol.property_varint_matches_spans(properties, 2UL, miss_spans),
    Ok(false),
  )
  assert_eq(
    @protocol.property_varint_matches_spans(properties, 3UL, spans),
    Ok(false),
  )
  assert_eq(
    @protocol.property_varint_matches_spans(properties, 99UL, spans),
    Ok(false),
  )
  assert_decode_result_cause(
    @protocol.property_varint_matches_spans(b"\x02", 2UL, spans),
    InvalidTrackProperties,
  )
  assert_decode_result_cause(
    @protocol.property_varint_matches_spans(b"\x02\x0f\x01", 2UL, spans),
    InvalidTrackProperties,
  )
  assert_decode_result_cause(
    @protocol.property_varint_matches_spans(b"\x01\x02x", 2UL, spans),
    InvalidTrackProperties,
  )
}

///|
test "codec error messages include offending kinds and structural locations" {
  let cause : @protocol.CodecError = UnsupportedControlMessage(0x7f)
  assert_eq(cause.message(), "Unsupported control message type 127")
  assert_eq(cause.to_string(), cause.message())

  let duplicate : @protocol.CodecError = DuplicateParameter(0x20)
  assert_true(duplicate.message().contains("32"))
  assert_eq(duplicate.to_string(), duplicate.message())

  let decode = @protocol.DecodeError::new(
    UnsupportedParameter(0x99),
    ParameterField,
    7,
  )
  assert_eq(decode.cause(), UnsupportedParameter(0x99))
  assert_eq(decode.field(), ParameterField)
  assert_eq(decode.offset(), 7)
  assert_eq(
    decode.message(),
    "Unsupported message parameter type 153 (field message parameter at offset 7)",
  )
  assert_eq(decode.to_string(), decode.message())

  let encode = @protocol.EncodeError::at(
    InvalidOptionValue(3UL),
    SetupOptionField,
    5,
  )
  assert_eq(encode.field(), Some(SetupOptionField))
  assert_eq(encode.offset(), 5)
  assert_eq(
    encode.message(),
    "Invalid value for SETUP option 3 (field SETUP option at offset 5)",
  )
  assert_eq(encode.to_string(), encode.message())

  let bare = @protocol.EncodeError::new(MessageTooLarge)
  assert_eq(
    bare.message(),
    "Protocol message exceeds its size limit (offset 0)",
  )
  assert_eq(bare.to_string(), bare.message())
}
