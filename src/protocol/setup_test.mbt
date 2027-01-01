///|
test "SETUP option constants match Draft 22" {
  assert_eq(@protocol.setup_option_path, 0x01UL)
  assert_eq(@protocol.setup_option_auth_token, 0x03UL)
  assert_eq(@protocol.setup_option_max_auth_token_cache_size, 0x04UL)
  assert_eq(@protocol.setup_option_authority, 0x05UL)
  assert_eq(@protocol.setup_option_max_filter_ranges, 0x06UL)
  assert_eq(@protocol.setup_option_moqt_implementation, 0x07UL)
  assert_eq(@protocol.setup_option_max_request_updates, 0x08UL)
}

///|
/// moq5 tests/unit/test_d18_setup_options.c pins this vi64 KVP boundary.
test "moq5 cache and URI golden bytes" {
  let cache = @protocol.Setup::{ options: [{ kind: 4, value: Integer(100), }], }
  assert_eq(@protocol.encode_setup(cache), Ok(b"\xaf\x00\x00\x02\x04\x64"))
  let setup = @protocol.Setup::{
    options: [
      { kind: 1, value: Data(b"/moq?interop=1"), },
      { kind: 5, value: Data(b"127.0.0.1:31000"), },
    ],
  }
  let golden = b"\xaf\x00\x00\x21\x01\x0e/moq?interop=1\x04\x0f127.0.0.1:31000"
  assert_eq(@protocol.encode_setup(setup), Ok(golden))
  assert_eq(@protocol.decode_setup(golden), Complete(setup, golden.length()))
  for length = 0; length < golden.length(); length = length + 1 {
    assert_true(
      @protocol.decode_setup(golden[:length].to_owned()) is Incomplete(_),
    )
  }
  assert_eq(
    @protocol.decode_setup(golden + b"\xaf\x00\x00\x00"),
    Complete(setup, golden.length()),
  )
  assert_eq(
    @protocol.decode_setup(b"\xc0\x2f\x00\x00\x00"),
    Complete({ options: [], }, 5),
  )
}

///|
test "SETUP unknown options and repeatable tokens retain all values" {
  let setup = @protocol.Setup::{
    options: [
      { kind: 3, value: Data(b"\x03\x07t"), },
      { kind: 3, value: Data(b"\x03\x07u"), },
      { kind: 6, value: Integer(5), },
      { kind: 9, value: Data(b"zzz"), },
      { kind: 9, value: Data(b"q"), },
    ],
  }
  let golden = b"\xaf\x00\x00\x14\x03\x03\x03\x07t\x00\x03\x03\x07u\x03\x05\x03\x03zzz\x00\x01q"
  assert_eq(@protocol.encode_setup(setup), Ok(golden))
  assert_eq(@protocol.decode_setup(golden), Complete(setup, golden.length()))
}

///|
test "SETUP malformed payload differs from incomplete frame" {
  assert_true(@protocol.decode_setup(b"\xaf\x00\x00\x01") is Incomplete(_))
  let truncated_type_delta = b"\xaf\x00\x00\x01\x80"
  let missing_integer_value = b"\xaf\x00\x00\x01\x04"
  let missing_byte_value = b"\xaf\x00\x00\x02\x01\x02"
  let length_over_65535 = b"\xaf\x00\x00\x04\x01\xc1\x00\x00"
  let malformed : Array[Bytes] = [
    truncated_type_delta, missing_integer_value, missing_byte_value, length_over_65535,
  ]
  for bytes in malformed {
    assert_decode_cause(@protocol.decode_setup(bytes), MalformedOptions)
  }
  assert_decode_cause(@protocol.decode_setup(b"\x01"), UnexpectedMessageType(1))
  assert_decode_cause(
    @protocol.decode_setup(b"\xaf\x00\x00\x04\x04\x00\x00\x00"),
    DuplicateOption(4),
  )
  let overflow = b"\xaf\x00\x00\x0d\xff\xff\xff\xff\xff\xff\xff\xff\xff\x00\x01\x00\x00"
  assert_decode_cause(@protocol.decode_setup(overflow), OptionTypeOverflow)
}

///|
test "SETUP encoder rejects invalid parity order duplicates and size" {
  assert_encode_cause(
    @protocol.encode_setup({ options: [{ kind: 1, value: Integer(0), }], }),
    InvalidOptionValue(1),
  )
  assert_encode_cause(
    @protocol.encode_setup({ options: [{ kind: 4, value: Data(b""), }], }),
    InvalidOptionValue(4),
  )
  assert_encode_cause(
    @protocol.encode_setup({
      options: [{ kind: 4, value: Integer(0), }, { kind: 1, value: Data(b""), }],
    }),
    OptionsOutOfOrder,
  )
  for kind in [1UL, 4UL, 5UL, 7UL, 8UL] {
    let value = if (kind & 1) == 0 { @protocol.Integer(0) } else { Data(b"") }
    assert_encode_cause(
      @protocol.encode_setup({ options: [{ kind, value, }, { kind, value, }], }),
      DuplicateOption(kind),
    )
  }
  assert_encode_cause(
    @protocol.encode_setup({
      options: [{ kind: 9, value: Data(Bytes::make(65536, 0)), }],
    }),
    MessageTooLarge,
  )
}

///|
test "SETUP option within its own limit still exceeds the message limit" {
  assert_encode_cause(
    @protocol.encode_setup({
      options: [{ kind: 9, value: Data(Bytes::make(65535, 0)), }],
    }),
    MessageTooLarge,
  )
}

///|
test "SETUP payload length boundary is inclusive at 65535" {
  let value = Bytes::make(65531, 0xaa)
  let setup = @protocol.Setup::{ options: [{ kind: 9, value: Data(value), }], }
  let wire = @protocol.encode_setup(setup).unwrap()
  assert_eq(wire.length(), 2 + 2 + 65535)
  assert_eq(@protocol.decode_setup(wire), Complete(setup, wire.length()))
  let too_large = @protocol.Setup::{
    options: [{ kind: 9, value: Data(Bytes::make(65532, 0xaa)), }],
  }
  assert_encode_cause(@protocol.encode_setup(too_large), MessageTooLarge)
}

///|
test "MAX_REQUEST_UPDATES is an even integer Setup Option 0x08" {
  let setup = @protocol.Setup::{
    options: [
      { kind: @protocol.setup_option_max_request_updates, value: Integer(16), },
    ],
  }
  let wire = b"\xaf\x00\x00\x02\x08\x10"
  assert_eq(@protocol.encode_setup(setup), Ok(wire))
  assert_eq(@protocol.decode_setup(wire), Complete(setup, wire.length()))
  let zero = @protocol.Setup::{ options: [{ kind: 8, value: Integer(0), }], }
  assert_eq(@protocol.encode_setup(zero), Ok(b"\xaf\x00\x00\x02\x08\x00"))
  let large = @protocol.Setup::{ options: [{ kind: 8, value: Integer(128), }], }
  assert_eq(@protocol.encode_setup(large), Ok(b"\xaf\x00\x00\x03\x08\x80\x80"))
  assert_decode_cause(
    @protocol.decode_setup(b"\xaf\x00\x00\x04\x08\x01\x00\x02"),
    DuplicateOption(8),
  )
  assert_encode_cause(
    @protocol.encode_setup({ options: [{ kind: 8, value: Data(b"x"), }], }),
    InvalidOptionValue(8),
  )
}
