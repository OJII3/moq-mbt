///|
fn u16_be(value : Int32) -> Bytes {
  Bytes::from_array([(value >> 8).to_byte(), value.to_byte()])
}

///|
fn nested_fill_parameters(depth : Int32) -> Bytes {
  let lengths : Array[Int32] = [1]
  for _ in 1..<=depth {
    let inner = lengths[lengths.length() - 1]
    let length_width = @protocol.encode_vi64(inner.to_uint64()).length()
    lengths.push(2 + length_width + inner)
  }
  let total = lengths[depth]
  let bytes : Array[Byte] = Array::make(total, b'\x00')
  let mut offset = 0
  let mut level = depth
  while level > 0 {
    let inner = lengths[level - 1]
    let length_bytes = @protocol.encode_vi64(inner.to_uint64())
    bytes[offset] = b'\x01'
    bytes[offset + 1] = b'\x23'
    for i = 0; i < length_bytes.length(); i = i + 1 {
      bytes[offset + 2 + i] = length_bytes[i]
    }
    offset += 2 + length_bytes.length()
    level -= 1
  }
  bytes[offset] = b'\x00'
  Bytes::from_array(bytes)
}

///|
test "unknown control message types fail with UnsupportedControlMessage" {
  let wire = @protocol.encode_vi64(0x99UL) + b"\x00\x00"
  assert_decode_cause(
    @protocol.decode_control(wire),
    UnsupportedControlMessage(0x99),
  )
  assert_decode_cause(
    @protocol.decode_control_with_context(wire, RequestStream),
    UnsupportedControlMessage(0x99),
  )
}

///|
test "unknown parameters fail with UnsupportedParameter" {
  let wire = b"\x02\x00\x04\x04\x01\x11\x00"
  assert_decode_cause(
    @protocol.decode_control(wire),
    UnsupportedParameter(0x11),
  )
}

///|
test "parameters outside the message scope fail with InvalidParameterScope" {
  let subscribe_with_publish_only_delivery_timeout = b"\x03\x00\x06\x00\x00\x00\x01\x08\x01"
  assert_decode_cause(
    @protocol.decode_control(subscribe_with_publish_only_delivery_timeout),
    InvalidParameterScope(0x08),
  )
}

///|
test "unknown SETUP options are retained and duplicates are allowed" {
  let setup = @protocol.Setup::{
    options: [
      { kind: 0x0aUL, value: Integer(7UL), },
      { kind: 0x0aUL, value: Integer(9UL), },
      { kind: 0x0bUL, value: Data(b"x"), },
    ],
  }
  let wire = @protocol.encode_setup(setup).unwrap()
  assert_eq(@protocol.decode_setup(wire), Complete(setup, wire.length()))
}

///|
test "CodecError classification keeps the offending wire type" {
  let unsupported_control : @protocol.CodecError = UnsupportedControlMessage(
    0x99,
  )
  let unsupported_parameter : @protocol.CodecError = UnsupportedParameter(0x11)
  let bad_scope : @protocol.CodecError = InvalidParameterScope(0x10)
  let bad_value : @protocol.CodecError = InvalidParameterValue(0x10)
  let duplicate : @protocol.CodecError = DuplicateParameter(0x10)
  let out_of_order : @protocol.CodecError = OptionsOutOfOrder
  let too_large : @protocol.CodecError = MessageTooLarge
  let malformed : @protocol.CodecError = MalformedControlMessage
  assert_eq(unsupported_control.classification(), UnsupportedControlMessage)
  assert_eq(unsupported_parameter.classification(), UnsupportedParameter)
  assert_eq(bad_scope.classification(), ParameterScope)
  assert_eq(bad_value.classification(), InvalidValue)
  assert_eq(duplicate.classification(), Ordering)
  assert_eq(out_of_order.classification(), Ordering)
  assert_eq(too_large.classification(), TooLarge)
  assert_eq(malformed.classification(), Malformed)
  assert_eq(unsupported_control.offending_type(), Some(0x99UL))
  assert_eq(unsupported_parameter.offending_type(), Some(0x11UL))
  assert_eq(bad_scope.offending_type(), Some(0x10UL))
  assert_eq(bad_value.offending_type(), Some(0x10UL))
  assert_eq(duplicate.offending_type(), Some(0x10UL))
  assert_eq(malformed.offending_type(), None)
}

///|
test "deeply nested FILL_PARAMETERS is rejected without recursive decoding" {
  let depth = 13000
  let body = nested_fill_parameters(depth)
  let parameters_wire = b"\x01\x23" +
    @protocol.encode_vi64(body.length().to_uint64()) +
    body
  let payload = b"\x00" + parameters_wire
  let wire = b"\x02" + u16_be(payload.length()) + payload
  assert_true(wire.length() <= 65535)
  assert_decode_cause(
    @protocol.decode_control(wire),
    InvalidParameterScope(0x23),
  )
}

///|
test "unknown extension policy is explicit per namespace" {
  // Control message types: rejected (Draft 22 §9).
  assert_decode_cause(
    @protocol.decode_control(@protocol.encode_vi64(0x99UL) + b"\x00\x00"),
    UnsupportedControlMessage(0x99),
  )
  // Message Parameter types: rejected (Draft 22 §9.20, no skip mechanism).
  assert_decode_cause(
    @protocol.decode_control(b"\x02\x00\x04\x04\x01\x11\x00"),
    UnsupportedParameter(0x11),
  )
  // SETUP options: unknown options are ignored and retained generically as
  // (kind, value), including duplicates, and re-encode unchanged (§9.1).
  let unknown_options = b"\xaf\x00\x00\x07" +
    b"\x0a\x07" +
    b"\x00\x09" +
    b"\x01\x01x"
  let decoded = match @protocol.decode_setup(unknown_options) {
    Complete(setup, _) => setup
    _ => fail("expected a complete SETUP")
  }
  let expected : Array[@protocol.SetupOption] = [
    { kind: 0x0aUL, value: Integer(7UL), },
    { kind: 0x0aUL, value: Integer(9UL), },
    { kind: 0x0bUL, value: Data(b"x"), },
  ]
  assert_eq(decoded.options, expected)
  assert_eq(@protocol.encode_setup(decoded), Ok(unknown_options))
}

///|
test "unknown Track and Object Properties are retained and re-encoded" {
  // Unknown even property (varint) and odd property (blob) mixed with a known
  // property; the raw property bytes are retained and re-encoded unchanged
  // (Draft 22 §8.4, §10).
  let unknown_properties = b"\x40\x01\x7f\x01x\x05\x00"
  let publish = @protocol.PublishMessage::{
    request_id: 1UL,
    track: { namespace_fields: [b"demo"], name: b"v", },
    track_alias: 1UL,
    parameters: [],
    properties: unknown_properties,
  }
  let publish_wire = @protocol.encode_publish(publish).unwrap()
  assert_eq(
    @protocol.decode_control(publish_wire),
    Complete(Publish(publish), publish_wire.length()),
  )
  assert_eq(@protocol.encode_publish(publish), Ok(publish_wire))
  let datagram = @protocol.ObjectDatagram::{
    track_alias: 1UL,
    group_id: 1UL,
    object_id: 1UL,
    publisher_priority: None,
    end_of_group: false,
    properties: unknown_properties,
    status: Normal,
    payload: b"p",
  }
  let datagram_wire = @protocol.encode_object_datagram(datagram).unwrap()
  assert_eq(
    @protocol.decode_object_datagram(datagram_wire),
    Complete(datagram, datagram_wire.length()),
  )
  let fetch_object = @protocol.FetchObject::{
    group_id: 1UL,
    subgroup_id: Some(0UL),
    object_id: 1UL,
    publisher_priority: 1,
    datagram_forwarding: false,
    properties: unknown_properties,
    payload: b"p",
  }
  let fetch_wire = @protocol.FetchDataEncoder::new(Ascending)
    .encode(FetchDataObject(fetch_object))
    .unwrap()
  assert_eq(
    @protocol.FetchDataDecoder::new(Ascending).decode_next(fetch_wire),
    Complete(FetchDataObject(fetch_object), fetch_wire.length()),
  )
  // Unknown Mandatory Track Properties (0x4000-0x7fff) are still rejected
  // (Draft 22 §3.7).
  assert_true(
    @protocol.unknown_mandatory_track_property(
      @protocol.encode_vi64(0x4000UL) + @protocol.encode_vi64(1UL),
    )
    is Ok(Some(0x4000UL)),
  )
}
