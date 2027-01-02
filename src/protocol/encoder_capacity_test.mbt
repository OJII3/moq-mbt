///|
fn capacity_u16_be(value : Int32) -> Bytes {
  Bytes::from_array([(value >> 8).to_byte(), value.to_byte()])
}

///|
test "auth token encoders preserve bytes across token value boundaries" {
  for length in [0, 1, 63, 64, 127, 128, 255, 256, 16383, 16384] {
    let value = Bytes::make(length, 0x7a)
    let register : @protocol.AuthToken = Register(1, 7, value)
    let expected_register = @protocol.encode_vi64(1UL) +
      @protocol.encode_vi64(1UL) +
      @protocol.encode_vi64(7UL) +
      value
    assert_eq(@protocol.encode_auth_token(register), expected_register)
    assert_eq(register.encoded_size(), expected_register.length())
    assert_eq(@protocol.decode_auth_token(expected_register), Ok(register))
    let use_value : @protocol.AuthToken = UseValue(7, value)
    let expected_use_value = @protocol.encode_vi64(3UL) +
      @protocol.encode_vi64(7UL) +
      value
    assert_eq(@protocol.encode_auth_token(use_value), expected_use_value)
    assert_eq(use_value.encoded_size(), expected_use_value.length())
    assert_eq(@protocol.decode_auth_token(expected_use_value), Ok(use_value))
  }
  for token_alias in [0UL, 127UL, 128UL, 16383UL, 16384UL] {
    let delete : @protocol.AuthToken = Delete(token_alias)
    let expected_delete = @protocol.encode_vi64(0UL) +
      @protocol.encode_vi64(token_alias)
    assert_eq(@protocol.encode_auth_token(delete), expected_delete)
    assert_eq(delete.encoded_size(), expected_delete.length())
    let use_alias : @protocol.AuthToken = UseAlias(token_alias)
    let expected_use_alias = @protocol.encode_vi64(2UL) +
      @protocol.encode_vi64(token_alias)
    assert_eq(@protocol.encode_auth_token(use_alias), expected_use_alias)
    assert_eq(use_alias.encoded_size(), expected_use_alias.length())
  }
}

///|
test "OBJECT_DATAGRAM encoder preserves bytes across payload and property boundaries" {
  for length in [1, 2, 31, 32, 33, 63, 64, 65, 127, 128, 255, 256, 16383, 16384] {
    let payload = Bytes::make(length, 0x42)
    let datagram = @protocol.ObjectDatagram::{
      track_alias: 3,
      group_id: 130,
      object_id: 7,
      publisher_priority: Some(9),
      end_of_group: false,
      properties: b"",
      status: Normal,
      payload,
    }
    let expected = @protocol.encode_vi64(0UL) +
      @protocol.encode_vi64(3UL) +
      @protocol.encode_vi64(130UL) +
      @protocol.encode_vi64(7UL) +
      b"\x09" +
      payload
    assert_eq(@protocol.encode_object_datagram(datagram), Ok(expected))
    assert_eq(datagram.encoded_size().unwrap(), expected.length())
    assert_eq(
      @protocol.decode_object_datagram(expected),
      Complete(datagram, expected.length()),
    )
  }
  for length in [1, 2, 31, 32, 63, 64, 127, 128, 255, 256] {
    let properties = @protocol.encode_vi64(3UL) +
      @protocol.encode_vi64(length.to_uint64()) +
      Bytes::make(length, 0x5a)
    let payload = Bytes::make(length, 0x42)
    let datagram = @protocol.ObjectDatagram::{
      track_alias: 3,
      group_id: 130,
      object_id: 7,
      publisher_priority: Some(9),
      end_of_group: true,
      properties,
      status: Normal,
      payload,
    }
    let expected = @protocol.encode_vi64(3UL) +
      @protocol.encode_vi64(3UL) +
      @protocol.encode_vi64(130UL) +
      @protocol.encode_vi64(7UL) +
      b"\x09" +
      @protocol.encode_vi64(properties.length().to_uint64()) +
      properties +
      payload
    assert_eq(@protocol.encode_object_datagram(datagram), Ok(expected))
    assert_eq(datagram.encoded_size().unwrap(), expected.length())
    assert_eq(
      @protocol.decode_object_datagram(expected),
      Complete(datagram, expected.length()),
    )
  }
  let malformed = @protocol.ObjectDatagram::{
    track_alias: 3,
    group_id: 130,
    object_id: 7,
    publisher_priority: Some(9),
    end_of_group: false,
    properties: b"\x02",
    status: Normal,
    payload: Bytes::make(200, 0x42),
  }
  match
    (@protocol.encode_object_datagram(malformed), malformed.encoded_size()) {
    (Err(encode_error), Err(size_error)) => {
      assert_eq(encode_error.cause(), size_error.cause())
      assert_eq(encode_error.field(), size_error.field())
      assert_eq(encode_error.offset(), size_error.offset())
    }
    _ => fail("expected matching encode errors")
  }
}

///|
test "SETUP encoder preserves bytes across option data boundaries" {
  for length in [0, 1, 63, 64, 127, 128, 255, 256, 16383, 16384] {
    let value = Bytes::make(length, 0x61)
    let setup = @protocol.Setup::{
      options: [{ kind: 9, value: Data(value), }],
    }
    let body = @protocol.encode_vi64(9UL) +
      @protocol.encode_vi64(length.to_uint64()) +
      value
    let expected = @protocol.encode_vi64(0x2f00UL) +
      capacity_u16_be(body.length()) +
      body
    assert_eq(@protocol.encode_setup(setup), Ok(expected))
    assert_eq(setup.encoded_size().unwrap(), expected.length())
    assert_eq(
      @protocol.decode_setup(expected),
      Complete(setup, expected.length()),
    )
  }
  for length in [0, 1, 64, 256, 16384] {
    let token : @protocol.AuthToken = UseValue(7, Bytes::make(length, 0x62))
    let setup = @protocol.Setup::{
      options: [@protocol.auth_token_setup_option(token)],
    }
    let token_wire = @protocol.encode_auth_token(token)
    let body = @protocol.encode_vi64(3UL) +
      @protocol.encode_vi64(token_wire.length().to_uint64()) +
      token_wire
    let expected = @protocol.encode_vi64(0x2f00UL) +
      capacity_u16_be(body.length()) +
      body
    assert_eq(@protocol.encode_setup(setup), Ok(expected))
    assert_eq(setup.encoded_size().unwrap(), expected.length())
    assert_eq(@protocol.setup_auth_tokens(setup), Ok([token]))
  }
  assert_encode_cause(
    @protocol.encode_setup({ options: [{ kind: 1, value: Integer(0), }], }),
    InvalidOptionValue(1),
  )
  assert_encode_cause(
    @protocol.encode_setup({
      options: [{ kind: 9, value: Data(Bytes::make(65536, 0x61)), }],
    }),
    MessageTooLarge,
  )
}

///|
test "control encoders preserve bytes across reason, URI, and token boundaries" {
  for length in [0, 1, 63, 64, 127, 128, 255, 256, 1024] {
    let reason = Bytes::make(length, 0x72)
    let message = @protocol.RequestErrorMessage::{
      code: 5,
      retry_interval: 130,
      reason,
      redirect: b"",
    }
    let payload = @protocol.encode_vi64(5UL) +
      @protocol.encode_vi64(130UL) +
      @protocol.encode_vi64(length.to_uint64()) +
      reason
    let expected = @protocol.encode_vi64(0x05UL) +
      capacity_u16_be(payload.length()) +
      payload
    assert_eq(@protocol.encode_request_error(message), Ok(expected))
    assert_eq(message.encoded_size().unwrap(), expected.length())
    assert_eq(
      @protocol.decode_control_with_context(expected, FetchRequestStream),
      Complete(RequestError(message), expected.length()),
    )
  }
  for length in [0, 1, 127, 128, 255, 256, 8192] {
    let uri = Bytes::make(length, 0x75)
    let message = @protocol.GoAwayMessage::{ uri, timeout_ms: 130, }
    let payload = @protocol.encode_vi64(length.to_uint64()) +
      uri +
      @protocol.encode_vi64(130UL)
    let expected = @protocol.encode_vi64(0x10UL) +
      capacity_u16_be(payload.length()) +
      payload
    assert_eq(@protocol.encode_goaway(message), Ok(expected))
    assert_eq(message.encoded_size().unwrap(), expected.length())
    assert_eq(
      @protocol.decode_control_with_context(expected, ControlStream),
      Complete(GoAway(message), expected.length()),
    )
  }
  for length in [0, 1, 63, 64, 255, 256, 16384] {
    let token : @protocol.AuthToken = UseValue(7, Bytes::make(length, 0x74))
    let token_wire = @protocol.encode_auth_token(token)
    let parameters : Array[@protocol.MessageParameter] = [
      AuthorizationToken(token),
    ]
    let message = @protocol.RequestUpdateMessage::{
      request_id: 130,
      parameters,
    }
    let params_wire = @protocol.encode_vi64(1UL) +
      @protocol.encode_vi64(3UL) +
      @protocol.encode_vi64(token_wire.length().to_uint64()) +
      token_wire
    let payload = @protocol.encode_vi64(130UL) + params_wire
    let expected = @protocol.encode_vi64(0x02UL) +
      capacity_u16_be(payload.length()) +
      payload
    assert_eq(
      @protocol.encode_request_update(message, RequestStream),
      Ok(expected),
    )
    assert_eq(message.encoded_size(RequestStream).unwrap(), expected.length())
    assert_eq(
      @protocol.decode_control_with_context(expected, RequestStream),
      Complete(RequestUpdate(message), expected.length()),
    )
  }
  assert_encode_cause(
    @protocol.encode_request_error({
      code: 5,
      retry_interval: 0,
      reason: Bytes::make(1025, 0x72),
      redirect: b"",
    }),
    MalformedControlMessage,
  )
  assert_encode_cause(
    @protocol.encode_goaway({ uri: Bytes::make(8193, 0x75), timeout_ms: 0, }),
    InvalidGoAwayUri,
  )
  let out_of_order : Array[@protocol.MessageParameter] = [
    Forward(true),
    AuthorizationToken(UseValue(7, Bytes::make(512, 0x74))),
  ]
  assert_encode_cause(
    @protocol.encode_request_update(
      { request_id: 1, parameters: out_of_order, },
      RequestStream,
    ),
    ParametersOutOfOrder,
  )
}

///|
test "FILL_PARAMETERS encoder preserves bytes across nested range boundaries" {
  let ranges : Array[@protocol.PropertyRange] = []
  for i in 0..<64 {
    let start = (i * 2).to_uint64()
    ranges.push({ start, end: Some(start + 1UL), })
  }
  let inner : Array[@protocol.MessageParameter] = [
    SubgroupFilter({ set_id: Some(1), property_type: None, ranges, }),
  ]
  let parameters : Array[@protocol.MessageParameter] = [FillParameters(inner)]
  let message = @protocol.RequestUpdateMessage::{ request_id: 1, parameters, }
  let wire = @protocol.encode_request_update(message, RequestStream).unwrap()
  assert_eq(message.encoded_size(RequestStream).unwrap(), wire.length())
  assert_eq(
    @protocol.decode_control_with_context(wire, RequestStream),
    Complete(RequestUpdate(message), wire.length()),
  )
}

///|
test "FETCH_HEADER encoder preserves bytes across request ID boundaries" {
  for id in [0UL, 127UL, 128UL, 16383UL, 16384UL, 0xffffffffffffffffUL] {
    let header = @protocol.FetchHeader::{ request_id: id, }
    let expected = @protocol.encode_vi64(0x05UL) + @protocol.encode_vi64(id)
    assert_eq(@protocol.encode_fetch_header(header), expected)
    assert_eq(header.encoded_size(), expected.length())
    assert_eq(
      @protocol.decode_fetch_header(expected),
      Complete(header, expected.length()),
    )
  }
}

///|
test "FETCH encoder preserves bytes across payload and property boundaries" {
  for length in [1, 2, 31, 32, 63, 64, 65, 127, 128, 255, 256, 16383, 16384] {
    let object = @protocol.FetchObject::{
      group_id: 1,
      subgroup_id: Some(2),
      object_id: 3,
      publisher_priority: 9,
      datagram_forwarding: false,
      properties: b"",
      payload: Bytes::make(length, 0x42),
    }
    let frame : @protocol.FetchDataFrame = FetchDataObject(object)
    let expected = @protocol.encode_vi64(0x1fUL) +
      @protocol.encode_vi64(1UL) +
      @protocol.encode_vi64(2UL) +
      @protocol.encode_vi64(3UL) +
      b"\x09" +
      @protocol.encode_vi64(length.to_uint64()) +
      object.payload
    let encoder = @protocol.FetchDataEncoder::new(Ascending)
    assert_eq(encoder.encoded_size(frame).unwrap(), expected.length())
    assert_eq(encoder.encode(frame), Ok(expected))
    let decoder = @protocol.FetchDataDecoder::new(Ascending)
    assert_eq(decoder.decode_next(expected), Complete(frame, expected.length()))
  }
  for length in [1, 31, 64, 255, 16384] {
    let properties = @protocol.encode_vi64(3UL) +
      @protocol.encode_vi64(length.to_uint64()) +
      Bytes::make(length, 0x5a)
    let payload = Bytes::make(length, 0x42)
    let object = @protocol.FetchObject::{
      group_id: 1,
      subgroup_id: Some(2),
      object_id: 3,
      publisher_priority: 9,
      datagram_forwarding: false,
      properties,
      payload,
    }
    let frame : @protocol.FetchDataFrame = FetchDataObject(object)
    let expected = @protocol.encode_vi64(0x3fUL) +
      @protocol.encode_vi64(1UL) +
      @protocol.encode_vi64(2UL) +
      @protocol.encode_vi64(3UL) +
      b"\x09" +
      @protocol.encode_vi64(properties.length().to_uint64()) +
      properties +
      @protocol.encode_vi64(payload.length().to_uint64()) +
      payload
    let encoder = @protocol.FetchDataEncoder::new(Ascending)
    assert_eq(encoder.encoded_size(frame).unwrap(), expected.length())
    assert_eq(encoder.encode(frame), Ok(expected))
    let decoder = @protocol.FetchDataDecoder::new(Ascending)
    assert_eq(decoder.decode_next(expected), Complete(frame, expected.length()))
  }
}

///|
test "FETCH encoder keeps state on error and encoded_size does not advance" {
  let first = @protocol.FetchObject::{
    group_id: 5,
    subgroup_id: Some(2),
    object_id: 8,
    publisher_priority: 9,
    datagram_forwarding: false,
    properties: b"",
    payload: b"a",
  }
  let invalid = @protocol.FetchObject::{ ..first, payload: b"bad", }
  let next = @protocol.FetchObject::{
    ..first,
    object_id: 9,
    payload: Bytes::make(200, 0x62),
  }
  let after = @protocol.FetchObject::{ ..next, object_id: 10, payload: b"c", }
  let reference = @protocol.FetchDataEncoder::new(Ascending)
  let reference_first = reference.encode(FetchDataObject(first)).unwrap()
  let reference_next = reference.encode(FetchDataObject(next)).unwrap()
  let reference_after = reference.encode(FetchDataObject(after)).unwrap()
  let encoder = @protocol.FetchDataEncoder::new(Ascending)
  let first_size = encoder.encoded_size(FetchDataObject(first)).unwrap()
  assert_eq(first_size, reference_first.length())
  assert_eq(encoder.encode(FetchDataObject(first)).unwrap(), reference_first)
  assert_encode_cause(
    encoder.encode(FetchDataObject(invalid)),
    InvalidFetchObject,
  )
  let malformed = @protocol.FetchObject::{ ..next, properties: b"\x02", }
  assert_encode_cause(
    encoder.encode(FetchDataObject(malformed)),
    InvalidTrackProperties,
  )
  let next_size = encoder.encoded_size(FetchDataObject(next)).unwrap()
  assert_eq(next_size, reference_next.length())
  assert_eq(encoder.encode(FetchDataObject(next)).unwrap(), reference_next)
  assert_eq(encoder.encode(FetchDataObject(after)).unwrap(), reference_after)
}

///|
test "join_track_namespace validates and keeps large namespace fields" {
  let prefix = @protocol.TrackNamespace::{ fields: [b"a"], }
  let suffix = @protocol.TrackNamespace::{ fields: [Bytes::make(4095, 0x61)], }
  let joined = @protocol.join_track_namespace(prefix, suffix).unwrap()
  assert_eq(joined, { fields: [b"a", Bytes::make(4095, 0x61)], })
  let empty = @protocol.TrackNamespace::{ fields: [b""], }
  assert_encode_cause(
    @protocol.join_track_namespace(prefix, empty),
    InvalidTrackName,
  )
  let too_many = @protocol.TrackNamespace::{ fields: Array::make(33, b"x"), }
  assert_encode_cause(
    @protocol.join_track_namespace(prefix, too_many),
    InvalidTrackName,
  )
  let ns = @protocol.TrackNamespace::{
    fields: [Bytes::make(4095, 0x61), b"b"],
  }
  let wire = @protocol.encode_namespace({ track_namespace: ns, }).unwrap()
  assert_eq(
    wire.length(),
    @protocol.encode_vi64(8UL).length() + 2 + ns.encoded_size().unwrap(),
  )
  assert_encode_cause(
    @protocol.join_track_namespace(prefix, {
      fields: [Bytes::make(4097, 0x61)],
    }),
    InvalidTrackName,
  )
}
