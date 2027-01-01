///|
test "AuthToken golden encode/decode for every alias type" {
  let cases : Array[(@protocol.AuthToken, Bytes)] = [
    (Delete(1), b"\x00\x01"),
    (Register(1, 7, b"t"), b"\x01\x01\x07t"),
    (UseAlias(1), b"\x02\x01"),
    (UseValue(7, b"t"), b"\x03\x07t"),
    (Register(1, 7, b""), b"\x01\x01\x07"),
    (UseValue(7, b""), b"\x03\x07"),
  ]
  for (token, wire) in cases {
    assert_eq(@protocol.encode_auth_token(token), wire)
    assert_eq(@protocol.decode_auth_token(wire), Ok(token))
    assert_eq(token.encoded_size(), wire.length())
  }
}

///|
test "AuthToken accessors and cache entry size" {
  let register : @protocol.AuthToken = Register(3, 7, b"abc")
  assert_eq(
    register.alias_type_code(),
    @protocol.auth_token_alias_type_register,
  )
  assert_eq(register.token_alias(), Some(3UL))
  assert_eq(register.token_type(), Some(7UL))
  assert_eq(register.value(), Some(b"abc"))
  assert_eq(register.cache_entry_size(), Some(19UL))
  let use_value : @protocol.AuthToken = UseValue(7, b"")
  assert_eq(use_value.token_alias(), None)
  assert_eq(use_value.cache_entry_size(), None)
  let delete : @protocol.AuthToken = Delete(4)
  assert_eq(delete.token_type(), None)
  assert_eq(delete.value(), None)
  assert_eq(delete.cache_entry_size(), None)
  let use_alias : @protocol.AuthToken = UseAlias(4)
  assert_eq(use_alias.token_alias(), Some(4UL))
  assert_eq(use_alias.cache_entry_size(), None)
}

///|
test "AuthToken rejects undecodable structures" {
  let malformed : Array[Bytes] = [
    b"", b"\x04\x01", // unknown Alias Type
     b"\x01", // missing Token Alias
     b"\x01\x01", // missing Token Type
     b"\x03", // USE_VALUE missing Token Type
     b"\x00\x01\x00", // DELETE trailing byte
     b"\x02\x01\x00", // USE_ALIAS trailing byte
  ]
  for wire in malformed {
    assert_decode_result_cause(
      @protocol.decode_auth_token(wire),
      InvalidAuthTokenStructure,
    )
  }
}

///|
test "AUTHORIZATION TOKEN parameter round-trips and validates token structure" {
  let parameters : Array[@protocol.MessageParameter] = [
    AuthorizationToken(UseValue(7, b"a")),
    AuthorizationToken(UseValue(7, b"b")),
  ]
  let message = @protocol.RequestUpdateMessage::{ request_id: 2, parameters, }
  let wire = @protocol.encode_request_update(message, RequestStream).unwrap()
  assert_eq(wire, b"\x02\x00\x0c\x02\x02\x03\x03\x03\x07a\x00\x03\x03\x07b")
  assert_eq(
    @protocol.decode_control(wire),
    Complete(RequestUpdate(message), wire.length()),
  )
  assert_decode_cause(
    @protocol.decode_control(b"\x02\x00\x05\x02\x01\x03\x01\x04"),
    InvalidAuthTokenStructure,
  )
  assert_decode_cause(
    @protocol.decode_control(b"\x02\x00\x04\x02\x01\x03\x00"),
    InvalidAuthTokenStructure,
  )
}

///|
test "SETUP AUTHORIZATION TOKEN helpers and MAX_AUTH_TOKEN_CACHE_SIZE parsing" {
  let option = @protocol.auth_token_setup_option(Register(1, 7, b"t"))
  assert_eq(option.kind, @protocol.setup_option_auth_token)
  assert_eq(option.value, Data(b"\x01\x01\x07t"))
  let setup = @protocol.Setup::{
    options: [
      @protocol.auth_token_setup_option(UseValue(7, b"a")),
      @protocol.auth_token_setup_option(Register(1, 7, b"b")),
      {
        kind: @protocol.setup_option_max_auth_token_cache_size,
        value: Integer(100),
      },
    ],
  }
  assert_eq(
    @protocol.setup_auth_tokens(setup),
    Ok([UseValue(7, b"a"), Register(1, 7, b"b")]),
  )
  assert_eq(@protocol.setup_max_auth_token_cache_size(setup), 100UL)
  assert_eq(@protocol.setup_max_auth_token_cache_size({ options: [], }), 0UL)
  assert_eq(
    @protocol.setup_max_auth_token_cache_size({
      options: [
        {
          kind: @protocol.setup_option_max_auth_token_cache_size,
          value: Data(b"x"),
        },
      ],
    }),
    0UL,
  )
  assert_decode_result_cause(
    @protocol.setup_auth_tokens({
      options: [
        { kind: @protocol.setup_option_auth_token, value: Data(b"token"), },
      ],
    }),
    InvalidAuthTokenStructure,
  )
}
