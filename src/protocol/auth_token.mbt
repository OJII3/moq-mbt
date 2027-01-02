///|
/// Draft 22 §16.5 Authorization Token Alias Type code points.
pub let auth_token_alias_type_delete : UInt64 = 0x0

///|
#warnings("-missing_doc")
pub let auth_token_alias_type_register : UInt64 = 0x1

///|
#warnings("-missing_doc")
pub let auth_token_alias_type_use_alias : UInt64 = 0x2

///|
#warnings("-missing_doc")
pub let auth_token_alias_type_use_value : UInt64 = 0x3

///|
/// Draft 22 §8.9 Token structure. The variant tag is the Alias Type; Token
/// Value is the remainder of the enclosing length-prefixed parameter or SETUP
/// option, so it has no length prefix of its own.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum AuthToken {
  Delete(UInt64)
  Register(UInt64, UInt64, Bytes)
  UseAlias(UInt64)
  UseValue(UInt64, Bytes)
}

///|
/// Returns the Alias Type code point carried by the token.
pub fn AuthToken::alias_type_code(self : AuthToken) -> UInt64 {
  match self {
    Delete(_) => auth_token_alias_type_delete
    Register(_, _, _) => auth_token_alias_type_register
    UseAlias(_) => auth_token_alias_type_use_alias
    UseValue(_, _) => auth_token_alias_type_use_value
  }
}

///|
/// Returns the Token Alias for DELETE, REGISTER, and USE_ALIAS tokens.
pub fn AuthToken::token_alias(self : AuthToken) -> UInt64? {
  match self {
    Delete(token_alias) | Register(token_alias, _, _) | UseAlias(token_alias) =>
      Some(token_alias)
    UseValue(_, _) => None
  }
}

///|
/// Returns the Token Type for REGISTER and USE_VALUE tokens.
pub fn AuthToken::token_type(self : AuthToken) -> UInt64? {
  match self {
    Register(_, token_type, _) | UseValue(token_type, _) => Some(token_type)
    Delete(_) | UseAlias(_) => None
  }
}

///|
/// Returns the Token Value bytes for REGISTER and USE_VALUE tokens.
pub fn AuthToken::value(self : AuthToken) -> Bytes? {
  match self {
    Register(_, _, value) | UseValue(_, value) => Some(value)
    Delete(_) | UseAlias(_) => None
  }
}

///|
/// Encoded size of the Token structure without the enclosing parameter or
/// SETUP option length prefix.
pub fn AuthToken::encoded_size(self : AuthToken) -> Int32 {
  match self {
    Delete(token_alias) | UseAlias(token_alias) =>
      vi64_width(self.alias_type_code()) + vi64_width(token_alias)
    Register(token_alias, token_type, value) =>
      vi64_width(self.alias_type_code()) +
      vi64_width(token_alias) +
      vi64_width(token_type) +
      value.length()
    UseValue(token_type, value) =>
      vi64_width(self.alias_type_code()) +
      vi64_width(token_type) +
      value.length()
  }
}

///|
/// Draft 22 §9.1.3 token cache size: 16 bytes + the Token Value bytes for a
/// REGISTER token. Tokens that do not register an alias occupy no cache space.
pub fn AuthToken::cache_entry_size(self : AuthToken) -> UInt64? {
  match self {
    Register(_, _, value) => Some(16UL + value.length().to_uint64())
    Delete(_) | UseAlias(_) | UseValue(_, _) => None
  }
}

///|
fn write_auth_token(writer : ByteWriter, token : AuthToken) -> Unit {
  writer.write_vi64(token.alias_type_code())
  match token {
    Delete(token_alias) | UseAlias(token_alias) =>
      writer.write_vi64(token_alias)
    Register(token_alias, token_type, value) => {
      writer.write_vi64(token_alias)
      writer.write_vi64(token_type)
      writer.write_bytes(value)
    }
    UseValue(token_type, value) => {
      writer.write_vi64(token_type)
      writer.write_bytes(value)
    }
  }
}

///|
/// Encode a Token structure. The caller supplies the length prefix when the
/// token is carried in a length-prefixed field.
pub fn encode_auth_token(token : AuthToken) -> Bytes {
  let writer = ByteWriter::new(capacity=token.encoded_size())
  write_auth_token(writer, token)
  writer.finish()
}

///|
/// Decode a complete Token structure. Returns `InvalidAuthTokenStructure` when
/// the Token structure cannot be decoded (Draft 22 §8.9), which the session
/// maps to KEY_VALUE_FORMATTING_ERROR (0x6).
pub fn decode_auth_token(input : Bytes) -> Result[AuthToken, DecodeError] {
  match read_auth_token_view(input, 0, input.length(), AuthTokenField) {
    Ok((token, consumed)) =>
      if consumed == input.length() {
        Ok(token)
      } else {
        Err(
          DecodeError::new(InvalidAuthTokenStructure, AuthTokenField, consumed),
        )
      }
    Err(error) => Err(error)
  }
}

///|
fn read_auth_token_view(
  input : BytesView,
  offset : Int32,
  end : Int32,
  field : DecodeField,
) -> Result[(AuthToken, Int32), DecodeError] {
  guard read_vi64_view(input, offset, end) is Some((alias_type, next)) else {
    return Err(DecodeError::new(InvalidAuthTokenStructure, field, offset))
  }
  if alias_type == auth_token_alias_type_delete {
    guard read_vi64_view(input, next, end) is Some((token_alias, after_alias)) else {
      return Err(DecodeError::new(InvalidAuthTokenStructure, field, next))
    }
    if after_alias != end {
      return Err(
        DecodeError::new(InvalidAuthTokenStructure, field, after_alias),
      )
    }
    Ok((Delete(token_alias), after_alias))
  } else if alias_type == auth_token_alias_type_register {
    guard read_vi64_view(input, next, end) is Some((token_alias, after_alias)) else {
      return Err(DecodeError::new(InvalidAuthTokenStructure, field, next))
    }
    guard read_vi64_view(input, after_alias, end)
      is Some((token_type, after_type)) else {
      return Err(
        DecodeError::new(InvalidAuthTokenStructure, field, after_alias),
      )
    }
    let value = input[after_type:end].to_owned()
    Ok((Register(token_alias, token_type, value), end))
  } else if alias_type == auth_token_alias_type_use_alias {
    guard read_vi64_view(input, next, end) is Some((token_alias, after_alias)) else {
      return Err(DecodeError::new(InvalidAuthTokenStructure, field, next))
    }
    if after_alias != end {
      return Err(
        DecodeError::new(InvalidAuthTokenStructure, field, after_alias),
      )
    }
    Ok((UseAlias(token_alias), after_alias))
  } else if alias_type == auth_token_alias_type_use_value {
    guard read_vi64_view(input, next, end) is Some((token_type, after_type)) else {
      return Err(DecodeError::new(InvalidAuthTokenStructure, field, next))
    }
    let value = input[after_type:end].to_owned()
    Ok((UseValue(token_type, value), end))
  } else {
    Err(DecodeError::new(InvalidAuthTokenStructure, field, offset))
  }
}
