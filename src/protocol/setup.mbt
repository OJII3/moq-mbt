///|
/// A SETUP option value: a varint for even kinds and bytes for odd kinds.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum OptionValue {
  Integer(UInt64)
  Data(Bytes)
}

///|
/// Options retain unknown types and duplicate unknown values.
#derive(Debug, Eq)
pub(all) struct SetupOption {
  kind : UInt64
  value : OptionValue
}

///|
/// In wire order.
#derive(Debug, Eq)
pub(all) struct Setup {
  options : Array[SetupOption]
}

///|
/// SETUP option types defined by Draft 22 §9.1. Options are a separate
/// namespace from Message Parameters.
pub let setup_option_path : UInt64 = setup_option_path_kind

///|
#warnings("-missing_doc")
pub let setup_option_auth_token : UInt64 = setup_option_auth_token_kind

///|
#warnings("-missing_doc")
pub let setup_option_max_auth_token_cache_size : UInt64 = setup_option_max_auth_token_cache_size_kind

///|
#warnings("-missing_doc")
pub let setup_option_authority : UInt64 = setup_option_authority_kind

///|
#warnings("-missing_doc")
pub let setup_option_max_filter_ranges : UInt64 = setup_option_max_filter_ranges_kind

///|
#warnings("-missing_doc")
pub let setup_option_moqt_implementation : UInt64 = setup_option_moqt_implementation_kind

///|
#warnings("-missing_doc")
pub let setup_option_max_request_updates : UInt64 = setup_option_max_request_updates_kind

///|
fn unique_option(kind : UInt64) -> Bool {
  kind == setup_option_path_kind ||
  kind == setup_option_max_auth_token_cache_size_kind ||
  kind == setup_option_authority_kind ||
  kind == setup_option_max_filter_ranges_kind ||
  kind == setup_option_moqt_implementation_kind ||
  kind == setup_option_max_request_updates_kind
}

///|
/// The caller supplies options in ascending type order for delta encoding.
/// AUTHORIZATION TOKEN (type 3) and unknown options may be repeated.
fn write_setup(
  writer : ByteWriter,
  setup : Setup,
  limits : CodecLimits,
) -> Result[Unit, EncodeError] {
  writer.write_vi64(message_setup)
  let length_offset = writer.length()
  for _ in 0..<control_frame_length_bytes {
    writer.write_byte(b'\x00')
  }
  let mut previous = 0UL
  let mut first = true
  for option in setup.options {
    if option.kind < previous {
      return Err(EncodeError::new(OptionsOutOfOrder))
    }
    if !first && option.kind == previous && unique_option(option.kind) {
      return Err(EncodeError::new(DuplicateOption(option.kind)))
    }
    let delta = option.kind - previous
    match option.value {
      Integer(value) => {
        if (option.kind & 1) != 0 {
          return Err(EncodeError::new(InvalidOptionValue(option.kind)))
        }
        let option_size = vi64_width(delta) + vi64_width(value)
        if writer.length() -
          length_offset -
          control_frame_length_bytes +
          option_size >
          control_frame_payload_limit(limits) {
          return Err(EncodeError::new(MessageTooLarge))
        }
        writer.write_vi64(delta)
        writer.write_vi64(value)
      }
      Data(value) => {
        if (option.kind & 1) == 0 {
          return Err(EncodeError::new(InvalidOptionValue(option.kind)))
        }
        if value.length().to_uint64() > setup_option_data_limit(limits) {
          return Err(EncodeError::new(MessageTooLarge))
        }
        let option_size = vi64_width(delta) +
          vi64_width(value.length().to_uint64()) +
          value.length()
        if writer.length() -
          length_offset -
          control_frame_length_bytes +
          option_size >
          control_frame_payload_limit(limits) {
          return Err(EncodeError::new(MessageTooLarge))
        }
        writer.write_vi64(delta)
        writer.write_vi64(value.length().to_uint64())
        writer.write_bytes(value)
      }
    }
    previous = option.kind
    first = false
  }
  writer.set_u16_be(
    length_offset,
    writer.length() - length_offset - control_frame_length_bytes,
  )
  Ok(())
}

///|
/// The caller supplies options in ascending type order for delta encoding.
/// AUTHORIZATION TOKEN (type 3) and unknown options may be repeated.
pub fn encode_setup(
  setup : Setup,
  limits~ : CodecLimits = CodecLimits::default(),
) -> Result[Bytes, EncodeError] {
  let size = match setup_encoded_size(setup, limits) {
    Ok(size) => size
    Err(error) => return Err(error)
  }
  let writer = ByteWriter::new(capacity=size)
  match write_setup(writer, setup, limits) {
    Ok(_) => Ok(writer.finish())
    Err(error) => Err(error)
  }
}

///|
fn setup_encoded_size(
  setup : Setup,
  limits : CodecLimits,
) -> Result[Int32, EncodeError] {
  let writer = ByteWriter::new_counter()
  match write_setup(writer, setup, limits) {
    Ok(_) => Ok(writer.length())
    Err(error) => Err(error)
  }
}

///|
fn setup_frame_header(input : BytesView) -> DecodeResult[(Int32, Int32)] {
  guard read_vi64_view(input, 0, input.length()) is Some((kind, header)) else {
    return Incomplete(vi64_required(input, 0))
  }
  if kind != message_setup {
    return Invalid(DecodeError::new(UnexpectedMessageType(kind), SetupField, 0))
  }
  match read_control_frame_bounds_view(input, header) {
    Complete((start, end), _) => Complete((start, end), end)
    Incomplete(needed) => Incomplete(needed)
    Invalid(error) => Invalid(error)
  }
}

///|
/// Return the total byte length of a SETUP frame from its leading kind and
/// two-byte length header, without requiring the option payload.
pub fn setup_frame_length(input : Bytes) -> DecodeResult[Int32] {
  setup_frame_length_view(input)
}

///|
#warnings("-missing_doc")
pub fn setup_frame_length_view(input : BytesView) -> DecodeResult[Int32] {
  match setup_frame_header(input) {
    Complete((_, end), _) => Complete(end, end)
    Incomplete(needed) => Incomplete(needed)
    Invalid(error) => Invalid(error)
  }
}

///|
/// Parse one SETUP frame, leaving any following frames unconsumed.
/// A complete frame with truncated option fields is malformed, not incomplete.
/// Option semantics (URI, token authorization) are handled in the session.
pub fn decode_setup(
  input : Bytes,
  limits~ : CodecLimits = CodecLimits::default(),
) -> DecodeResult[Setup] {
  decode_setup_view(input, limits~)
}

///|
#warnings("-missing_doc")
pub fn decode_setup_view(
  input : BytesView,
  limits~ : CodecLimits = CodecLimits::default(),
) -> DecodeResult[Setup] {
  let (start, end) = match setup_frame_header(input) {
    Complete(bounds, _) => bounds
    Incomplete(needed) => return Incomplete(needed)
    Invalid(error) => return Invalid(error)
  }
  if input.length() < end {
    return Incomplete(end)
  }
  if end - start > control_frame_payload_limit(limits) {
    return Invalid(DecodeError::new(MessageTooLarge, SetupField, start))
  }
  let options : Array[SetupOption] = []
  let mut offset = start
  let mut previous = 0UL
  while offset < end {
    guard read_vi64_view(input, offset, end) is Some((delta, next)) else {
      return Invalid(
        DecodeError::new(MalformedOptions, SetupOptionField, offset),
      )
    }
    if delta > max_vi64_value - previous {
      return Invalid(
        DecodeError::new(OptionTypeOverflow, SetupOptionField, offset),
      )
    }
    let kind = previous + delta
    if !options.is_empty() && delta == 0 && unique_option(kind) {
      return Invalid(
        DecodeError::new(DuplicateOption(kind), SetupOptionField, offset),
      )
    }
    guard read_vi64_view(input, next, end) is Some((number, next)) else {
      return Invalid(
        DecodeError::new(MalformedOptions, SetupOptionField, offset),
      )
    }
    let value = if (kind & 1) == 0 {
      offset = next
      Integer(number)
    } else {
      if number > setup_option_data_limit(limits) ||
        number > (end - next).to_uint64() {
        return Invalid(
          DecodeError::new(MalformedOptions, SetupOptionField, offset),
        )
      }
      offset = next + number.to_int()
      Data(input[next:offset].to_owned())
    }
    options.push({ kind, value, })
    previous = kind
  }
  Complete({ options, }, end)
}

///|
/// Build an AUTHORIZATION TOKEN SETUP option (Option Type 0x03).
pub fn auth_token_setup_option(token : AuthToken) -> SetupOption {
  { kind: setup_option_auth_token_kind, value: Data(encode_auth_token(token)), }
}

///|
/// Decode all AUTHORIZATION TOKEN SETUP options in wire order. Returns
/// `InvalidAuthTokenStructure` when any option value is not a decodable Token.
pub fn setup_auth_tokens(
  setup : Setup,
) -> Result[Array[AuthToken], DecodeError] {
  let tokens : Array[AuthToken] = []
  for option in setup.options {
    if option.kind == setup_option_auth_token_kind {
      match option.value {
        Data(bytes) =>
          match decode_auth_token(bytes) {
            Ok(token) => tokens.push(token)
            Err(error) =>
              return Err(
                DecodeError::new(error.cause(), SetupOptionField, error.offset),
              )
          }
        _ =>
          return Err(
            DecodeError::new(InvalidAuthTokenStructure, SetupOptionField, 0),
          )
      }
    }
  }
  Ok(tokens)
}

///|
/// Returns the peer's advertised MAX_AUTH_TOKEN_CACHE_SIZE, or 0 when the
/// option is absent (Draft 22 §9.1.3). Zero prohibits token aliases.
pub fn setup_max_auth_token_cache_size(setup : Setup) -> UInt64 {
  let mut result = 0UL
  for option in setup.options {
    if option.kind == setup_option_max_auth_token_cache_size_kind {
      match option.value {
        Integer(value) => result = value
        _ => ()
      }
    }
  }
  result
}

///|
pub extend OptionValue with Debug::{to_repr}

///|
pub extend OptionValue with Eq::{equal, not_equal}

///|
pub extend SetupOption with Debug::{to_repr}

///|
pub extend SetupOption with Eq::{equal, not_equal}

///|
pub extend Setup with Debug::{to_repr}

///|
pub extend Setup with Eq::{equal, not_equal}
