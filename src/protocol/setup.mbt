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
/// The options carried by a SETUP frame, in wire order.
#derive(Debug, Eq)
pub(all) struct Setup {
  options : Array[SetupOption]
}

///|
/// SETUP option types defined by Draft 22 §9.1. Options are a separate
/// namespace from Message Parameters.
pub let setup_option_path : UInt64 = 0x01

///|
/// AUTHORIZATION TOKEN setup option type.
pub let setup_option_auth_token : UInt64 = 0x03

///|
/// MAX_AUTH_TOKEN_CACHE_SIZE setup option type.
pub let setup_option_max_auth_token_cache_size : UInt64 = 0x04

///|
/// AUTHORITY setup option type.
pub let setup_option_authority : UInt64 = 0x05

///|
/// MAX_FILTER_RANGES setup option type.
pub let setup_option_max_filter_ranges : UInt64 = 0x06

///|
/// MOQT_IMPLEMENTATION setup option type.
pub let setup_option_moqt_implementation : UInt64 = 0x07

///|
/// MAX_REQUEST_UPDATES setup option type.
pub let setup_option_max_request_updates : UInt64 = 0x08

///|
fn unique_option(kind : UInt64) -> Bool {
  kind == setup_option_path ||
  kind == setup_option_max_auth_token_cache_size ||
  kind == setup_option_authority ||
  kind == setup_option_max_filter_ranges ||
  kind == setup_option_moqt_implementation ||
  kind == setup_option_max_request_updates
}

///|
/// The caller supplies options in ascending type order for delta encoding.
/// AUTHORIZATION TOKEN (type 3) and unknown options may be repeated.
pub fn encode_setup(setup : Setup) -> Result[Bytes, CodecError] {
  let mut capacity = 4
  for option in setup.options {
    capacity += 18
    match option.value {
      Integer(_) => ()
      Data(value) => capacity += value.length()
    }
  }
  let writer = ByteWriter::new(capacity~)
  writer.write_bytes(b"\xaf\x00")
  let length_offset = writer.length()
  writer.write_byte(b'\x00')
  writer.write_byte(b'\x00')
  let mut previous = 0UL
  let mut first = true
  for option in setup.options {
    if option.kind < previous {
      return Err(OptionsOutOfOrder)
    }
    if !first && option.kind == previous && unique_option(option.kind) {
      return Err(DuplicateOption(option.kind))
    }
    let delta = option.kind - previous
    match option.value {
      Integer(value) => {
        if (option.kind & 1) != 0 {
          return Err(InvalidOptionValue(option.kind))
        }
        let option_size = vi64_width(delta) + vi64_width(value)
        if writer.length() - length_offset - 2 + option_size > 65535 {
          return Err(MessageTooLarge)
        }
        writer.write_vi64(delta)
        writer.write_vi64(value)
      }
      Data(value) => {
        if (option.kind & 1) == 0 {
          return Err(InvalidOptionValue(option.kind))
        }
        if value.length() > 65535 {
          return Err(MessageTooLarge)
        }
        let option_size = vi64_width(delta) +
          vi64_width(value.length().to_uint64()) +
          value.length()
        if writer.length() - length_offset - 2 + option_size > 65535 {
          return Err(MessageTooLarge)
        }
        writer.write_vi64(delta)
        writer.write_vi64(value.length().to_uint64())
        writer.write_bytes(value)
      }
    }
    previous = option.kind
    first = false
  }
  writer.set_u16_be(length_offset, writer.length() - length_offset - 2)
  Ok(writer.finish())
}

///|
/// Read the SETUP frame kind and length without requiring the payload.
fn setup_frame_header(input : Bytes) -> DecodeResult[(Int32, Int32)] {
  guard read_vi64(input, 0, input.length()) is Some((kind, header)) else {
    return Incomplete
  }
  if kind != 0x2f00 {
    return Invalid(UnexpectedMessageType(kind))
  }
  if input.length() - header < 2 {
    return Incomplete
  }
  let length = (input[header].to_int() << 8) | input[header + 1].to_int()
  let start = header + 2
  Complete((start, start + length), start + length)
}

///|
/// Return the total byte length of a SETUP frame from its leading kind and
/// two-byte length header, without requiring the option payload.
pub fn setup_frame_length(input : Bytes) -> DecodeResult[Int32] {
  match setup_frame_header(input) {
    Complete((_, end), _) => Complete(end, end)
    Incomplete => Incomplete
    Invalid(error) => Invalid(error)
  }
}

///|
/// Parse one SETUP frame, leaving any following frames unconsumed.
/// A complete frame with truncated option fields is malformed, not incomplete.
/// Option semantics (URI, token authorization) are handled in the session.
pub fn decode_setup(input : Bytes) -> DecodeResult[Setup] {
  let (start, end) = match setup_frame_header(input) {
    Complete(bounds, _) => bounds
    Incomplete => return Incomplete
    Invalid(error) => return Invalid(error)
  }
  if input.length() < end {
    return Incomplete
  }
  let options : Array[SetupOption] = []
  let mut offset = start
  let mut previous = 0UL
  while offset < end {
    guard read_vi64(input, offset, end) is Some((delta, next)) else {
      return Invalid(MalformedOptions)
    }
    if delta > 0xffffffffffffffffUL - previous {
      return Invalid(OptionTypeOverflow)
    }
    let kind = previous + delta
    if !options.is_empty() && delta == 0 && unique_option(kind) {
      return Invalid(DuplicateOption(kind))
    }
    guard read_vi64(input, next, end) is Some((number, next)) else {
      return Invalid(MalformedOptions)
    }
    let value = if (kind & 1) == 0 {
      offset = next
      Integer(number)
    } else {
      if number > 65535 || number > (end - next).to_uint64() {
        return Invalid(MalformedOptions)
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
