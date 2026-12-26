///|
/// Early Draft 22 codecs, using vi64 rather than QUIC's 62-bit varint.
///
/// Decode failures keep the offending wire type so callers can report which
/// control message, parameter, or setup option failed. The handling policy for
/// unknown wire elements is uniform across the protocol layer:
///
/// - An unknown control message type fails decoding with
///   `UnsupportedControlMessage(kind)`. The session must close with
///   PROTOCOL_VIOLATION (Draft 22 §9).
/// - An unknown Message Parameter type fails decoding with
///   `UnsupportedParameter(kind)`. The session must close with
///   PROTOCOL_VIOLATION (Draft 22 §9.20).
/// - A known parameter in a message that does not allow it fails with
///   `InvalidParameterScope(kind)`; an invalid value fails with
///   `InvalidParameterValue(kind)`, matching the encoder's classification.
/// - An unknown SETUP option is not an error: `decode_setup` retains it in
///   `Setup.options` and the session/application ignores it. Duplicates of
///   unknown options are allowed; known unique options are not (Draft 22 §9.1).
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum CodecError {
  UnexpectedMessageType(UInt64)
  MalformedOptions
  OptionTypeOverflow
  DuplicateOption(UInt64)
  DuplicateParameter(UInt64)
  InvalidOptionValue(UInt64)
  OptionsOutOfOrder
  MessageTooLarge
  MalformedControlMessage
  UnsupportedControlMessage(UInt64)
  UnsupportedParameter(UInt64)
  InvalidParameterScope(UInt64)
  InvalidParameterValue(UInt64)
  InvalidRequestOkProperties
  InvalidFetchRange
  InvalidEndOfTrack
  InvalidTrackProperties
  InvalidGoAwayUri
  InvalidTrackName
  InvalidSubgroup
  InvalidFetchObject
  InvalidDatagram
}

///|
/// Coarse classification of a `CodecError` for callers that route failures to
/// a MoQT connection error or a user-facing message. The original
/// `CodecError` retains the offending type or kind.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum CodecErrorClass {
  /// The bytes do not match the wire format.
  Malformed
  /// The peer sent a control message type this version does not support.
  UnsupportedControlMessage
  /// The peer sent a Message Parameter type this version does not support.
  UnsupportedParameter
  /// A known parameter appeared in a message whose scope does not allow it.
  ParameterScope
  /// A known field, parameter, or setup option carried an invalid value.
  InvalidValue
  /// A message, parameter list, or option list was out of order or repeated.
  Ordering
  /// A protocol size limit was exceeded.
  TooLarge
}

///|
/// Classify a `CodecError` without losing the original detail.
pub fn CodecError::classification(self : CodecError) -> CodecErrorClass {
  match self {
    UnsupportedControlMessage(_) => UnsupportedControlMessage
    UnsupportedParameter(_) => UnsupportedParameter
    InvalidParameterScope(_) => ParameterScope
    InvalidOptionValue(_)
    | InvalidParameterValue(_)
    | InvalidRequestOkProperties
    | InvalidFetchRange
    | InvalidEndOfTrack
    | InvalidTrackProperties
    | InvalidGoAwayUri
    | InvalidTrackName
    | InvalidSubgroup
    | InvalidFetchObject
    | OptionTypeOverflow => InvalidValue
    DuplicateOption(_) | DuplicateParameter(_) | OptionsOutOfOrder => Ordering
    MessageTooLarge => TooLarge
    UnexpectedMessageType(_)
    | MalformedOptions
    | MalformedControlMessage
    | InvalidDatagram => Malformed
  }
}

///|
/// The wire type identified by the error, when it carries one. Callers can use
/// this to report which control message, parameter, or setup option caused a
/// failure without matching every `CodecError` variant.
pub fn CodecError::offending_type(self : CodecError) -> UInt64? {
  match self {
    UnexpectedMessageType(kind)
    | DuplicateOption(kind)
    | DuplicateParameter(kind)
    | InvalidOptionValue(kind)
    | UnsupportedControlMessage(kind)
    | UnsupportedParameter(kind)
    | InvalidParameterScope(kind)
    | InvalidParameterValue(kind) => Some(kind)
    _ => None
  }
}

///|
/// Complete includes the number of consumed input bytes.
#derive(Debug, Eq)
pub(all) enum DecodeResult[T] {
  Complete(T, Int32)
  Incomplete
  Invalid(CodecError)
}

///|
fn vi64_width(value : UInt64) -> Int32 {
  if value == 0UL {
    1
  } else {
    let bits = 64 - value.clz()
    if bits <= 56 {
      (bits + 6) / 7
    } else {
      9
    }
  }
}

///|
fn write_vi64_at(
  data : FixedArray[Byte],
  offset : Int32,
  width : Int32,
  value : UInt64,
) -> Unit {
  match width {
    1 => data[offset] = value.to_byte()
    2 => {
      data[offset] = (0x80UL | (value >> 8)).to_byte()
      data[offset + 1] = value.to_byte()
    }
    3 => {
      data[offset] = (0xc0UL | (value >> 16)).to_byte()
      data[offset + 1] = (value >> 8).to_byte()
      data[offset + 2] = value.to_byte()
    }
    4 => {
      data[offset] = (0xe0UL | (value >> 24)).to_byte()
      data[offset + 1] = (value >> 16).to_byte()
      data[offset + 2] = (value >> 8).to_byte()
      data[offset + 3] = value.to_byte()
    }
    _ => {
      for i = width - 1; i > 0; i = i - 1 {
        data[offset + i] = (value >> (8 * (width - 1 - i))).to_byte()
      }
      data[offset] = if width == 9 {
        0xff
      } else {
        let prefix = (0xff << (9 - width)) & 0xff
        (prefix | (value >> (8 * (width - 1))).to_int()).to_byte()
      }
    }
  }
}

///|
/// Encode a non-negative integer with the Draft 22 variable-length prefix form.
#trust_unsafe
pub fn encode_vi64(value : UInt64) -> Bytes {
  let width = vi64_width(value)
  let data = FixedArray::make(width, b'\x00')
  write_vi64_at(data, 0, width, value)
  data.unsafe_reinterpret_as_bytes()
}

///|
/// Growable byte output used by protocol encoders. Writes are bulk copies and
/// finishing reuses the backing storage when it is exactly sized.
priv struct ByteWriter {
  mut data : FixedArray[Byte]
  mut len : Int32
}

///|
fn ByteWriter::new(capacity~ : Int32) -> ByteWriter {
  { data: FixedArray::make(capacity, b'\x00'), len: 0, }
}

///|
fn ByteWriter::length(self : ByteWriter) -> Int32 {
  self.len
}

///|
fn ByteWriter::ensure(self : ByteWriter, extra : Int32) -> Unit {
  let required = self.len + extra
  if required <= self.data.length() {
    return
  }
  let current = self.data.length()
  let mut capacity = if current == 0 { 8 } else { current }
  while capacity < required {
    let next = capacity * 2
    capacity = if next <= capacity { required } else { next }
  }
  self.data = FixedArray::make_and_blit(
    self.data,
    allocate_len=capacity,
    init=b'\x00',
    len=self.len,
  )
}

///|
fn ByteWriter::write_byte(self : ByteWriter, value : Byte) -> Unit {
  let offset = self.len
  if offset == self.data.length() {
    self.ensure(1)
  }
  self.data[offset] = value
  self.len = offset + 1
}

///|
fn ByteWriter::write_vi64(self : ByteWriter, value : UInt64) -> Unit {
  let width = vi64_width(value)
  self.ensure(width)
  let offset = self.len
  write_vi64_at(self.data, offset, width, value)
  self.len = offset + width
}

///|
fn ByteWriter::write_bytes(self : ByteWriter, value : Bytes) -> Unit {
  let length = value.length()
  if length == 0 {
    return
  }
  self.ensure(length)
  let offset = self.len
  self.data.blit_from_bytes(offset, value, 0, length)
  self.len = offset + length
}

///|
fn ByteWriter::write_writer(self : ByteWriter, other : ByteWriter) -> Unit {
  let length = other.len
  if length == 0 {
    return
  }
  self.ensure(length)
  let offset = self.len
  other.data.blit_to(self.data, len=length, dst_offset=offset)
  self.len = offset + length
}

///|
fn ByteWriter::set_u16_be(
  self : ByteWriter,
  offset : Int32,
  value : Int32,
) -> Unit {
  self.data[offset] = (value >> 8).to_byte()
  self.data[offset + 1] = value.to_byte()
}

///|
#trust_unsafe
fn ByteWriter::finish(self : ByteWriter) -> Bytes {
  let length = self.len
  if length == 0 {
    return b""
  }
  if length == self.data.length() {
    self.data.unsafe_reinterpret_as_bytes()
  } else {
    FixedArray::make_and_blit(
      self.data,
      allocate_len=length,
      init=b'\x00',
      len=length,
    ).unsafe_reinterpret_as_bytes()
  }
}

///|
fn read_vi64(input : Bytes, offset : Int32, end : Int32) -> (UInt64, Int32)? {
  if offset >= end {
    return None
  }
  let first = input[offset].to_int()
  let width = @vi64.decoded_width(first)
  if end - offset < width {
    return None
  }
  let mut value = (first & (0xff >> width)).to_uint64()
  for i = 1; i < width; i = i + 1 {
    value = (value << 8) | input[offset + i].to_uint64()
  }
  Some((value, offset + width))
}

///|
/// One generic Key-Value-Pair value. Even kinds carry a varint, odd kinds carry
/// length-prefixed bytes.
priv enum KeyValue {
  VarInt(UInt64)
  Blob
}

///|
fn read_key_value_at(
  input : Bytes,
  offset : Int32,
  end : Int32,
  previous : UInt64,
) -> (UInt64, KeyValue, Int32)? {
  guard read_vi64(input, offset, end) is Some((delta, after_delta)) else {
    return None
  }
  if delta > 0xffffffffffffffffUL - previous {
    return None
  }
  let kind = previous + delta
  guard read_vi64(input, after_delta, end) is Some((number, next)) else {
    return None
  }
  if (kind & 1UL) == 0UL {
    Some((kind, VarInt(number), next))
  } else {
    if number > 65535UL || number > (end - next).to_uint64() {
      return None
    }
    let value_end = next + number.to_int()
    Some((kind, Blob, value_end))
  }
}

///|
/// Find a varint value by kind in a Track Properties Key-Value-Pair list.
/// `Err` reports a malformed list; `Ok(None)` means the kind is absent.
pub fn find_track_property_varint(
  properties : Bytes,
  wanted : UInt64,
) -> Result[UInt64?, CodecError] {
  let mut next = 0
  let mut previous = 0UL
  while next < properties.length() {
    guard read_key_value_at(properties, next, properties.length(), previous)
      is Some((kind, value, after)) else {
      return Err(InvalidTrackProperties)
    }
    next = after
    previous = kind
    if kind == wanted {
      return match value {
        VarInt(number) => Ok(Some(number))
        Blob => Err(InvalidTrackProperties)
      }
    }
  }
  Ok(None)
}

///|
/// `None` reports a malformed list. Odd property kinds carry bytes and do not
/// match a varint lookup.
pub fn property_varint_values(
  properties : Bytes,
  wanted : UInt64,
) -> Array[UInt64]? {
  let values : Array[UInt64] = []
  let mut next = 0
  let mut previous = 0UL
  while next < properties.length() {
    guard read_key_value_at(properties, next, properties.length(), previous)
      is Some((kind, value, after)) else {
      return None
    }
    next = after
    previous = kind
    if kind == wanted {
      match value {
        VarInt(number) => values.push(number)
        Blob => ()
      }
    }
  }
  Some(values)
}

///|
/// Return whether any varint property with kind `wanted` falls in any span.
/// `Err` reports a malformed list; odd property kinds carry bytes and do not
/// match a varint lookup.
pub fn property_varint_matches_spans(
  properties : Bytes,
  wanted : UInt64,
  spans : FixedArray[@moq_core.FilterSpan],
) -> Result[Bool, CodecError] {
  let mut matched = false
  let mut next = 0
  let mut previous = 0UL
  while next < properties.length() {
    guard read_key_value_at(properties, next, properties.length(), previous)
      is Some((kind, value, after)) else {
      return Err(InvalidTrackProperties)
    }
    next = after
    previous = kind
    if kind == wanted {
      match value {
        VarInt(number) =>
          if !matched && @moq_core.value_in_filter_spans(number, spans) {
            matched = true
          }
        Blob => ()
      }
    }
  }
  Ok(matched)
}

///|
/// Decode one variable-length integer from the start of `input`. Returns
/// `Incomplete` when the prefix or its payload is truncated.
pub fn decode_vi64(input : Bytes) -> DecodeResult[UInt64] {
  match read_vi64(input, 0, input.length()) {
    Some((value, end)) => Complete(value, end)
    None => Incomplete
  }
}

///|
fn read_varint_at(
  input : Bytes,
  offset : Int32,
  end : Int32,
) -> (UInt64, Int32)? {
  read_vi64(input, offset, end)
}

///|
fn read_bytes_at(input : Bytes, offset : Int32, end : Int32) -> (Bytes, Int32)? {
  guard read_varint_at(input, offset, end) is Some((length, next)) else {
    return None
  }
  if length > (end - next).to_uint64() {
    return None
  }
  let value_end = next + length.to_int()
  Some((input[next:value_end].to_owned(), value_end))
}

///|
pub extend CodecError with Debug::{to_repr}

///|
pub extend CodecError with Eq::{equal, not_equal}

///|
pub extend DecodeResult with Debug::{to_repr}

///|
pub extend DecodeResult with Eq::{equal, not_equal}
