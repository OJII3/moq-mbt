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
///
/// Ownership policy: decoders borrow their input (`Bytes` or `BytesView`) only
/// for the duration of the call. Decoded messages and frames always own their
/// variable-length `properties` and `payload` bytes, so callers can retain them
/// after the input buffer is reused. Encoders accept owned message values and
/// return owned `Bytes`; size measurement uses the same writers with a counting
/// sink and allocates no output buffer.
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
  Malformed
  UnsupportedControlMessage
  UnsupportedParameter
  ParameterScope
  InvalidValue
  Ordering
  TooLarge
}

///|
#warnings("-missing_doc")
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
/// The wire type identified by the error, when it carries one, so callers can
/// report the failing control message, parameter, or setup option.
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
/// An error found while encoding a locally constructed value. Encoding errors
/// are local API misuse or invalid values, not peer protocol violations.
#derive(Debug, Eq)
pub(all) struct EncodeError {
  cause : CodecError
}

///|
/// Wrap a cause as an encoding error.
pub fn EncodeError::new(cause : CodecError) -> EncodeError {
  { cause, }
}

///|
/// The underlying cause with the same taxonomy as decoding errors.
pub fn EncodeError::cause(self : EncodeError) -> CodecError {
  self.cause
}

///|
/// Coarse classification of the underlying cause.
pub fn EncodeError::classification(self : EncodeError) -> CodecErrorClass {
  self.cause.classification()
}

///|
/// Wire type carried by the underlying cause, when it has one.
pub fn EncodeError::offending_type(self : EncodeError) -> UInt64? {
  self.cause.offending_type()
}

///|
/// The part of a wire value that a decoder was reading when it failed.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum DecodeField {
  ControlFrameField
  ControlMessageField
  ControlPayloadField
  ParameterField
  LocationFilterField
  RangeFilterField
  TrackNameField
  TrackNamespaceField
  ReasonField
  ObjectPropertiesField
  SetupField
  SetupOptionField
  SubgroupHeaderField
  SubgroupFrameField
  FetchHeaderField
  FetchDataFrameField
  DatagramField
}

///|
/// An error found while decoding bytes received from a peer. `field` names the
/// wire field being read and `offset` is the byte offset in the decoder input
/// where the failure was detected.
#derive(Debug, Eq)
pub(all) struct DecodeError {
  cause : CodecError
  field : DecodeField
  offset : Int32
}

///|
/// Build a decode error with the failing field and byte offset.
pub fn DecodeError::new(
  cause : CodecError,
  field : DecodeField,
  offset : Int32,
) -> DecodeError {
  { cause, field, offset, }
}

///|
/// The underlying cause with the same taxonomy as encoding errors.
pub fn DecodeError::cause(self : DecodeError) -> CodecError {
  self.cause
}

///|
/// Coarse classification of the underlying cause.
pub fn DecodeError::classification(self : DecodeError) -> CodecErrorClass {
  self.cause.classification()
}

///|
/// Wire type carried by the underlying cause, when it has one.
pub fn DecodeError::offending_type(self : DecodeError) -> UInt64? {
  self.cause.offending_type()
}

///|
/// Complete includes the number of consumed input bytes.
#derive(Debug, Eq)
pub(all) enum DecodeResult[T] {
  Complete(T, Int32)
  /// The minimum total input length needed to retry the decode.
  Incomplete(Int32)
  Invalid(DecodeError)
}

///|
fn vi64_width(value : UInt64) -> Int32 {
  @vi64.encoded_width_of(value).to_int()
}

///|
/// Encode a non-negative integer with the Draft 22 variable-length prefix form.
pub fn encode_vi64(value : UInt64) -> Bytes {
  @vi64.encode_vi64(value)
}

///|
priv struct ByteWriter {
  mut data : FixedArray[Byte]
  mut len : Int32
  counting : Bool
}

///|
fn ByteWriter::new(capacity~ : Int32) -> ByteWriter {
  { data: FixedArray::make(capacity, b'\x00'), len: 0, counting: false, }
}

///|
/// A writer that only counts the bytes the same write calls would emit. Size
/// measurement runs the encoder with this sink so the two cannot drift.
fn ByteWriter::new_counter() -> ByteWriter {
  { data: [], len: 0, counting: true, }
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
  if self.counting {
    self.len += 1
    return
  }
  let offset = self.len
  if offset == self.data.length() {
    self.ensure(1)
  }
  self.data[offset] = value
  self.len = offset + 1
}

///|
fn ByteWriter::write_vi64(self : ByteWriter, value : UInt64) -> Unit {
  let width = @vi64.encoded_width_of(value).to_int()
  if self.counting {
    self.len += width
    return
  }
  self.ensure(width)
  let offset = self.len
  ignore(@vi64.write_vi64_at(self.data, offset, value))
  self.len = offset + width
}

///|
fn ByteWriter::write_bytes(self : ByteWriter, value : Bytes) -> Unit {
  let length = value.length()
  if length == 0 {
    return
  }
  if self.counting {
    self.len += length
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
  if self.counting {
    self.len += length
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
  if self.counting {
    return
  }
  self.data[offset] = (value >> 8).to_byte()
  self.data[offset + 1] = value.to_byte()
}

///|
#trust_unsafe
fn ByteWriter::finish(self : ByteWriter) -> Bytes {
  if self.counting {
    return b""
  }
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
  @vi64.decode_vi64(input, offset, end)
}

///|
fn read_vi64_view(
  input : BytesView,
  offset : Int32,
  end : Int32,
) -> (UInt64, Int32)? {
  @vi64.decode_vi64_view(input, offset, end)
}

///|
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
  if delta > max_vi64_value - previous {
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
/// `Err` reports a malformed list; `Ok(None)` means the kind is absent.
pub fn find_track_property_varint(
  properties : Bytes,
  wanted : UInt64,
) -> Result[UInt64?, DecodeError] {
  let mut next = 0
  let mut previous = 0UL
  while next < properties.length() {
    guard read_key_value_at(properties, next, properties.length(), previous)
      is Some((kind, value, after)) else {
      return Err(
        DecodeError::new(InvalidTrackProperties, ObjectPropertiesField, next),
      )
    }
    next = after
    previous = kind
    if kind == wanted {
      return match value {
        VarInt(number) => Ok(Some(number))
        Blob =>
          Err(
            DecodeError::new(
              InvalidTrackProperties,
              ObjectPropertiesField,
              next,
            ),
          )
      }
    }
  }
  Ok(None)
}

///|
/// `Err` reports a malformed list. Odd property kinds carry bytes and do not
/// match a varint lookup.
pub fn property_varint_values(
  properties : Bytes,
  wanted : UInt64,
) -> Result[Array[UInt64], DecodeError] {
  let values : Array[UInt64] = []
  let mut next = 0
  let mut previous = 0UL
  while next < properties.length() {
    guard read_key_value_at(properties, next, properties.length(), previous)
      is Some((kind, value, after)) else {
      return Err(
        DecodeError::new(InvalidTrackProperties, ObjectPropertiesField, next),
      )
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
  Ok(values)
}

///|
/// `Err` reports a malformed list; odd property kinds carry bytes and do not
/// match a varint lookup.
pub fn property_varint_matches_spans(
  properties : Bytes,
  wanted : UInt64,
  spans : FixedArray[@moq_core.FilterSpan],
) -> Result[Bool, DecodeError] {
  let mut matched = false
  let mut next = 0
  let mut previous = 0UL
  while next < properties.length() {
    guard read_key_value_at(properties, next, properties.length(), previous)
      is Some((kind, value, after)) else {
      return Err(
        DecodeError::new(InvalidTrackProperties, ObjectPropertiesField, next),
      )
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
/// Returns `Incomplete` when the prefix or its payload is truncated.
pub fn decode_vi64(input : Bytes) -> DecodeResult[UInt64] {
  match read_vi64(input, 0, input.length()) {
    Some((value, end)) => Complete(value, end)
    None => Incomplete(vi64_required(input, 0))
  }
}

///|
/// Minimum total input length needed for a vi64 starting at `offset`.
fn vi64_required(input : BytesView, offset : Int32) -> Int32 {
  if offset >= input.length() {
    offset + 1
  } else {
    offset + @vi64.decoded_width_of(input[offset].to_int()).to_int()
  }
}

///|
/// Saturating `base + extra` for frame-length arithmetic.
fn frame_end_offset(base : Int32, extra : UInt64) -> Int32 {
  let max = 2147483647
  if extra > (max - base).to_uint64() {
    max
  } else {
    base + extra.to_int()
  }
}

///|
/// Read a vi64-length-prefixed byte string from a view. `field` names the
/// enclosing wire field for decode errors.
fn read_bytes_view(
  input : BytesView,
  offset : Int32,
  end : Int32,
  field : DecodeField,
) -> Result[(Bytes, Int32), DecodeError] {
  guard read_vi64_view(input, offset, end) is Some((length, next)) else {
    return Err(DecodeError::new(MalformedControlMessage, field, offset))
  }
  if length > (end - next).to_uint64() {
    return Err(DecodeError::new(MalformedControlMessage, field, offset))
  }
  let value_end = next + length.to_int()
  Ok((input[next:value_end].to_owned(), value_end))
}

///|
pub extend CodecError with Debug::{to_repr}

///|
pub extend CodecError with Eq::{equal, not_equal}

///|
pub extend DecodeResult with Debug::{to_repr}

///|
pub extend DecodeResult with Eq::{equal, not_equal}
