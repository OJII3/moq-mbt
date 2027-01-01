///|
/// Largest value a QUIC variable-length integer can carry (RFC 9000 §16).
let quic_varint_max : UInt64 = 0x3fffffffffffffffUL

///|
/// Failure to encode a QUIC variable-length integer.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum QuicVarintError {
  /// The value exceeds 2^62 - 1.
  ValueOutOfRange
}

///|
/// Encode `value` as a QUIC variable-length integer (RFC 9000 §16).
///
/// The shortest encoding is chosen. Returns `Err(ValueOutOfRange)` when
/// `value` exceeds 2^62 - 1 instead of aborting.
pub fn encode_quic_varint(value : UInt64) -> Result[Bytes, QuicVarintError] {
  if value > quic_varint_max {
    Err(ValueOutOfRange)
  } else if value <= 0x3fUL {
    Ok(Bytes::from_array([value.to_byte()]))
  } else if value <= 0x3fffUL {
    Ok(
      Bytes::from_array([
        (0x40UL | (value >> 8)).to_byte(),
        (value & 0xffUL).to_byte(),
      ]),
    )
  } else if value <= 0x3fffffffUL {
    Ok(
      Bytes::from_array([
        (0x80UL | (value >> 24)).to_byte(),
        ((value >> 16) & 0xffUL).to_byte(),
        ((value >> 8) & 0xffUL).to_byte(),
        (value & 0xffUL).to_byte(),
      ]),
    )
  } else {
    Ok(
      Bytes::from_array([
        (0xc0UL | (value >> 56)).to_byte(),
        ((value >> 48) & 0xffUL).to_byte(),
        ((value >> 40) & 0xffUL).to_byte(),
        ((value >> 32) & 0xffUL).to_byte(),
        ((value >> 24) & 0xffUL).to_byte(),
        ((value >> 16) & 0xffUL).to_byte(),
        ((value >> 8) & 0xffUL).to_byte(),
        (value & 0xffUL).to_byte(),
      ]),
    )
  }
}

///|
/// Decode one QUIC variable-length integer starting at `offset`.
///
/// Returns the value and the offset just past the encoded integer, or `None`
/// when the input ends before the integer is complete. `offset` out of range
/// also yields `None`.
pub fn decode_quic_varint(input : Bytes, offset : Int32) -> (UInt64, Int32)? {
  if offset < 0 || offset >= input.length() {
    return None
  }
  let first = input[offset].to_int()
  let width = 1 << (first >> 6)
  if offset + width > input.length() {
    return None
  }
  let mut value = (first & 0x3f).to_uint64()
  for index in 1..<width {
    value = (value << 8) | input[offset + index].to_uint64()
  }
  Some((value, offset + width))
}
