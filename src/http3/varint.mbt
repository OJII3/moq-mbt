///|
/// Encode `value` as a QUIC variable-length integer (RFC 9000 §16).
///
/// The shortest encoding is chosen. Returns `Err(ValueOutOfRange)` when
/// `value` exceeds 2^62 - 1 instead of silently truncating or aborting.
pub fn encode_quic_varint(
  value : UInt64,
) -> Result[Bytes, @vi64.QuicVarintError] {
  @vi64.encode_quic_varint(value)
}

///|
/// Decode one QUIC variable-length integer starting at `offset`.
///
/// Returns the value and the offset just past the encoded integer, or `None`
/// when the input ends before the integer is complete. `offset` out of range
/// also yields `None`.
pub fn decode_quic_varint(input : Bytes, offset : Int32) -> (UInt64, Int32)? {
  @vi64.decode_quic_varint(input, offset)
}
