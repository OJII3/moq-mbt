///|
/// Encode `value` as a QUIC variable-length integer (RFC 9000 §16).
///
/// The shortest encoding is chosen. `value` must not exceed 2^62 - 1; larger
/// values abort instead of silently truncating.
pub fn encode_quic_varint(value : UInt64) -> Bytes {
  @moq_vi64.encode_quic_varint(value)
}

///|
/// Decode one QUIC variable-length integer starting at `offset`.
///
/// Returns the value and the offset just past the encoded integer, or `None`
/// when the input ends before the integer is complete. `offset` out of range
/// also yields `None`.
pub fn decode_quic_varint(input : Bytes, offset : Int32) -> (UInt64, Int32)? {
  @moq_vi64.decode_quic_varint(input, offset)
}
