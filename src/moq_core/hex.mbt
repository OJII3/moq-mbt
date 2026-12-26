///|
/// Encode bytes as lowercase hexadecimal, two digits per byte.
pub fn hex_encode(bytes : Bytes) -> String {
  let digits = b"0123456789abcdef"
  let encoded : Array[Byte] = []
  for byte in bytes {
    let value = byte.to_int()
    encoded.push(digits[value >> 4])
    encoded.push(digits[value & 0xf])
  }
  @utf8.decode_lossy(Bytes::from_array(encoded))
}
