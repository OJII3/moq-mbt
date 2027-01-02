///|
/// Encode bytes as lowercase hexadecimal, two digits per byte.
pub fn hex_encode(bytes : Bytes) -> String {
  let digits = b"0123456789abcdef"
  let encoded = FixedArray::make(bytes.length() * 2, (0 : Byte))
  for index, byte in bytes {
    let value = byte.to_int()
    encoded[index * 2] = digits[value >> 4]
    encoded[index * 2 + 1] = digits[value & 0xf]
  }
  @utf8.decode_lossy(Bytes::from_array(encoded))
}

///|
/// Write lowercase hexadecimal, two digits per byte, directly into `builder`.
fn write_hex(builder : StringBuilder, bytes : Bytes) -> Unit {
  let digits = b"0123456789abcdef"
  for byte in bytes {
    let value = byte.to_int()
    builder.write_char(digits[value >> 4].to_char())
    builder.write_char(digits[value & 0xf].to_char())
  }
}

///|
/// Order-preserving, unambiguous key for a Track Namespace and Name.
pub fn track_name_key(namespace_fields : Array[Bytes], name : Bytes) -> String {
  let builder = StringBuilder()
  builder.write_object(namespace_fields.length())
  builder.write_char('[')
  let mut first = true
  for field in namespace_fields {
    if !first {
      builder.write_char('/')
    }
    first = false
    builder.write_object(field.length())
    builder.write_char(':')
    write_hex(builder, field)
  }
  builder.write_char(']')
  builder.write_char('|')
  builder.write_object(name.length())
  builder.write_char(':')
  write_hex(builder, name)
  builder.to_string()
}

///|
/// Order-preserving key for an Object location.
pub fn object_location_key(group_id : UInt64, object_id : UInt64) -> String {
  "\{group_id}:\{object_id}"
}
