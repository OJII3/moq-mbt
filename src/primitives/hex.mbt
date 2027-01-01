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

///|
/// Order-preserving, unambiguous key for a Track Namespace and Name. Each
/// namespace field is length-prefixed and hex-encoded, fields are separated by
/// `/`, and the track name is length-prefixed and hex-encoded after `|`.
pub fn track_name_key(namespace_fields : Array[Bytes], name : Bytes) -> String {
  let fields : Array[String] = []
  for field in namespace_fields {
    fields.push("\{field.length()}:\{hex_encode(field)}")
  }
  "\{namespace_fields.length()}[\{fields.join("/")}]|\{name.length()}:\{hex_encode(name)}"
}

///|
/// Order-preserving key for an Object location.
pub fn object_location_key(group_id : UInt64, object_id : UInt64) -> String {
  "\{group_id}:\{object_id}"
}
