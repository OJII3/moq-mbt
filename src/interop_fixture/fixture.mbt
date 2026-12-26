///|
/// A non-positive `object_bytes` returns the identity string; a positive value
/// repeats the identity plus `|` to exactly `object_bytes` bytes.
pub fn object_payload(
  group_id : UInt64,
  object_id : UInt64,
  object_bytes : Int32,
) -> Bytes {
  if object_bytes <= 0 {
    return @utf8.encode("group-\{group_id}-object-\{object_id}")
  }
  let seed = @utf8.encode("group-\{group_id}-object-\{object_id}|")
  let payload : Array[Byte] = Array::make(object_bytes, b'.')
  for index in 0..<object_bytes {
    payload[index] = seed[index % seed.length()]
  }
  Bytes::from_array(payload)
}

///|
#warnings("-missing_doc")
pub fn object_properties() -> Bytes {
  b"\x02\x2a"
}

///|
#warnings("-missing_doc")
pub fn object_datagram_payload() -> Bytes {
  b"track-probe-object-datagram"
}

///|
#warnings("-missing_doc")
pub fn last_in_group_datagram_payload() -> Bytes {
  b"track-probe-last-in-group"
}
