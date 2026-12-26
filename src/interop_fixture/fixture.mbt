///|
/// Deterministic Object payload shared by the native and browser probes.
///
/// A non-positive `object_bytes` keeps the small identity string used by the
/// existing scenarios; a positive size repeats the identity plus `|` to the
/// requested length.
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
/// Object properties used by both probes.
pub fn object_properties() -> Bytes {
  b"\x02\x2a"
}

///|
/// Normal Object Datagram payload used by both probes.
pub fn object_datagram_payload() -> Bytes {
  b"track-probe-object-datagram"
}

///|
/// End-of-group Object Datagram payload used by both probes.
pub fn last_in_group_datagram_payload() -> Bytes {
  b"track-probe-last-in-group"
}
