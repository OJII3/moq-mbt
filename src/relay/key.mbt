///|
fn hex_encode(bytes : Bytes) -> String {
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
fn track_key(track : @protocol.TrackName) -> String {
  let fields : Array[String] = []
  for field in track.namespace_fields {
    fields.push("\{field.length()}:\{hex_encode(field)}")
  }
  "\{track.namespace_fields.length()}[\{fields.join("/")}]|\{track.name.length()}:\{hex_encode(track.name)}"
}

///|
fn namespace_key(track_namespace : @protocol.TrackNamespace) -> String {
  let fields : Array[String] = []
  for field in track_namespace.fields {
    fields.push("\{field.length()}:\{hex_encode(field)}")
  }
  "\{track_namespace.fields.length()}[\{fields.join("/")}]"
}

///|
fn cache_object_key(group_id : UInt64, object_id : UInt64) -> String {
  "\{group_id}:\{object_id}"
}

///|
fn now_ms() -> UInt64 {
  @env.now()
}

///|
let max_pending_subscriptions : Int32 = 256

///|
let max_pending_rendezvous_ms : UInt64 = 60000UL
