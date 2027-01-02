///|
fn track_key(track : @protocol.TrackName) -> String {
  @primitives.track_name_key(track.namespace_fields, track.name)
}

///|
fn namespace_key(track_namespace : @protocol.TrackNamespace) -> String {
  let fields : Array[String] = []
  for field in track_namespace.fields {
    fields.push("\{field.length()}:\{@primitives.hex_encode(field)}")
  }
  "\{track_namespace.fields.length()}[\{fields.join("/")}]"
}

///|
/// Compact cache map key that avoids allocating a formatted location string on
/// every cache lookup and insert.
#derive(Eq, Hash)
priv struct CacheKey {
  group_id : UInt64
  object_id : UInt64
}

///|
fn cache_object_key(group_id : UInt64, object_id : UInt64) -> CacheKey {
  { group_id, object_id, }
}
