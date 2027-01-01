///|
fn track_key(track : @protocol.TrackName) -> String {
  let fields : Array[String] = []
  for field in track.namespace_fields {
    fields.push("\{field.length()}:\{@moq_primitives.hex_encode(field)}")
  }
  "\{track.namespace_fields.length()}[\{fields.join("/")}]|\{track.name.length()}:\{@moq_primitives.hex_encode(track.name)}"
}

///|
fn namespace_key(track_namespace : @protocol.TrackNamespace) -> String {
  let fields : Array[String] = []
  for field in track_namespace.fields {
    fields.push("\{field.length()}:\{@moq_primitives.hex_encode(field)}")
  }
  "\{track_namespace.fields.length()}[\{fields.join("/")}]"
}

///|
fn cache_object_key(group_id : UInt64, object_id : UInt64) -> String {
  "\{group_id}:\{object_id}"
}
