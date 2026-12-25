///|
fn compare_int64(a : Int64, b : Int64) -> Int32 {
  if a < b {
    -1
  } else if a > b {
    1
  } else {
    0
  }
}

///|
fn compare_uint64(a : UInt64, b : UInt64) -> Int32 {
  if a < b {
    -1
  } else if a > b {
    1
  } else {
    0
  }
}

///|
fn sorted_strings(values : Array[String]) -> Array[String] {
  values.sort_by(fn(a, b) { a.compare(b) })
  values
}

///|
fn sorted_int64s(values : Array[Int64]) -> Array[Int64] {
  values.sort_by(compare_int64)
  values
}

///|
fn sorted_request_ids(
  values : Array[@session.RequestId],
) -> Array[@session.RequestId] {
  values.sort_by(fn(a, b) { compare_uint64(a.to_uint64(), b.to_uint64()) })
  values
}

///|
fn sorted_stream_ids(
  values : Array[@session.StreamId],
) -> Array[@session.StreamId] {
  values.sort_by(fn(a, b) { compare_int64(a.to_int64(), b.to_int64()) })
  values
}

///|
fn[V] sorted_string_keys(map : Map[String, V]) -> Array[String] {
  let keys : Array[String] = []
  for (key, _) in map {
    keys.push(key)
  }
  sorted_strings(keys)
}

///|
fn[V] sorted_int64_keys(map : Map[Int64, V]) -> Array[Int64] {
  let keys : Array[Int64] = []
  for (key, _) in map {
    keys.push(key)
  }
  sorted_int64s(keys)
}

///|
fn[V] sorted_request_id_keys(
  map : Map[@session.RequestId, V],
) -> Array[@session.RequestId] {
  let keys : Array[@session.RequestId] = []
  for (key, _) in map {
    keys.push(key)
  }
  sorted_request_ids(keys)
}

///|
fn[V] sorted_stream_keys(
  map : Map[@session.StreamId, V],
) -> Array[@session.StreamId] {
  let keys : Array[@session.StreamId] = []
  for (key, _) in map {
    keys.push(key)
  }
  sorted_stream_ids(keys)
}
