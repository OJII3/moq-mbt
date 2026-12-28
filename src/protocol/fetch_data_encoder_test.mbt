///|
fn fetch_object(group_id : UInt64, object_id : UInt64) -> @protocol.FetchObject {
  {
    group_id,
    subgroup_id: Some(2UL),
    object_id,
    publisher_priority: 9,
    datagram_forwarding: false,
    properties: b"\x02\x2a",
    payload: b"payload",
  }
}

///|
test "FetchDataEncoder::encoded_size matches encode and keeps state" {
  let encoder = @protocol.FetchDataEncoder::new(Ascending)
  let first = @protocol.FetchDataObject(fetch_object(1UL, 3UL))
  let second = @protocol.FetchDataObject(fetch_object(1UL, 4UL))
  let first_size = encoder.encoded_size(first).unwrap()
  let first_wire = encoder.encode(first).unwrap()
  assert_eq(first_size, first_wire.length())
  let second_size = encoder.encoded_size(second).unwrap()
  let second_wire = encoder.encode(second).unwrap()
  assert_eq(second_size, second_wire.length())
}

///|
test "FetchDataDecoder finish reports a DecodeError for trailing bytes" {
  let decoder = @protocol.FetchDataDecoder::new(Ascending)
  assert_decode_result_cause(decoder.finish(b"\x05"), InvalidFetchObject)
}
