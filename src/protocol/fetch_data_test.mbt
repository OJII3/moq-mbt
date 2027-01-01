///|
test "FETCH_HEADER encodes and decodes the request ID" {
  let header = @protocol.FetchHeader::{ request_id: 42, }
  let wire = b"\x05\x2a"
  assert_eq(@protocol.encode_fetch_header(header), wire)
  assert_eq(
    @protocol.decode_fetch_header(wire),
    Complete(header, wire.length()),
  )
  assert_true(@protocol.decode_fetch_header(b"\x05") is Incomplete(_))
}

///|
test "FETCH objects round-trip and retain fetch-specific delta state" {
  let first = @protocol.FetchObject::{
    group_id: 10,
    subgroup_id: Some(3),
    object_id: 7,
    publisher_priority: 0x20,
    datagram_forwarding: false,
    properties: b"\x02\x2a",
    payload: b"first",
  }
  let second = @protocol.FetchObject::{
    group_id: 10,
    subgroup_id: Some(3),
    object_id: 8,
    publisher_priority: 0x20,
    datagram_forwarding: false,
    properties: b"",
    payload: b"",
  }
  let encoder = @protocol.FetchDataEncoder::new(Ascending)
  let first_wire = encoder.encode(FetchDataObject(first)).unwrap()
  let second_wire = encoder.encode(FetchDataObject(second)).unwrap()
  let decoder = @protocol.FetchDataDecoder::new(Ascending)
  assert_eq(
    decoder.decode_next(first_wire),
    Complete(FetchDataObject(first), first_wire.length()),
  )
  assert_eq(
    decoder.decode_next(second_wire),
    Complete(FetchDataObject(second), second_wire.length()),
  )
  assert_eq(decoder.finish(b""), Ok(()))
}

///|
test "FETCH object decoder consumes consecutive frames from one chunk" {
  let objects : Array[@protocol.FetchObject] = [
    {
      group_id: 10,
      subgroup_id: Some(2),
      object_id: 4,
      publisher_priority: 1,
      datagram_forwarding: false,
      properties: b"",
      payload: b"a",
    },
    {
      group_id: 12,
      subgroup_id: Some(3),
      object_id: 0,
      publisher_priority: 1,
      datagram_forwarding: false,
      properties: b"",
      payload: b"b",
    },
  ]
  let encoder = @protocol.FetchDataEncoder::new(Ascending)
  let wire = encoder.encode(FetchDataObject(objects[0])).unwrap() +
    encoder.encode(FetchDataObject(objects[1])).unwrap()
  let decoder = @protocol.FetchDataDecoder::new(Ascending)
  match decoder.decode_next(wire) {
    Complete(value, consumed) => {
      assert_eq(value, FetchDataObject(objects[0]))
      match decoder.decode_next(wire[consumed:].to_owned()) {
        Complete(next, final_consumed) => {
          assert_eq(next, FetchDataObject(objects[1]))
          assert_eq(consumed + final_consumed, wire.length())
        }
        _ => fail("expected second FETCH object")
      }
    }
    _ => fail("expected first FETCH object")
  }
}

///|
test "FETCH object decoder handles byte splits without advancing on incomplete input" {
  let object = @protocol.FetchObject::{
    group_id: 1,
    subgroup_id: Some(0),
    object_id: 2,
    publisher_priority: 7,
    datagram_forwarding: false,
    properties: b"",
    payload: b"payload",
  }
  let wire = @protocol.FetchDataEncoder::new(Ascending)
    .encode(FetchDataObject(object))
    .unwrap()
  for split = 0; split < wire.length(); split = split + 1 {
    let decoder = @protocol.FetchDataDecoder::new(Ascending)
    assert_true(decoder.decode_next(wire[:split].to_owned()) is Incomplete(_))
    assert_eq(
      decoder.decode_next(wire),
      Complete(FetchDataObject(object), wire.length()),
    )
  }
}

///|
test "FETCH object decoder preserves prior state across an incomplete next frame" {
  let first = @protocol.FetchObject::{
    group_id: 1,
    subgroup_id: Some(0),
    object_id: 2,
    publisher_priority: 7,
    datagram_forwarding: false,
    properties: b"",
    payload: b"a",
  }
  let next = @protocol.FetchObject::{
    group_id: 1,
    subgroup_id: Some(0),
    object_id: 3,
    publisher_priority: 7,
    datagram_forwarding: false,
    properties: b"",
    payload: b"payload",
  }
  let encoder = @protocol.FetchDataEncoder::new(Ascending)
  let first_wire = encoder.encode(FetchDataObject(first)).unwrap()
  let next_wire = encoder.encode(FetchDataObject(next)).unwrap()
  let decoder = @protocol.FetchDataDecoder::new(Ascending)
  assert_true(decoder.decode_next(first_wire) is Complete(_, _))
  assert_true(decoder.decode_next(next_wire[:2].to_owned()) is Incomplete(_))
  assert_eq(
    decoder.decode_next(next_wire),
    Complete(FetchDataObject(next), next_wire.length()),
  )
}

///|
test "FETCH range end is distinct and updates group and object references" {
  let marker = @protocol.FetchRangeEnd::{
    group_id: 5,
    object_id: 9,
    kind: EndOfUnknownRange,
  }
  let encoder = @protocol.FetchDataEncoder::new(Ascending)
  let wire = encoder.encode(FetchDataRangeEnd(marker)).unwrap()
  assert_eq(wire, b"\x81\x0c\x05\x09")
  let decoder = @protocol.FetchDataDecoder::new(Ascending)
  assert_eq(
    decoder.decode_next(wire),
    Complete(FetchDataRangeEnd(marker), wire.length()),
  )
  assert_decode_result_cause(decoder.finish(b"\x05"), InvalidFetchObject)
}

///|
test "FETCH range marker fields are absolute and retain actual object state" {
  let object = @protocol.FetchObject::{
    group_id: 5,
    subgroup_id: Some(2),
    object_id: 8,
    publisher_priority: 9,
    datagram_forwarding: false,
    properties: b"",
    payload: b"x",
  }
  let range = @protocol.FetchRangeEnd::{
    group_id: 5,
    object_id: 10,
    kind: EndOfNonExistentRange,
  }
  let after = @protocol.FetchObject::{
    group_id: 5,
    subgroup_id: Some(2),
    object_id: 11,
    publisher_priority: 9,
    datagram_forwarding: false,
    properties: b"",
    payload: b"y",
  }
  let encoder = @protocol.FetchDataEncoder::new(Ascending)
  let object_wire = encoder.encode(FetchDataObject(object)).unwrap()
  let range_wire = encoder.encode(FetchDataRangeEnd(range)).unwrap()
  let after_wire = encoder.encode(FetchDataObject(after)).unwrap()
  let decoder = @protocol.FetchDataDecoder::new(Ascending)
  assert_true(decoder.decode_next(object_wire) is Complete(_, _))
  assert_eq(
    decoder.decode_next(range_wire),
    Complete(FetchDataRangeEnd(range), range_wire.length()),
  )
  assert_eq(
    decoder.decode_next(after_wire),
    Complete(FetchDataObject(after), after_wire.length()),
  )
}

///|
test "FETCH decode_next_with_payload rejects trailing header bytes" {
  let object = @protocol.FetchObject::{
    group_id: 10,
    subgroup_id: Some(3),
    object_id: 7,
    publisher_priority: 0x20,
    datagram_forwarding: false,
    properties: b"\x02\x2a",
    payload: b"first",
  }
  let wire = @protocol.FetchDataEncoder::new(Ascending)
    .encode(FetchDataObject(object))
    .unwrap()
  let frame_header = wire[:wire.length() - 5]
  let decoder = @protocol.FetchDataDecoder::new(Ascending)
  assert_eq(
    decoder.decode_next_with_payload(frame_header, b"first"),
    Complete(FetchDataObject(object), wire.length()),
  )
  let trailing_decoder = @protocol.FetchDataDecoder::new(Ascending)
  assert_decode_cause(
    trailing_decoder.decode_next_with_payload(
      (frame_header.to_owned() + b"\x00").exact_view(),
      b"first",
    ),
    InvalidFetchObject,
  )
}

///|
test "FETCH range end rejects payload override and trailing header bytes" {
  let marker = @protocol.FetchRangeEnd::{
    group_id: 5,
    object_id: 9,
    kind: EndOfUnknownRange,
  }
  let wire = @protocol.FetchDataEncoder::new(Ascending)
    .encode(FetchDataRangeEnd(marker))
    .unwrap()
  let decoder = @protocol.FetchDataDecoder::new(Ascending)
  assert_decode_cause(decoder.decode_next(wire + b"\x00"), InvalidFetchObject)
  let override_decoder = @protocol.FetchDataDecoder::new(Ascending)
  assert_decode_cause(
    override_decoder.decode_next_with_payload(wire.exact_view(), b""),
    InvalidFetchObject,
  )
}

///|
test "FETCH datagram bit ignores subgroup mode bits" {
  let object = @protocol.FetchObject::{
    group_id: 3,
    subgroup_id: None,
    object_id: 2,
    publisher_priority: 4,
    datagram_forwarding: true,
    properties: b"",
    payload: b"d",
  }
  let wire = @protocol.FetchDataEncoder::new(Ascending)
    .encode(FetchDataObject(object))
    .unwrap()
  let altered = Bytes::from_array([wire[0] | 0x03, ..wire[1:]])
  assert_eq(
    @protocol.FetchDataDecoder::new(Ascending).decode_next(altered),
    Complete(FetchDataObject(object), wire.length()),
  )
}

///|
test "FETCH descending group order and integer overflow are validated" {
  let first = @protocol.FetchObject::{
    group_id: 9,
    subgroup_id: Some(0),
    object_id: 4,
    publisher_priority: 3,
    datagram_forwarding: false,
    properties: b"",
    payload: b"a",
  }
  let next = @protocol.FetchObject::{
    group_id: 7,
    subgroup_id: Some(0),
    object_id: 0,
    publisher_priority: 3,
    datagram_forwarding: false,
    properties: b"",
    payload: b"b",
  }
  let encoder = @protocol.FetchDataEncoder::new(Descending)
  let first_wire = encoder.encode(FetchDataObject(first)).unwrap()
  let next_wire = encoder.encode(FetchDataObject(next)).unwrap()
  let decoder = @protocol.FetchDataDecoder::new(Descending)
  assert_true(decoder.decode_next(first_wire) is Complete(_, _))
  assert_eq(
    decoder.decode_next(next_wire),
    Complete(FetchDataObject(next), next_wire.length()),
  )

  let max = 0xffffffffffffffffUL
  let initial = b"\x1c" +
    @protocol.encode_vi64(max) +
    @protocol.encode_vi64(max) +
    b"\x03\x00"
  let at_max = @protocol.FetchDataDecoder::new(Ascending)
  assert_true(at_max.decode_next(initial) is Complete(_, _))
  assert_decode_cause(at_max.decode_next(b"\x00"), InvalidFetchObject)
}

///|
test "FETCH rejects undefined flags and leading marker state references" {
  assert_decode_cause(
    @protocol.FetchDataDecoder::new(Ascending).decode_next(b"\x81\x00"),
    InvalidFetchObject,
  )
  let decoder = @protocol.FetchDataDecoder::new(Ascending)
  assert_true(decoder.decode_next(b"\x81\x0c\x01\x02") is Complete(_, _))
  assert_decode_cause(decoder.decode_next(b"\x01\x00"), InvalidFetchObject)
}

///|
test "FETCH timed-out range marker uses Draft 22 flags" {
  let marker = @protocol.FetchRangeEnd::{
    group_id: 7,
    object_id: 9,
    kind: EndOfTimedOutRange,
  }
  let encoder = @protocol.FetchDataEncoder::new(Ascending)
  let wire = encoder.encode(FetchDataRangeEnd(marker)).unwrap()
  assert_eq(wire, b"\x82\x0c\x07\x09")
  let decoder = @protocol.FetchDataDecoder::new(Ascending)
  assert_eq(
    decoder.decode_next(wire),
    Complete(FetchDataRangeEnd(marker), wire.length()),
  )
}

///|
test "FETCH range end encoder always sets explicit group and object delta flags" {
  let object = @protocol.FetchObject::{
    group_id: 5,
    subgroup_id: Some(2),
    object_id: 8,
    publisher_priority: 9,
    datagram_forwarding: false,
    properties: b"",
    payload: b"x",
  }
  for
    kind in [
      @protocol.FetchRangeKind::EndOfNonExistentRange,
      EndOfUnknownRange,
      EndOfTimedOutRange,
    ] {
    let encoder = @protocol.FetchDataEncoder::new(Ascending)
    let object_wire = encoder.encode(FetchDataObject(object)).unwrap()
    let marker = @protocol.FetchRangeEnd::{ group_id: 5, object_id: 9, kind, }
    let wire = encoder.encode(FetchDataRangeEnd(marker)).unwrap()
    let flags = match @protocol.decode_vi64(wire) {
      Complete(flags, _) => flags
      _ => 0UL
    }
    assert_true(flags > 0x7fUL)
    assert_eq(flags & 0x08UL, 0x08UL)
    assert_eq(flags & 0x04UL, 0x04UL)
    let decoder = @protocol.FetchDataDecoder::new(Ascending)
    assert_true(decoder.decode_next(object_wire) is Complete(_, _))
    assert_eq(
      decoder.decode_next(wire),
      Complete(FetchDataRangeEnd(marker), wire.length()),
    )
  }
}

///|
test "FETCH object properties must be valid KVP lists" {
  let object = @protocol.FetchObject::{
    group_id: 1,
    subgroup_id: Some(0),
    object_id: 2,
    publisher_priority: 3,
    datagram_forwarding: false,
    properties: b"\x02",
    payload: b"x",
  }
  assert_encode_cause(
    @protocol.FetchDataEncoder::new(Ascending).encode(FetchDataObject(object)),
    InvalidTrackProperties,
  )
  let wire = b"\x3c\x01\x02\x03\x01\x02\x01x"
  assert_decode_cause(
    @protocol.FetchDataDecoder::new(Ascending).decode_next(wire),
    InvalidTrackProperties,
  )
}
