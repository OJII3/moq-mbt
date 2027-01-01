///|
fn incremental_send_bytes(actions : Array[SessionAction]) -> Bytes {
  let mut bytes = b""
  for action in actions {
    match action {
      SendChunk(StreamId(_), data) | SendObjectChunk(StreamId(_), data, _) =>
        bytes = bytes + data
      _ => ()
    }
  }
  bytes
}

///|
fn incremental_decode_frames(
  bytes : Bytes,
) -> Array[@protocol.SubgroupFrame] raise {
  let (header, used) = match @protocol.decode_subgroup_header(bytes) {
    Complete(header, used) => (header, used)
    _ => fail("expected subgroup header")
  }
  let decoder = @protocol.SubgroupDecoder::new(header)
  let frames : Array[@protocol.SubgroupFrame] = []
  let mut remaining = bytes[used:].to_owned()
  while !remaining.is_empty() {
    match decoder.decode_next(remaining) {
      Complete(frame, used) => {
        frames.push(frame)
        remaining = remaining[used:].to_owned()
      }
      _ => fail("expected complete Object")
    }
  }
  frames
}

///|
test "incremental Object cannot begin before stream open" {
  let publisher = publisher_started()
  let (group, _) = writer_group_open(publisher, 0UL)
  assert_true(group.begin_object(2UL) is Err(ObjectStreamNotReady))
}

///|
test "incremental Object enforces exact payload length and blocks group FIN" {
  let publisher = publisher_started()
  let (group, token) = writer_group_open(publisher, 0UL)
  let actions = publisher
    .receive(StreamOpened(Object(token), StreamId(50)))
    .unwrap()
  let (object, header) = group.begin_object(3UL).unwrap()
  assert_true(group.begin_object(1UL) is Err(UnexpectedMessage))
  assert_eq(group.send(b"blocked"), Err(UnexpectedMessage))
  assert_eq(group.finish(), Err(UnexpectedMessage))
  assert_eq(object.finish(), Err(ObjectPayloadLengthMismatch))
  assert_eq(object.write(b"excess"), Err(ObjectPayloadLengthMismatch))
  let first = object.write(b"ab").unwrap()
  assert_eq(object.finish(), Err(ObjectPayloadLengthMismatch))
  let last = object.write(b"c").unwrap()
  assert_eq(object.finish(), Ok([]))
  assert_eq(object.write(b"late"), Err(UnexpectedMessage))
  assert_eq(object.finish(), Err(UnexpectedMessage))
  let bytes = incremental_send_bytes(actions + header + first + last)
  let frames = incremental_decode_frames(bytes)
  assert_eq(frames.length(), 1)
  assert_eq(frames[0].payload, b"abc")
  assert_true(group.send(b"next") is Ok(_))
  assert_true(group.finish() is Ok(_))
}

///|
test "incremental Object starts timeout at first nonempty payload chunk" {
  let publisher = delivery_publisher()
  ignore(publisher.receive(Clock(100UL)).unwrap())
  ignore(publisher.take_notices())
  let (group, token) = writer_group_open(publisher, 0UL)
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50))).unwrap())
  ignore(publisher.take_notices())
  let (object, header) = group.begin_object(3UL).unwrap()
  assert_true(header[0] is SendChunk(StreamId(50), _))
  assert_eq(object.write(b""), Ok([]))
  ignore(publisher.receive(Clock(120UL)).unwrap())
  ignore(publisher.take_notices())
  let first = object.write(b"a").unwrap()
  assert_true(first[0] is SendObjectChunk(StreamId(50), b"a", 130UL))
  ignore(publisher.receive(Clock(125UL)).unwrap())
  ignore(publisher.take_notices())
  let next = object.write(b"bc").unwrap()
  assert_true(next[0] is SendObjectChunk(StreamId(50), b"bc", 130UL))
}

///|
test "incremental Object write uses explicit Clock events" {
  let publisher = delivery_publisher_without_clock()
  let (group, token) = writer_group_open(publisher, 0UL)
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50))).unwrap())
  ignore(publisher.take_notices())
  let (object, header) = group.begin_object(2UL).unwrap()
  assert_true(header[0] is SendChunk(StreamId(50), _))
  assert_eq(object.write(b""), Ok([]))
  ignore(publisher.receive(Clock(120UL)).unwrap())
  let first = object.write(b"a").unwrap()
  assert_true(first[0] is SendObjectChunk(StreamId(50), b"a", 130UL))
  ignore(publisher.receive(Clock(125UL)).unwrap())
  let next = object.write(b"b").unwrap()
  assert_true(next[0] is SendObjectChunk(StreamId(50), b"b", 130UL))
}

///|
test "aborting group invalidates incremental Object writer" {
  let publisher = publisher_started()
  let (group, token) = writer_group_open(publisher, 0UL)
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50))).unwrap())
  ignore(publisher.take_notices())
  let (object, _) = group.begin_object(2UL).unwrap()
  ignore(object.write(b"a").unwrap())
  ignore(group.abort(2UL).unwrap())
  assert_eq(object.write(b"b"), Err(UnknownStream))
  assert_eq(object.finish(), Err(UnknownStream))
}

///|
test "incremental Object carries properties and zero length payload" {
  let publisher = publisher_started()
  let (group, actions) = publisher
    .open_object_group(StreamId(40), 0UL, has_properties=true)
    .unwrap()
  let token = match actions[0] {
    OpenStream(_, Object(value)) => value
    _ => fail("expected open")
  }
  let stream_header = publisher
    .receive(StreamOpened(Object(token), StreamId(50)))
    .unwrap()
  let (object, header) = group
    .begin_object(0UL, properties=b"\x02\x01")
    .unwrap()
  assert_eq(object.finish(), Ok([]))
  let bytes = incremental_send_bytes(stream_header + header)
  let frames = incremental_decode_frames(bytes)
  assert_eq(frames[0].payload, b"")
  assert_eq(frames[0].properties, b"\x02\x01")
  assert_eq(frames[0].status, Normal)
}

///|
test "incremental Object delivers two MiB using independent bounded chunks" {
  let publisher = publisher_started()
  let subscriber = subscriber_started()
  subscriber_start_stream(subscriber, 50)
  let (group, token) = writer_group_open(publisher, 0UL)
  let header = publisher
    .receive(StreamOpened(Object(token), StreamId(50)))
    .unwrap()
  ignore(
    subscriber
    .receive(StreamData(StreamId(50), incremental_send_bytes(header)))
    .unwrap(),
  )
  ignore(subscriber.take_notices())
  let (object, actions) = group.begin_object(2UL * 1024UL * 1024UL).unwrap()
  ignore(
    subscriber
    .receive(StreamData(StreamId(50), incremental_send_bytes(actions)))
    .unwrap(),
  )
  ignore(subscriber.take_notices())
  let chunk = Bytes::make(64 * 1024, 42)
  let mut received_count = 0
  for _ in 0..<32 {
    let actions = object.write(chunk).unwrap()
    assert_eq(actions.length(), 1)
    ignore(
      subscriber
      .receive(StreamData(StreamId(50), incremental_send_bytes(actions)))
      .unwrap(),
    )
    for frame in collect_frames(subscriber.take_notices()) {
      assert_eq(frame.payload.length(), 2 * 1024 * 1024)
      received_count = received_count + 1
    }
  }
  assert_eq(received_count, 1)
  assert_eq(object.finish(), Ok([]))
}

///|
test "Object receive buffer rejects configured limit" {
  let config = SessionConfig::{
    control_stream_buffer_limit: 1024UL * 1024UL,
    request_stream_buffer_limit: @protocol.max_control_message_bytes(),
    fetch_data_buffer_limit: 1024UL * 1024UL,
    unclassified_stream_buffer_limit: 1024UL * 1024UL,
    max_object_buffer_bytes: 8UL,
    max_early_datagram_count: 256UL,
    max_early_datagram_bytes: 1024UL * 1024UL,
    max_early_object_streams: 64UL,
    publish_done_drain_timeout_ms: 10000UL,
    max_closed_request_stream_routes: 1024UL,
    max_completed_requests: 1024UL,
    max_peer_update_ids: 1024UL,
    max_request_updates: 16UL,
    max_active_namespaces: 1024UL,
    max_datagram_token_tracks: 256UL,
    max_track_validation_entries: 4096UL,
    max_session_buffered_bytes: 64UL * 1024UL * 1024UL,
  }
  let subscriber = client_session_ready(config~)
  ignore(subscriber.subscribe_track(subscriber_track()).unwrap())
  ignore(subscriber.take_notices())
  ignore(subscriber.receive(StreamOpened(Request(0UL), StreamId(30))).unwrap())
  ignore(subscriber.take_notices())
  ignore(
    subscriber
    .receive(StreamData(StreamId(30), b"\x04\x00\x02\x01\x00"))
    .unwrap(),
  )
  ignore(subscriber.take_notices())
  subscriber_start_stream(subscriber, 9)
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(9),
        @protocol.encode_subgroup_header(subscriber_header(0UL, false)) +
        b"\x00\x10payload",
      ),
    ),
    Ok([StopReceiving(StreamId(9), 3UL)]),
  )
}

///|
test "incremental Object encodes the full UInt64 payload length with Draft22 vi64" {
  for
    (length, encoded_length) in [
      (0x4000000000000000UL, b"\xff\x40\x00\x00\x00\x00\x00\x00\x00"),
      (0xffffffffffffffffUL, b"\xff\xff\xff\xff\xff\xff\xff\xff\xff"),
    ] {
    let publisher = publisher_started()
    let (group, token) = writer_group_open(publisher, 0UL)
    ignore(
      publisher.receive(StreamOpened(Object(token), StreamId(50L))).unwrap(),
    )
    ignore(publisher.take_notices())
    let (object, actions) = group.begin_object(length).unwrap()
    assert_eq(actions, [SendChunk(StreamId(50L), b"\x00" + encoded_length)])
    assert_eq(object.write(b"a"), Ok([SendChunk(StreamId(50L), b"a")]))
    assert_eq(object.finish(), Err(ObjectPayloadLengthMismatch))
    ignore(group.abort(2UL).unwrap())
  }
}
