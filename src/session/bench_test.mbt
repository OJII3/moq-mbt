///|
fn bench_header() -> @protocol.SubgroupHeader {
  {
    track_alias: 1UL,
    group_id: 0UL,
    subgroup_id_mode: Zero,
    publisher_priority: None,
    end_of_group: true,
    first_object: true,
    has_properties: false,
  }
}

///|
fn bench_frame(
  object_id : UInt64,
  payload : Bytes,
) -> @protocol.SubgroupFrame {
  { object_id, status: Normal, properties: b"", payload }
}

///|
fn bench_publisher_with_subscriptions(
  subscription_count : Int32,
) -> @session.Session raise {
  let publisher = client_session_ready()
  ignore(
    publisher
    .publish_track(publisher_track(), TrackAlias(1))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .receive(StreamOpened(Request(0), StreamId(20)))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher.receive(StreamData(StreamId(20), b"\x07\x00\x01\x00")),
  )
  ignore(publisher.take_notices())
  for i in 0..<subscription_count {
    let stream = @session.StreamId(40L + i.to_int64())
    ignore(
      publisher
      .receive(InboundStreamStarted(stream, Bidirectional))
      .unwrap(),
    )
    ignore(publisher.take_notices())
    let request_id = (i * 2 + 1).to_uint64()
    ignore(
      publisher
      .receive(
        StreamData(
          stream,
          @protocol.encode_subscribe({
            request_id,
            track: publisher_track(),
            parameters: [],
          }).unwrap(),
        ),
      )
      .unwrap(),
    )
    ignore(publisher.take_notices())
    ignore(
      publisher
      .accept_subscription(@session.InboundRequest::new(request_id, stream))
      .unwrap(),
    )
    ignore(publisher.take_notices())
  }
  publisher
}

///|
test "bench session send_object 1KiB" (b : @bench.T) {
  let publisher = bench_publisher_with_subscriptions(1)
  ignore(
    publisher
    .open_object_stream(StreamId(40), bench_header())
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .receive(
      StreamOpened(Object(ObjectStreamToken(0UL)), StreamId(50)),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  let payload = Bytes::make(1024, 0x61)
  let next_object_id = Ref(0UL)
  b.bench(fn() {
    for _ in 0..<256 {
      let object_id = next_object_id.val
      next_object_id.val = object_id + 1UL
      let frame = bench_frame(object_id, payload)
      let actions = publisher.send_object(StreamId(50), frame).unwrap()
      b.keep(actions.length())
    }
  })
}

///|
test "bench session receive_subgroup 1KiB" (b : @bench.T) {
  let subscriber = subscriber_started()
  subscriber_start_stream(subscriber, 9)
  let header = bench_header()
  ignore(
    subscriber
    .receive(
      StreamData(StreamId(9), @protocol.encode_subgroup_header(header)),
    )
    .unwrap(),
  )
  let frame = bench_frame(0UL, Bytes::make(1024, 0x62))
  let frame_wire = @protocol.encode_subgroup_frame(header, None, frame).unwrap()
  b.bench(fn() {
    for _ in 0..<256 {
      ignore(subscriber.receive(StreamData(StreamId(9), frame_wire)).unwrap())
      let notices = subscriber.take_notices()
      b.keep(notices.length())
    }
  })
}

///|
test "bench session datagram fanout 8 subscriptions" (b : @bench.T) {
  let publisher = bench_publisher_with_subscriptions(8)
  let datagram = @protocol.ObjectDatagram::{
    track_alias: 1UL,
    group_id: 0UL,
    object_id: 0UL,
    publisher_priority: Some(128),
    end_of_group: false,
    properties: b"",
    status: Normal,
    payload: Bytes::make(256, 0x63),
  }
  b.bench(fn() {
    for _ in 0..<64 {
      let (tokens, actions) = publisher
        .send_object_datagram_for_track(publisher_track(), datagram)
        .unwrap()
      b.keep(tokens.length() + actions.length())
    }
  })
}

///|
test "bench session object writer write 1KiB" (b : @bench.T) {
  let publisher = bench_publisher_with_subscriptions(1)
  let (group, actions) = publisher
    .open_object_group(StreamId(40), 0UL)
    .unwrap()
  let token = match actions {
    [OpenStream(Unidirectional, Object(token))] => token
    _ => fail("expected object stream open")
  }
  ignore(
    publisher
    .receive(StreamOpened(Object(token), StreamId(50)))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  let (writer, _) = group
    .begin_object(1024UL * 1000000000UL)
    .unwrap()
  let payload = Bytes::make(1024, 0x64)
  b.bench(fn() {
    for _ in 0..<256 {
      let actions = writer.write(payload).unwrap()
      b.keep(actions.length())
    }
  })
}
