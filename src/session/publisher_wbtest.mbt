///|
fn publisher_track() -> @protocol.TrackName {
  { namespace_fields: [b"demo"], name: b"video", }
}

///|
fn publisher_header(
  group_id : UInt64,
  end_of_group : Bool,
) -> @protocol.SubgroupHeader {
  {
    track_alias: 1,
    group_id,
    subgroup_id_mode: Zero,
    publisher_priority: None,
    end_of_group,
    first_object: true,
    has_properties: false,
  }
}

///|
fn publisher_frame(
  object_id : UInt64,
  payload : Bytes,
) -> @protocol.SubgroupFrame {
  { object_id, status: Normal, properties: b"", payload, }
}

///|
fn publisher_announced(
  config~ : SessionConfig = SessionConfig::default(),
  initial_group_id~ : UInt64 = 0UL,
) -> Session raise {
  let publisher = client_session_ready(config~)
  ignore(
    publisher
    .publish_track(publisher_track(), TrackAlias(1), initial_group_id~)
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(publisher.receive(StreamOpened(Request(0), StreamId(20))).unwrap())
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(StreamData(StreamId(20), b"\x07\x00\x01\x00")),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    Publish(
      LocalPublishAcceptedNotice(
        0,
        { namespace_fields: [b"demo"], name: b"video", },
        1UL,
      ),
    ),
  ])

  publisher
}

///|
test "inbound SUBSCRIBE under an accepted PUBLISH_NAMESPACE is published" {
  let publisher = client_session_ready()
  let track_namespace = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let (namespace_request, _) = publisher
    .publish_namespace(track_namespace, [])
    .unwrap()
  ignore(
    publisher
    .receive(StreamOpened(Request(namespace_request), StreamId(20)))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  let accepted = @protocol.encode_request_ok(
    { parameters: [], properties: b"", },
    Namespace,
  ).unwrap()
  ignore(publisher.receive(StreamData(StreamId(20), accepted)).unwrap())
  ignore(publisher.take_notices())
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  ignore(
    publisher
    .receive(InboundStreamStarted(StreamId(40), Bidirectional))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe({ request_id: 1, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionRequestedNotice(InboundRequest::new(1, 40), track, []),
    ),
  ])

  assert_eq(
    publisher.accept_subscription(InboundRequest::new(1, 40)),
    Ok([SendChunk(StreamId(40), b"\x04\x00\x02\x01\x00")]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(PeerSubscriptionAcceptedNotice(InboundRequest::new(1, 40), 1)),
  ])

  let header = @protocol.SubgroupHeader::{
    track_alias: 1,
    group_id: 0UL,
    subgroup_id_mode: Zero,
    publisher_priority: None,
    end_of_group: true,
    first_object: true,
    has_properties: false,
  }
  assert_true(publisher.open_object_stream(StreamId(40), header) is Ok(_))
}

///|
fn publisher_started(
  config~ : SessionConfig = SessionConfig::default(),
  initial_group_id~ : UInt64 = 0UL,
) -> Session raise {
  let publisher = publisher_announced(config~, initial_group_id~)
  ignore(
    publisher
    .receive(InboundStreamStarted(StreamId(40), Bidirectional))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe({
          request_id: 1,
          track: publisher_track(),
          parameters: [],
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionRequestedNotice(
        InboundRequest::new(1, 40),
        publisher_track(),
        [],
      ),
    ),
  ])

  assert_eq(
    publisher.accept_subscription(InboundRequest::new(1, 40)),
    Ok([SendChunk(StreamId(40), b"\x04\x00\x02\x01\x00")]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(PeerSubscriptionAcceptedNotice(InboundRequest::new(1, 40), 1)),
  ])

  publisher
}

///|
fn publisher_open(
  publisher : Session,
  subscription_stream : Int64,
  stream : Int64,
  header : @protocol.SubgroupHeader,
) -> Bytes raise {
  let token = publisher.open_object_stream(subscription_stream, header).unwrap().0
  client_send_bytes(
    publisher.receive(StreamOpened(Object(token), StreamId(stream))).unwrap(),
  )
}

///|
fn publisher_finish(
  publisher : Session,
  stream : Int64,
  object_count : Int32,
) -> Unit raise {
  assert_eq(
    publisher.finish_object_stream(stream),
    Ok([SendFin(StreamId(stream), b"")]),
  )
  for _ in 0..<(object_count + 1) {
    assert_eq(publisher.receive(SendCompleted(StreamId(stream), Sent)), Ok([]))
    assert_eq(publisher.take_notices(), [
      Stream(StreamSendFinishedNotice(stream, Sent)),
    ])
  }
  assert_eq(publisher.receive(SendCompleted(StreamId(stream), Sent)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Stream(StreamSendFinishedNotice(stream, Sent)),
  ])

  assert_eq(publisher.receive(StreamDataCommitted(StreamId(stream))), Ok([]))
  assert_eq(publisher.take_notices(), [
    Stream(ObjectStreamSendFinishedNotice(stream)),
  ])
}

///|
fn publisher_done_message(
  publisher : Session,
  stream : Int64,
) -> @protocol.PublishDoneMessage raise {
  let actions = publisher.publish_done(stream, 3, b"").unwrap()
  let bytes = match actions {
    [SendFin(StreamId(_), bytes)] => bytes
    _ => fail("expected FIN")
  }
  match publisher.take_notices() {
    [Publish(PublishDoneNotice(_, _))] => ()
    _ => fail("expected PUBLISH_DONE notice")
  }
  match @protocol.decode_control(bytes) {
    Complete(PublishDone(message), _) => message
    _ => fail("expected encoded PUBLISH_DONE")
  }
}

///|
test "publisher encodes one header and increasing object deltas" {
  let publisher = client_session_ready()
  ignore(publisher.publish_track(publisher_track(), TrackAlias(1)).unwrap())
  ignore(publisher.take_notices())
  assert_eq(
    client_send_bytes(
      publisher.receive(StreamOpened(Request(0), StreamId(20))).unwrap(),
    ),
    b"\x1d\x00\x0f\x00\x01\x04demo\x05video\x01\x00",
  )
  let subscribe = @protocol.encode_subscribe({
    request_id: 1,
    track: publisher_track(),
    parameters: [],
  }).unwrap()
  assert_eq(subscribe, b"\x03\x00\x0e\x01\x01\x04demo\x05video\x00")
  for split = 0; split < subscribe.length(); split = split + 1 {
    let publisher = publisher_announced()
    ignore(
      publisher
      .receive(InboundStreamStarted(StreamId(40), Bidirectional))
      .unwrap(),
    )
    ignore(publisher.take_notices())
    assert_eq(
      publisher.receive(StreamData(StreamId(40), subscribe[:split].to_owned())),
      Ok([]),
    )
    assert_eq(
      publisher.receive(StreamData(StreamId(40), subscribe[split:].to_owned())),
      Ok([]),
    )
    assert_eq(publisher.take_notices(), [
      Subscribe(
        PeerSubscriptionRequestedNotice(
          InboundRequest::new(1, 40),
          publisher_track(),
          [],
        ),
      ),
    ])
  }
  let publisher = publisher_started()
  let header = publisher_header(0, true)
  assert_eq(
    publisher_open(publisher, 40, 50, header),
    @protocol.encode_subgroup_header(header),
  )
  assert_eq(
    client_send_bytes(
      publisher
      .send_object(StreamId(50), publisher_frame(0, b"payload"))
      .unwrap(),
    ),
    b"\x00\x07payload",
  )
  assert_eq(
    client_send_bytes(
      publisher
      .send_object(StreamId(50), publisher_frame(2, b"second"))
      .unwrap(),
    ),
    b"\x01\x06second",
  )
  assert_eq(
    publisher.send_object(StreamId(50), publisher_frame(2, b"duplicate")),
    Err(Track(ObjectIdNotIncreasing)),
  )
  publisher_finish(publisher, 50, 2)
  assert_eq(publisher_done_message(publisher, 40), {
    code: 3,
    stream_count: 1,
    reason: b"",
  })
}

///|
test "publisher counts empty and parallel streams per subscription" {
  let publisher = publisher_started()
  let header_a = publisher_header(1, false)
  let header_b = publisher_header(2, true)
  ignore(publisher_open(publisher, 40, 60, header_a))
  ignore(publisher_open(publisher, 40, 61, header_b))
  ignore(publisher_open(publisher, 20, 62, header_a))
  assert_eq(
    client_send_bytes(
      publisher.send_object(StreamId(60), publisher_frame(3, b"a")).unwrap(),
    ),
    b"\x03\x01a",
  )
  assert_eq(
    client_send_bytes(
      publisher.send_object(StreamId(60), publisher_frame(4, b"b")).unwrap(),
    ),
    b"\x00\x01b",
  )
  assert_eq(
    publisher.publish_done(StreamId(40), 3, b""),
    Err(Track(ObjectStreamsStillOpen)),
  )
  publisher_finish(publisher, 60, 2)
  assert_eq(publisher.receive(SendCompleted(StreamId(61), Reset)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Stream(StreamSendFinishedNotice(61, Reset)),
  ])

  publisher_finish(publisher, 62, 0)
  assert_eq(publisher_done_message(publisher, 40), {
    code: 3,
    stream_count: 2,
    reason: b"",
  })
  assert_eq(publisher_done_message(publisher, 20), {
    code: 3,
    stream_count: 1,
    reason: b"",
  })
  let no_stream_publisher = publisher_announced()
  assert_eq(publisher_done_message(no_stream_publisher, 20), {
    code: 3,
    stream_count: 0,
    reason: b"",
  })
}

///|
test "publisher validates stream alias and allows only one publish done" {
  let publisher = publisher_announced()
  let invalid_header : @protocol.SubgroupHeader = {
    ..publisher_header(0, false),
    track_alias: 2,
  }
  assert_eq(
    publisher.open_object_stream(StreamId(20), invalid_header),
    Err(Track(AliasMismatch)),
  )
  assert_eq(publisher_done_message(publisher, 20), {
    code: 3,
    stream_count: 0,
    reason: b"",
  })
  assert_eq(
    publisher.publish_done(StreamId(20), 3, b""),
    Err(SubscriptionNotAccepted),
  )
}

///|
test "publisher keeps EndOfGroup status separate from header End of Group" {
  let publisher = publisher_started()
  let header = publisher_header(1, false)
  let header_bytes = publisher_open(publisher, 40, 80, header)
  let frame = @protocol.SubgroupFrame::{
    object_id: 4,
    status: EndOfGroup,
    properties: b"",
    payload: b"",
  }
  let wire = header_bytes +
    client_send_bytes(publisher.send_object(StreamId(80), frame).unwrap())
  let subscriber = subscriber_started()
  ignore(
    subscriber
    .receive(InboundStreamStarted(StreamId(80), Unidirectional))
    .unwrap(),
  )
  ignore(subscriber.take_notices())
  assert_eq(subscriber.receive(StreamData(StreamId(80), wire)), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Object(
      ObjectReceivedNotice(
        0,
        80,
        { namespace_fields: [b"demo"], name: b"video", },
        header,
        [frame],
      ),
    ),
  ])

  publisher_finish(publisher, 80, 1)
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(80))), Ok([]))
}

///|
test "publisher rejects duplicate object stream handles without replacing writer state or counting twice" {
  let publisher = publisher_announced()
  ignore(publisher_open(publisher, 20, 50, publisher_header(1, false)))
  assert_eq(
    client_send_bytes(
      publisher.send_object(StreamId(50), publisher_frame(3, b"a")).unwrap(),
    ),
    b"\x03\x01a",
  )
  let token = publisher
    .open_object_stream(StreamId(20), publisher_header(2, false))
    .unwrap().0
  assert_eq(
    publisher.receive(StreamOpened(Object(token), StreamId(50))),
    Err(Track(UnexpectedMessage)),
  )
  assert_eq(
    client_send_bytes(
      publisher.send_object(StreamId(50), publisher_frame(4, b"b")).unwrap(),
    ),
    b"\x00\x01b",
  )
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(51))).unwrap())
  ignore(publisher.take_notices())
  publisher_finish(publisher, 50, 2)
  publisher_finish(publisher, 51, 0)
  assert_eq(publisher_done_message(publisher, 20), {
    code: 3,
    stream_count: 2,
    reason: b"",
  })
}

///|
test "Publish done waits for an Object stream opening callback" {
  let publisher = publisher_started()
  ignore(
    publisher
    .open_object_stream(StreamId(40), publisher_header(1UL, false))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.publish_done(StreamId(40), 2UL, b""),
    Err(Track(ObjectStreamsStillOpen)),
  )
}
