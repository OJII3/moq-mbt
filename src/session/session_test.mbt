///|
fn client_session_ready(
  config~ : @session.SessionConfig = @session.SessionConfig::default(),
) -> @session.Session raise {
  let client = @session.Session::new(Client, Draft22, { options: [], }, config~).unwrap()
  client.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  assert_eq(
    client.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=65535),
    ),
    Ok([]),
  )
  assert_eq(client.start(), Ok([OpenStream(Unidirectional, Control)]))
  assert_eq(
    client.receive(StreamOpened(Control, StreamId(10))),
    Ok([SendChunk(StreamId(10), b"\xaf\x00\x00\x00")]),
  )
  assert_eq(
    client.receive(InboundStreamStarted(StreamId(11), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    client.receive(StreamData(StreamId(11), b"\xaf\x00\x00\x00")),
    Ok([]),
  )
  assert_eq(client.take_notices(), [
    Control(HandshakeCompleteNotice({ options: [], })),
  ])

  ignore(client.receive(SendCompleted(StreamId(10), Sent)))
  ignore(client.take_notices())
  ignore(client.take_notices())
  client
}

///|
fn client_track(name : Bytes) -> @protocol.TrackName {
  { namespace_fields: [b"demo"], name, }
}

///|
fn client_subgroup_header(
  track_alias : UInt64,
  group_id : UInt64,
) -> @protocol.SubgroupHeader {
  {
    track_alias,
    group_id,
    subgroup_id_mode: Zero,
    publisher_priority: None,
    end_of_group: true,
    first_object: true,
    has_properties: false,
  }
}

///|
fn client_object(
  object_id : UInt64,
  payload : Bytes,
) -> @protocol.SubgroupFrame {
  { object_id, status: Normal, properties: b"", payload, }
}

///|
fn client_send_bytes(actions : Array[@session.SessionAction]) -> Bytes raise {
  match actions {
    [SendChunk(StreamId(_), bytes)] | [SendFin(StreamId(_), bytes)] => bytes
    _ => fail("expected one send action")
  }
}

///|
test "Session shares even request IDs across tracks and routes interleaved objects" {
  let publisher = client_session_ready()
  let subscriber = client_session_ready()
  let track_a = client_track(b"video")
  let track_b = client_track(b"audio")
  let track_c = client_track(b"captions")

  let (publish_a, open_publish_a) = publisher
    .publish_track(track_a, TrackAlias(1))
    .unwrap()
  let (publish_b, open_publish_b) = publisher
    .publish_track(track_b, TrackAlias(2))
    .unwrap()
  assert_eq(publish_a, RequestId(0UL))
  assert_eq(publish_b, RequestId(2UL))
  assert_eq(open_publish_a, [OpenStream(Bidirectional, Request(0))])
  assert_eq(open_publish_b, [OpenStream(Bidirectional, Request(2))])
  assert_eq(publisher.publish_track(track_c, TrackAlias(1)), Err(AliasInUse))
  let (mixed_request, mixed_actions) = publisher
    .subscribe_track(track_b)
    .unwrap()
  assert_eq(mixed_request, RequestId(4UL))
  assert_eq(mixed_actions, [OpenStream(Bidirectional, Request(4))])
  assert_eq(
    publisher.receive(StreamOpened(Request(2), StreamId(22))),
    Ok([
      SendChunk(
        StreamId(22),
        @protocol.encode_publish({
          request_id: 2,
          track: track_b,
          track_alias: 2,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ]),
  )
  assert_eq(
    publisher.receive(StreamOpened(Request(0), StreamId(20))),
    Ok([
      SendChunk(
        StreamId(20),
        @protocol.encode_publish({
          request_id: 0,
          track: track_a,
          track_alias: 1,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ]),
  )

  let publish_ok = @protocol.encode_request_ok({
    parameters: [],
    properties: b"",
  }).unwrap()
  assert_eq(publisher.receive(StreamData(StreamId(22), publish_ok)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Publish(LocalPublishAcceptedNotice(2, track_b, 2UL)),
  ])

  assert_eq(publisher.receive(StreamData(StreamId(20), publish_ok)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Publish(
      LocalPublishAcceptedNotice(
        0,
        { namespace_fields: [b"demo"], name: b"video", },
        1UL,
      ),
    ),
  ])

  let (subscribe_a, open_subscribe_a) = subscriber
    .subscribe_track(track_a)
    .unwrap()
  let (subscribe_b, open_subscribe_b) = subscriber
    .subscribe_track(track_b)
    .unwrap()
  assert_eq((subscribe_a, subscribe_b), (0UL, 2UL))
  assert_eq(open_subscribe_a, [OpenStream(Bidirectional, Request(0))])
  assert_eq(open_subscribe_b, [OpenStream(Bidirectional, Request(2))])
  assert_eq(
    subscriber.receive(StreamOpened(Request(2), StreamId(32))),
    Ok([
      SendChunk(
        StreamId(32),
        @protocol.encode_subscribe({
          request_id: 2,
          track: track_b,
          parameters: [],
        }).unwrap(),
      ),
    ]),
  )
  assert_eq(
    subscriber.receive(StreamOpened(Request(0), StreamId(30))),
    Ok([
      SendChunk(
        StreamId(30),
        @protocol.encode_subscribe({
          request_id: 0,
          track: track_a,
          parameters: [],
        }).unwrap(),
      ),
    ]),
  )

  let subscribe_a_from_relay = @protocol.encode_subscribe({
    request_id: 1,
    track: track_a,
    parameters: [],
  }).unwrap()
  let subscribe_b_from_relay = @protocol.encode_subscribe({
    request_id: 3,
    track: track_b,
    parameters: [],
  }).unwrap()
  assert_eq(
    publisher.receive(InboundStreamStarted(StreamId(40), Bidirectional)),
    Ok([]),
  )
  assert_eq(
    publisher.receive(StreamData(StreamId(40), subscribe_a_from_relay)),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionRequestedNotice(
        @session.InboundRequest::new(1, 40),
        track_a,
        [],
      ),
    ),
  ])

  assert_eq(
    publisher.receive(InboundStreamStarted(StreamId(42), Bidirectional)),
    Ok([]),
  )
  assert_eq(
    publisher.receive(StreamData(StreamId(42), subscribe_b_from_relay)),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionRequestedNotice(
        @session.InboundRequest::new(3, 42),
        track_b,
        [],
      ),
    ),
  ])

  assert_eq(
    publisher.accept_subscription(@session.InboundRequest::new(1, 40)),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_subscribe_ok({
          track_alias: 1,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionAcceptedNotice(@session.InboundRequest::new(1, 40), 1),
    ),
  ])

  assert_eq(
    publisher.accept_subscription(@session.InboundRequest::new(3, 42)),
    Ok([
      SendChunk(
        StreamId(42),
        @protocol.encode_subscribe_ok({
          track_alias: 2,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionAcceptedNotice(@session.InboundRequest::new(3, 42), 2),
    ),
  ])

  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(32),
        @protocol.encode_subscribe_ok({
          track_alias: 20,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscribeEstablishedNotice(2, 20)),
  ])

  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_subscribe_ok({
          track_alias: 10,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscribeEstablishedNotice(0, 10)),
  ])

  let header_a = client_subgroup_header(1, 5)
  let header_b = client_subgroup_header(2, 7)
  let subscriber_header_a = client_subgroup_header(10, 5)
  let subscriber_header_b = client_subgroup_header(20, 7)
  assert_eq(
    publisher.open_object_stream(StreamId(40), header_a),
    Ok(
      (
        ObjectStreamToken(0),
        [OpenStream(Unidirectional, Object(ObjectStreamToken(0)))],
      ),
    ),
  )
  assert_eq(
    publisher.open_object_stream(StreamId(42), header_b),
    Ok(
      (
        ObjectStreamToken(1),
        [OpenStream(Unidirectional, Object(ObjectStreamToken(1)))],
      ),
    ),
  )
  assert_eq(
    publisher.receive(StreamOpened(Object(ObjectStreamToken(0)), StreamId(50))),
    Ok([SendChunk(StreamId(50), @protocol.encode_subgroup_header(header_a))]),
  )
  assert_eq(
    publisher.receive(StreamOpened(Object(ObjectStreamToken(1)), StreamId(52))),
    Ok([SendChunk(StreamId(52), @protocol.encode_subgroup_header(header_b))]),
  )
  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(60), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(62), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(60),
        @protocol.encode_subgroup_header(subscriber_header_a),
      ),
    ),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(62),
        @protocol.encode_subgroup_header(subscriber_header_b),
      ),
    ),
    Ok([]),
  )

  let frame_a0 = client_object(0, b"a0")
  let frame_b0 = client_object(0, b"b0")
  let frame_a1 = client_object(1, b"a1")
  let frame_b1 = client_object(1, b"b1")
  let object_a0 = client_send_bytes(
    publisher.send_object(StreamId(50), frame_a0).unwrap(),
  )
  let object_b0 = client_send_bytes(
    publisher.send_object(StreamId(52), frame_b0).unwrap(),
  )
  let object_a1 = client_send_bytes(
    publisher.send_object(StreamId(50), frame_a1).unwrap(),
  )
  let object_b1 = client_send_bytes(
    publisher.send_object(StreamId(52), frame_b1).unwrap(),
  )
  assert_eq(subscriber.receive(StreamData(StreamId(60), object_a0)), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Object(
      ObjectReceivedNotice(
        0,
        60,
        { namespace_fields: [b"demo"], name: b"video", },
        subscriber_header_a,
        [frame_a0],
      ),
    ),
  ])

  assert_eq(subscriber.receive(StreamData(StreamId(62), object_b0)), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Object(
      ObjectReceivedNotice(2, 62, track_b, subscriber_header_b, [frame_b0]),
    ),
  ])

  assert_eq(subscriber.receive(StreamData(StreamId(60), object_a1)), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Object(
      ObjectReceivedNotice(
        0,
        60,
        { namespace_fields: [b"demo"], name: b"video", },
        subscriber_header_a,
        [frame_a1],
      ),
    ),
  ])

  assert_eq(subscriber.receive(StreamData(StreamId(62), object_b1)), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Object(
      ObjectReceivedNotice(2, 62, track_b, subscriber_header_b, [frame_b1]),
    ),
  ])

  assert_eq(
    publisher.finish_object_stream(StreamId(50)),
    Ok([SendFin(StreamId(50), b"")]),
  )
  assert_eq(
    publisher.finish_object_stream(StreamId(52)),
    Ok([SendFin(StreamId(52), b"")]),
  )
  for _ in 0..<3 {
    assert_eq(publisher.receive(SendCompleted(StreamId(50), Sent)), Ok([]))
    assert_eq(publisher.take_notices(), [
      Stream(StreamSendFinishedNotice(50, Sent)),
    ])

    assert_eq(publisher.receive(SendCompleted(StreamId(52), Sent)), Ok([]))
    assert_eq(publisher.take_notices(), [
      Stream(StreamSendFinishedNotice(52, Sent)),
    ])
  }
  assert_eq(publisher.receive(SendCompleted(StreamId(50), Sent)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Stream(StreamSendFinishedNotice(50, Sent)),
  ])

  assert_eq(publisher.receive(StreamDataCommitted(StreamId(50))), Ok([]))
  assert_eq(publisher.take_notices(), [
    Stream(ObjectStreamSendFinishedNotice(50)),
  ])

  assert_eq(publisher.receive(SendCompleted(StreamId(52), Sent)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Stream(StreamSendFinishedNotice(52, Sent)),
  ])

  assert_eq(publisher.receive(StreamDataCommitted(StreamId(52))), Ok([]))
  assert_eq(publisher.take_notices(), [
    Stream(ObjectStreamSendFinishedNotice(52)),
  ])

  assert_eq(
    publisher.publish_done(StreamId(40), 3, b""),
    Ok([
      SendFin(
        StreamId(40),
        @protocol.encode_publish_done({ code: 3, stream_count: 1, reason: b"", }).unwrap(),
      ),
    ]),
  )
  assert_eq(publisher.take_notices(), [
    Publish(PublishDoneNotice(1, { code: 3, stream_count: 1, reason: b"", })),
  ])

  assert_eq(
    publisher.publish_done(StreamId(42), 3, b""),
    Ok([
      SendFin(
        StreamId(42),
        @protocol.encode_publish_done({ code: 3, stream_count: 1, reason: b"", }).unwrap(),
      ),
    ]),
  )
  assert_eq(publisher.take_notices(), [
    Publish(PublishDoneNotice(3, { code: 3, stream_count: 1, reason: b"", })),
  ])

  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(32),
        @protocol.encode_publish_done({ code: 3, stream_count: 1, reason: b"", }).unwrap(),
      ),
    ),
    Ok([SendFin(StreamId(32), b"")]),
  )
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_publish_done({ code: 3, stream_count: 1, reason: b"", }).unwrap(),
      ),
    ),
    Ok([SendFin(StreamId(30), b"")]),
  )
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(60))), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Object(GroupFinishedNotice(0, 5)),
    Object(ObjectStreamFinishedNotice(0, 60)),
    Publish(PublishDoneNotice(0, { code: 3, stream_count: 1, reason: b"", })),
  ])

  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(62))), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Object(GroupFinishedNotice(2, 7)),
    Object(ObjectStreamFinishedNotice(2, 62)),
    Publish(PublishDoneNotice(2, { code: 3, stream_count: 1, reason: b"", })),
  ])
}

///|
test "Session preserves SETUP trailing control bytes" {
  let client = @session.Session::new(Client, Draft22, { options: [], }).unwrap()
  assert_eq(
    client.receive(InboundStreamStarted(StreamId(11), Unidirectional)),
    Ok([]),
  )
  assert_eq(client.receive(StreamData(StreamId(11), b"\xaf\x00")), Ok([]))
  assert_eq(
    client.receive(
      StreamData(StreamId(11), b"\x00\x00" + b"\x10\x00\x02\x00\x00"),
    ),
    Ok([CloseConnection(0UL, b"")]),
  )
  assert_eq(client.take_notices(), [
    Control(HandshakeCompleteNotice({ options: [], })),
    Control(ControlMessageReceivedNotice(GoAway({ uri: b"", timeout_ms: 0, }))),
    Control(ControlGoAwayReceivedNotice(b"", 0UL)),
    Lifecycle(SessionEndedNotice(Local(0UL, b""))),
  ])
}

///|
test "peer request ID parity and duplicate violations close the session" {
  let track = publisher_track()
  let invalid = publisher_announced()
  assert_eq(
    invalid.receive(InboundStreamStarted(StreamId(40), Bidirectional)),
    Ok([]),
  )
  assert_eq(
    invalid.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe({ request_id: 2, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([CloseConnection(4, b"")]),
  )
  assert_eq(invalid.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(4, b""))),
  ])

  assert_eq(invalid.receive(StreamData(StreamId(40), b"")), Ok([]))
  assert_eq(invalid.state(), Closed)

  let duplicate = publisher_announced()
  assert_eq(
    duplicate.receive(InboundStreamStarted(StreamId(40), Bidirectional)),
    Ok([]),
  )
  let first = @protocol.encode_subscribe({
    request_id: 1,
    track,
    parameters: [],
  }).unwrap()
  assert_eq(duplicate.receive(StreamData(StreamId(40), first)), Ok([]))
  assert_eq(duplicate.take_notices(), [
    Subscribe(
      PeerSubscriptionRequestedNotice(
        @session.InboundRequest::new(1, 40),
        track,
        [],
      ),
    ),
  ])

  assert_eq(
    duplicate.receive(InboundStreamStarted(StreamId(41), Bidirectional)),
    Ok([]),
  )
  assert_eq(
    duplicate.receive(StreamData(StreamId(41), first)),
    Ok([CloseConnection(4, b"")]),
  )
  assert_eq(duplicate.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(4, b""))),
  ])

  assert_eq(duplicate.receive(StreamData(StreamId(41), b"")), Ok([]))
  assert_eq(duplicate.state(), Closed)
}

///|
test "duplicate inbound stream starts close the session" {
  let client = client_session_ready()
  assert_eq(
    client.receive(InboundStreamStarted(StreamId(40), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    client.receive(InboundStreamStarted(StreamId(40), Unidirectional)),
    Ok([CloseConnection(3UL, b"")]),
  )
  assert_eq(client.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(3UL, b""))),
  ])

  assert_eq(client.state(), Closed)
}

///|
test "peer request ID parity accepts distinct odd IDs" {
  let publisher = publisher_announced()
  let track = publisher_track()
  for (stream, request_id) in [(40L, 1UL), (41L, 3UL)] {
    assert_eq(
      publisher.receive(InboundStreamStarted(StreamId(stream), Bidirectional)),
      Ok([]),
    )
    assert_eq(
      publisher.receive(
        StreamData(
          StreamId(stream),
          @protocol.encode_subscribe({ request_id, track, parameters: [], }).unwrap(),
        ),
      ),
      Ok([]),
    )
    assert_eq(publisher.take_notices(), [
      Subscribe(
        PeerSubscriptionRequestedNotice(
          @session.InboundRequest::new(request_id, stream),
          track,
          [],
        ),
      ),
    ])
  }
  assert_eq(
    publisher.accept_subscription(@session.InboundRequest::new(1, 40)),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_subscribe_ok({
          track_alias: 1,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionAcceptedNotice(@session.InboundRequest::new(1, 40), 1),
    ),
  ])

  assert_eq(
    publisher.accept_subscription(@session.InboundRequest::new(3, 41)),
    Ok([
      SendChunk(
        StreamId(41),
        @protocol.encode_subscribe_ok({
          track_alias: 1,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionAcceptedNotice(@session.InboundRequest::new(3, 41), 1),
    ),
  ])
}

///|
test "Session sends Objects and PUBLISH_DONE on a local PUBLISH stream" {
  let publisher = client_session_ready()
  let track = client_track(b"video")
  let (request_id, _) = publisher.publish_track(track, TrackAlias(1)).unwrap()
  assert_eq(request_id, RequestId(0UL))
  assert_eq(
    publisher.receive(StreamOpened(Request(0), StreamId(20))),
    Ok([
      SendChunk(
        StreamId(20),
        @protocol.encode_publish({
          request_id: 0,
          track,
          track_alias: 1,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ]),
  )
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_request_ok({ parameters: [], properties: b"", }).unwrap(),
      ),
    ),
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

  let header = client_subgroup_header(1, 7)
  assert_eq(
    publisher.open_object_stream(StreamId(20), header),
    Ok(
      (
        ObjectStreamToken(0),
        [OpenStream(Unidirectional, Object(ObjectStreamToken(0)))],
      ),
    ),
  )
  assert_eq(
    publisher.receive(StreamOpened(Object(ObjectStreamToken(0)), StreamId(22))),
    Ok([SendChunk(StreamId(22), @protocol.encode_subgroup_header(header))]),
  )
  assert_true(
    match publisher.send_object(StreamId(22), client_object(0, b"payload")) {
      Ok([SendChunk(StreamId(22), bytes)]) => !bytes.is_empty()
      _ => false
    },
  )
  assert_eq(
    publisher.finish_object_stream(StreamId(22)),
    Ok([SendFin(StreamId(22), b"")]),
  )
  assert_eq(publisher.receive(SendCompleted(StreamId(22), Sent)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Stream(StreamSendFinishedNotice(22, Sent)),
  ])

  assert_eq(publisher.receive(SendCompleted(StreamId(22), Sent)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Stream(StreamSendFinishedNotice(22, Sent)),
  ])

  assert_eq(publisher.receive(SendCompleted(StreamId(22), Sent)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Stream(StreamSendFinishedNotice(22, Sent)),
  ])

  assert_eq(publisher.receive(StreamDataCommitted(StreamId(22))), Ok([]))
  assert_eq(publisher.take_notices(), [
    Stream(ObjectStreamSendFinishedNotice(22)),
  ])

  assert_eq(
    publisher.publish_done(StreamId(20), 3, b""),
    Ok([
      SendFin(
        StreamId(20),
        @protocol.encode_publish_done({ code: 3, stream_count: 1, reason: b"", }).unwrap(),
      ),
    ]),
  )
  assert_eq(publisher.take_notices(), [
    Publish(PublishDoneNotice(0, { code: 3, stream_count: 1, reason: b"", })),
  ])
}

///|
test "Session ends inbound subscriptions when request streams terminate" {
  let publisher = client_session_ready()
  let track = client_track(b"video")
  let (publish_id, _) = publisher.publish_track(track, TrackAlias(1)).unwrap()
  assert_eq(publish_id, RequestId(0UL))
  assert_eq(
    publisher.receive(StreamOpened(Request(0), StreamId(20))),
    Ok([
      SendChunk(
        StreamId(20),
        @protocol.encode_publish({
          request_id: 0,
          track,
          track_alias: 1,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ]),
  )
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_request_ok({ parameters: [], properties: b"", }).unwrap(),
      ),
    ),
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

  assert_eq(
    publisher.receive(InboundStreamStarted(StreamId(40), Bidirectional)),
    Ok([]),
  )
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
      PeerSubscriptionRequestedNotice(
        @session.InboundRequest::new(1, 40),
        track,
        [],
      ),
    ),
  ])

  assert_eq(
    publisher.accept_subscription(@session.InboundRequest::new(1, 40)),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_subscribe_ok({
          track_alias: 1,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionAcceptedNotice(@session.InboundRequest::new(1, 40), 1),
    ),
  ])

  let header = client_subgroup_header(1, 7)
  assert_eq(
    publisher.open_object_stream(StreamId(40), header),
    Ok(
      (
        ObjectStreamToken(0),
        [OpenStream(Unidirectional, Object(ObjectStreamToken(0)))],
      ),
    ),
  )
  assert_eq(
    publisher.receive(StreamOpened(Object(ObjectStreamToken(0)), StreamId(50))),
    Ok([SendChunk(StreamId(50), @protocol.encode_subgroup_header(header))]),
  )
  assert_eq(
    publisher.receive(StreamReset(StreamId(40), 9UL)),
    Ok([AbortSend(StreamId(40), 9UL), AbortSend(StreamId(50), 9UL)]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionEndedNotice(@session.InboundRequest::new(1, 40), {
        namespace_fields: [b"demo"],
        name: b"video",
      }),
    ),
  ])

  assert_eq(
    publisher.open_object_stream(StreamId(40), header),
    Err(SubscriptionNotAccepted),
  )
  assert_eq(
    publisher.send_object(StreamId(50), client_object(0, b"late")),
    Err(UnknownStream),
  )

  assert_eq(
    publisher.receive(InboundStreamStarted(StreamId(42), Bidirectional)),
    Ok([]),
  )
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(42),
        @protocol.encode_subscribe({ request_id: 3, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionRequestedNotice(
        @session.InboundRequest::new(3, 42),
        track,
        [],
      ),
    ),
  ])

  assert_eq(
    publisher.accept_subscription(@session.InboundRequest::new(3, 42)),
    Ok([
      SendChunk(
        StreamId(42),
        @protocol.encode_subscribe_ok({
          track_alias: 1,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionAcceptedNotice(@session.InboundRequest::new(3, 42), 1),
    ),
  ])

  assert_eq(
    publisher.open_object_stream(StreamId(42), header),
    Ok(
      (
        ObjectStreamToken(1),
        [OpenStream(Unidirectional, Object(ObjectStreamToken(1)))],
      ),
    ),
  )
  assert_eq(
    publisher.receive(SendStopped(StreamId(42), 5UL)),
    Ok([AbortSend(StreamId(42), 5UL), StopReceiving(StreamId(42), 5UL)]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionEndedNotice(@session.InboundRequest::new(3, 42), {
        namespace_fields: [b"demo"],
        name: b"video",
      }),
    ),
  ])

  assert_eq(
    publisher.receive(StreamOpened(Object(ObjectStreamToken(1)), StreamId(52))),
    Ok([AbortSend(StreamId(52), 5UL)]),
  )
}

///|
test "Session stops incoming object streams when a subscription request ends" {
  let subscriber = client_session_ready()
  let track = client_track(b"video")
  let (request_id, _) = subscriber.subscribe_track(track).unwrap()
  assert_eq(request_id, RequestId(0UL))
  assert_eq(
    subscriber.receive(StreamOpened(Request(0), StreamId(30))),
    Ok([
      SendChunk(
        StreamId(30),
        @protocol.encode_subscribe({ request_id: 0, track, parameters: [], }).unwrap(),
      ),
    ]),
  )
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_subscribe_ok({
          track_alias: 10,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscribeEstablishedNotice(0, 10)),
  ])

  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(60), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(62), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(60),
        @protocol.encode_subgroup_header(client_subgroup_header(10, 7)),
      ),
    ),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(StreamReset(StreamId(30), 1UL)),
    Ok([AbortSend(StreamId(30), 1UL), StopReceiving(StreamId(60), 1UL)]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(
      LocalSubscriptionEndedNotice(0, 30, {
        namespace_fields: [b"demo"],
        name: b"video",
      }),
    ),
  ])

  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(62),
        @protocol.encode_subgroup_header(client_subgroup_header(10, 8)),
      ),
    ),
    Ok([StopReceiving(StreamId(62), 1UL)]),
  )
  assert_eq(subscriber.receive(StreamData(StreamId(60), b"ignored")), Ok([]))
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(60))), Ok([]))
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(62))), Ok([]))
}

///|
test "Session releases a completed subscription alias" {
  let subscriber = client_session_ready()
  let first_track = client_track(b"first")
  let second_track = client_track(b"second")
  assert_eq(subscriber.subscribe_track(first_track).unwrap().0, 0UL)
  assert_eq(
    subscriber.receive(StreamOpened(Request(0), StreamId(30))),
    Ok([
      SendChunk(
        StreamId(30),
        @protocol.encode_subscribe({
          request_id: 0,
          track: first_track,
          parameters: [],
        }).unwrap(),
      ),
    ]),
  )
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_subscribe_ok({
          track_alias: 10,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscribeEstablishedNotice(0, 10)),
  ])

  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_publish_done({ code: 0, stream_count: 0, reason: b"", }).unwrap(),
      ),
    ),
    Ok([SendFin(StreamId(30), b"")]),
  )
  assert_eq(subscriber.take_notices(), [
    Publish(PublishDoneNotice(0, { code: 0, stream_count: 0, reason: b"", })),
  ])

  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(30))), Ok([]))

  assert_eq(subscriber.subscribe_track(second_track).unwrap().0, 2UL)
  assert_eq(
    subscriber.receive(StreamOpened(Request(2), StreamId(32))),
    Ok([
      SendChunk(
        StreamId(32),
        @protocol.encode_subscribe({
          request_id: 2,
          track: second_track,
          parameters: [],
        }).unwrap(),
      ),
    ]),
  )
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(32),
        @protocol.encode_subscribe_ok({
          track_alias: 10,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscribeEstablishedNotice(2, 10)),
  ])
}

///|
test "Session ends local PUBLISH subscriptions on STOP_SENDING" {
  let publisher = client_session_ready()
  let track = client_track(b"video")
  assert_eq(publisher.publish_track(track, TrackAlias(1)).unwrap().0, 0UL)
  assert_eq(
    publisher.receive(StreamOpened(Request(0), StreamId(20))),
    Ok([
      SendChunk(
        StreamId(20),
        @protocol.encode_publish({
          request_id: 0,
          track,
          track_alias: 1,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ]),
  )
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_request_ok({ parameters: [], properties: b"", }).unwrap(),
      ),
    ),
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

  let header = client_subgroup_header(1, 7)
  assert_eq(
    publisher.open_object_stream(StreamId(20), header),
    Ok(
      (
        ObjectStreamToken(0),
        [OpenStream(Unidirectional, Object(ObjectStreamToken(0)))],
      ),
    ),
  )
  assert_eq(
    publisher.receive(StreamOpened(Object(ObjectStreamToken(0)), StreamId(50))),
    Ok([SendChunk(StreamId(50), @protocol.encode_subgroup_header(header))]),
  )
  assert_eq(
    publisher.receive(SendStopped(StreamId(20), 4UL)),
    Ok([
      AbortSend(StreamId(20), 4UL),
      StopReceiving(StreamId(20), 4UL),
      AbortSend(StreamId(50), 4UL),
    ]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      LocalSubscriptionEndedNotice(0, 20, {
        namespace_fields: [b"demo"],
        name: b"video",
      }),
    ),
  ])

  assert_eq(
    publisher.open_object_stream(StreamId(20), header),
    Err(SubscriptionNotAccepted),
  )
  assert_eq(
    publisher.send_object(StreamId(50), client_object(0, b"late")),
    Err(UnknownStream),
  )
}

///|
test "dropping the control stream ends the session locally" {
  let client = client_session_ready()
  let actions = client
    .receive(StreamDropped(StreamId(11), EventQueueCount))
    .unwrap()
  assert_true(actions.contains(CloseConnection(3, b"")))
  assert_true(
    client.take_notices().contains(Lifecycle(SessionEndedNotice(Local(3, b"")))),
  )
  assert_eq(client.state(), Closed)
}

///|
test "multiple subscriptions to the same track may share a track alias" {
  let subscriber = client_session_ready()
  let track = client_track(b"shared")
  let (first, _) = subscriber.subscribe_track(track).unwrap()
  let (second, _) = subscriber.subscribe_track(track).unwrap()
  ignore(subscriber.receive(StreamOpened(Request(first), StreamId(20))))
  ignore(subscriber.receive(StreamOpened(Request(second), StreamId(22))))
  ignore(subscriber.take_notices())
  let ok = @protocol.encode_subscribe_ok({
    track_alias: 1UL,
    parameters: [],
    properties: b"",
  }).unwrap()
  assert_eq(subscriber.receive(StreamData(StreamId(20), ok)), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscribeEstablishedNotice(first, 1UL)),
  ])
  assert_eq(subscriber.receive(StreamData(StreamId(22), ok)), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscribeEstablishedNotice(second, 1UL)),
  ])

  let header = client_subgroup_header(1UL, 0UL)
  let wire = @protocol.encode_subgroup_stream(header, [
    client_object(0UL, b"first"),
  ]).unwrap()
  ignore(subscriber.receive(InboundStreamStarted(StreamId(30), Unidirectional)))
  ignore(subscriber.take_notices())
  assert_eq(subscriber.receive(StreamData(StreamId(30), wire)), Ok([]))
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(30))), Ok([]))
  let first_notices = subscriber.take_notices()
  let mut first_request_id : UInt64? = None
  for notice in first_notices {
    match notice {
      Object(ObjectReceivedNotice(id, _, _, _, frames)) =>
        if frames.length() == 1 && frames[0].payload == b"first" {
          first_request_id = Some(id.to_uint64())
        }
      _ => ()
    }
  }
  let first_request_id = first_request_id.unwrap()
  assert_true(
    first_request_id == first.to_uint64() ||
    first_request_id == second.to_uint64(),
  )

  let header = client_subgroup_header(1UL, 1UL)
  let wire = @protocol.encode_subgroup_stream(header, [
    client_object(0UL, b"second"),
  ]).unwrap()
  ignore(subscriber.receive(InboundStreamStarted(StreamId(32), Unidirectional)))
  ignore(subscriber.take_notices())
  assert_eq(subscriber.receive(StreamData(StreamId(32), wire)), Ok([]))
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(32))), Ok([]))
  let second_request_id = subscriber
    .take_notices()
    .filter_map(fn(notice) {
      match notice {
        Object(ObjectReceivedNotice(id, _, _, _, frames)) =>
          if frames.length() == 1 && frames[0].payload == b"second" {
            Some(id.to_uint64())
          } else {
            None
          }
        _ => None
      }
    })[0]
  assert_true(second_request_id != first_request_id)
  assert_true(
    second_request_id == first.to_uint64() ||
    second_request_id == second.to_uint64(),
  )
}
