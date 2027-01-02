///|
test "session handshake and trailing control message survive byte fragments" {
  let session = Session::new(Client, Draft22, { options: [], }).unwrap()
  assert_eq(
    session.receive(InboundStreamStarted(StreamId(11), Unidirectional)),
    Ok([]),
  )
  let setup = @protocol.Setup::{
    options: [{ kind: 7, value: Data(b"relay"), }],
  }
  let setup_frame = @protocol.encode_setup(setup).unwrap()
  let goaway = @protocol.encode_goaway({ uri: b"tail", timeout_ms: 0UL, }).unwrap()
  let wire = setup_frame + goaway
  let mut last_actions : Array[SessionAction] = []
  for i = 0; i < wire.length(); i = i + 1 {
    last_actions = session
      .receive(StreamData(StreamId(11), wire[i:i + 1].to_owned()))
      .unwrap()
  }
  assert_eq(last_actions, [CloseConnection(0UL, b"")])
  assert_eq(session.take_notices(), [
    Control(HandshakeCompleteNotice(setup)),
    Control(
      ControlMessageReceivedNotice(GoAway({ uri: b"tail", timeout_ms: 0UL, })),
    ),
    Control(ControlGoAwayReceivedNotice(b"tail", 0UL)),
    Lifecycle(SessionEndedNotice(Local(0UL, b""))),
  ])
}

///|
test "control stream decodes a large message fragmented byte by byte" {
  let session = client_session_ready()
  let uri = Bytes::make(512, 0x75)
  let wire = @protocol.encode_goaway({ uri, timeout_ms: 7UL, }).unwrap()
  let mut last_actions : Array[SessionAction] = []
  for i = 0; i < wire.length(); i = i + 1 {
    last_actions = session
      .receive(StreamData(StreamId(11), wire[i:i + 1].to_owned()))
      .unwrap()
  }
  assert_eq(last_actions, [CloseConnection(0UL, b"")])
  assert_eq(session.take_notices(), [
    Control(ControlMessageReceivedNotice(GoAway({ uri, timeout_ms: 7UL, }))),
    Control(ControlGoAwayReceivedNotice(uri, 7UL)),
    Lifecycle(SessionEndedNotice(Local(0UL, b""))),
  ])
}

///|
test "control pending frame length resets across fragmented frames" {
  let session = client_session_ready()
  let (_, _) = session.subscribe_track(client_track(b"video")).unwrap()
  ignore(session.take_notices())
  let large_uri = Bytes::make(512, 0x75)
  let large = @protocol.encode_goaway({ uri: large_uri, timeout_ms: 7UL, }).unwrap()
  let small = @protocol.encode_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap()
  let wire = large + small
  let mut last_actions : Array[SessionAction] = []
  for i = 0; i < wire.length(); i = i + 1 {
    last_actions = session
      .receive(StreamData(StreamId(11), wire[i:i + 1].to_owned()))
      .unwrap()
  }
  assert_eq(last_actions, [CloseConnection(3UL, b"")])
  assert_eq(session.take_notices(), [
    Control(
      ControlMessageReceivedNotice(GoAway({ uri: large_uri, timeout_ms: 7UL, })),
    ),
    Control(ControlGoAwayReceivedNotice(large_uri, 7UL)),
    Control(
      ControlMessageReceivedNotice(GoAway({ uri: b"", timeout_ms: 0UL, })),
    ),
    Lifecycle(SessionEndedNotice(Local(3UL, b""))),
  ])
}

///|
test "fragmented control frame enforces the configured buffer limit at the boundary" {
  let session = configured_test_session(control_stream_buffer_limit=16UL)
  let wire = @protocol.encode_goaway({
    uri: Bytes::make(64, 0x61),
    timeout_ms: 0UL,
  }).unwrap()
  for i = 0; i < 16; i = i + 1 {
    assert_eq(
      session.receive(StreamData(StreamId(11), wire[i:i + 1].to_owned())),
      Ok([]),
    )
  }
  assert_eq(
    session.receive(StreamData(StreamId(11), wire[16:17].to_owned())),
    Ok([CloseConnection(3UL, b"")]),
  )
  assert_eq(session.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(3UL, b""))),
  ])
}

///|
test "request stream decodes many concatenated responses fragmented byte by byte" {
  let session = client_session_ready()
  let (request_id, _) = session.subscribe_track(client_track(b"video")).unwrap()
  ignore(session.take_notices())
  ignore(
    session.receive(StreamOpened(Request(request_id), StreamId(30))).unwrap(),
  )
  ignore(session.take_notices())
  let subscribe_ok = @protocol.encode_subscribe_ok({
    track_alias: 1UL,
    parameters: [],
    properties: b"",
  }).unwrap()
  let notify = @protocol.encode_publish_state_notify({ parameters: [], }).unwrap()
  let count = 64
  let wire = subscribe_ok + notify.repeat(count)
  for i = 0; i < wire.length(); i = i + 1 {
    assert_eq(
      session.receive(StreamData(StreamId(30), wire[i:i + 1].to_owned())),
      Ok([]),
    )
  }
  let notices = session.take_notices()
  assert_eq(notices.length(), count + 1)
  assert_eq(
    notices[0],
    Subscribe(LocalSubscribeEstablishedNotice(request_id, 1UL)),
  )
  for i = 1; i < notices.length(); i = i + 1 {
    assert_eq(
      notices[i],
      Publish(PublishStateNotifyReceivedNotice(request_id, { parameters: [], })),
    )
  }
}

///|
test "fetch data stream decodes large fragmented payloads within bounds" {
  let client = client_session_ready()
  let track = client_track(b"archive")
  let start = @protocol.FetchLocation::{ group: 2UL, object: 1UL, }
  let end_location = @protocol.FetchLocation::{ group: 3UL, object: 0UL, }
  let (request_id, _) = client
    .fetch_track(track, start, end_location, [])
    .unwrap()
  ignore(client.take_notices())
  ignore(
    client.receive(StreamOpened(Request(request_id), StreamId(20))).unwrap(),
  )
  ignore(client.take_notices())
  let first = @protocol.FetchObject::{
    group_id: 2UL,
    subgroup_id: Some(0UL),
    object_id: 1UL,
    publisher_priority: 0,
    datagram_forwarding: false,
    properties: b"",
    payload: Bytes::make(256, 0x41),
  }
  let second = @protocol.FetchObject::{
    group_id: 2UL,
    subgroup_id: Some(0UL),
    object_id: 2UL,
    publisher_priority: 0,
    datagram_forwarding: false,
    properties: b"",
    payload: Bytes::make(192, 0x42),
  }
  let encoder = @protocol.FetchDataEncoder::new(Ascending)
  let wire = @protocol.encode_fetch_header({
      request_id: request_id.to_uint64(),
    }) +
    encoder.encode(FetchDataObject(first)).unwrap() +
    encoder.encode(FetchDataObject(second)).unwrap()
  assert_eq(
    client.receive(InboundStreamStarted(StreamId(30), Unidirectional)),
    Ok([]),
  )
  for i = 0; i < wire.length(); i = i + 1 {
    assert_eq(
      client.receive(StreamData(StreamId(30), wire[i:i + 1].to_owned())),
      Ok([]),
    )
  }
  assert_eq(client.take_notices(), [
    Fetch(FetchObjectReceivedNotice(request_id, first)),
    Fetch(FetchObjectReceivedNotice(request_id, second)),
  ])
  assert_eq(client.receive(InboundStreamFinished(StreamId(30))), Ok([]))
}

///|
test "subgroup stream decodes fragmented properties and payloads within bounds" {
  let subscriber = subscriber_started()
  subscriber_start_stream(subscriber, 9)
  let header : @protocol.SubgroupHeader = {
    ..subscriber_header(4, true),
    has_properties: true,
  }
  let frames : Array[@protocol.SubgroupFrame] = [
    {
      object_id: 0UL,
      status: Normal,
      properties: b"\x02\x2a",
      payload: Bytes::make(300, 0x41),
    },
    { object_id: 5UL, status: EndOfGroup, properties: b"", payload: b"", },
  ]
  let wire = @protocol.encode_subgroup_stream(header, frames).unwrap()
  for i = 0; i < wire.length(); i = i + 1 {
    assert_eq(
      subscriber.receive(StreamData(StreamId(9), wire[i:i + 1].to_owned())),
      Ok([]),
    )
  }
  assert_eq(collect_frames(subscriber.take_notices()), frames)
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(9))), Ok([]))
}
