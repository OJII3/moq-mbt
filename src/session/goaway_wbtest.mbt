///|
fn client_goaway_control(
  _request_id : UInt64,
  timeout_ms : UInt64,
  uri : Bytes,
) -> Bytes {
  @protocol.encode_goaway({ uri, timeout_ms, }).unwrap()
}

///|
test "client control GOAWAY sends an empty URI and rejects late peer requests" {
  let publisher = client_session_ready()
  let track = client_track(b"video")
  let (publish_id, _) = publisher.publish_track(track, TrackAlias(1)).unwrap()
  assert_eq(
    publisher.receive(StreamOpened(Request(publish_id), StreamId(20))),
    Ok([
      SendChunk(
        StreamId(20),
        @protocol.encode_publish({
          request_id: publish_id.to_uint64(),
          track,
          track_alias: 1UL,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ]),
  )
  assert_eq(publisher.receive(SendCompleted(StreamId(20), Sent)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Stream(StreamSendFinishedNotice(20, Sent)),
  ])

  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_request_ok(
          { parameters: [], properties: b"", },
          Publish,
        ).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    Publish(
      LocalPublishAcceptedNotice(
        publish_id,
        { namespace_fields: [b"demo"], name: b"video", },
        1UL,
      ),
    ),
  ])

  assert_eq(
    publisher.receive(InboundStreamStarted(StreamId(30), Bidirectional)),
    Ok([]),
  )
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_subscribe({ request_id: 1UL, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionRequestedNotice(InboundRequest::new(1UL, 30), track, []),
    ),
  ])

  assert_eq(
    publisher.accept_subscription(InboundRequest::new(1UL, 30)),
    Ok([
      SendChunk(
        StreamId(30),
        @protocol.encode_subscribe_ok({
          track_alias: 1UL,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(PeerSubscriptionAcceptedNotice(InboundRequest::new(1UL, 30), 1UL)),
  ])

  assert_eq(publisher.receive(SendCompleted(StreamId(30), Sent)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Stream(StreamSendFinishedNotice(30, Sent)),
  ])

  assert_eq(
    publisher.send_goaway({ uri: b"", timeout_ms: 0UL, }),
    Ok([SendChunk(StreamId(10), client_goaway_control(3UL, 0UL, b""))]),
  )
  assert_eq(publisher.state(), Draining)

  assert_eq(
    publisher.receive(InboundStreamStarted(StreamId(31), Bidirectional)),
    Ok([]),
  )
  let going_away = @protocol.RequestErrorMessage::{
    code: 6UL,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(31),
        @protocol.encode_subscribe({ request_id: 3UL, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([
      SendFin(StreamId(31), @protocol.encode_request_error(going_away).unwrap()),
    ]),
  )
  assert_eq(publisher.receive(SendCompleted(StreamId(31), Sent)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Subscribe(PeerSubscriptionRejectedNotice(InboundRequest::new(3UL, 31))),
    Stream(StreamSendFinishedNotice(31, Sent)),
  ])

  let done = @protocol.PublishDoneMessage::{
    code: 3UL,
    stream_count: 0UL,
    reason: b"",
  }
  assert_eq(
    publisher.publish_done(StreamId(30), 3UL, b""),
    Ok([SendFin(StreamId(30), @protocol.encode_publish_done(done).unwrap())]),
  )
  assert_eq(publisher.take_notices(), [Publish(PublishDoneNotice(1UL, done))])

  assert_eq(publisher.state(), Draining)
  assert_eq(
    publisher.cancel_request(publish_id),
    Ok([AbortSend(StreamId(20), 1UL), StopReceiving(StreamId(20), 1UL)]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      LocalSubscriptionEndedNotice(publish_id, 20, {
        namespace_fields: [b"demo"],
        name: b"video",
      }),
    ),
  ])

  assert_eq(publisher.receive(SendCompleted(StreamId(30), Sent)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Stream(StreamSendFinishedNotice(30, Sent)),
  ])

  assert_eq(publisher.state(), Draining)
  assert_eq(
    publisher.receive(SendCompleted(StreamId(10), Sent)),
    Ok([CloseConnection(0UL, b"")]),
  )
  assert_eq(publisher.take_notices(), [
    Stream(StreamSendFinishedNotice(10, Sent)),
    Lifecycle(SessionEndedNotice(Local(0UL, b""))),
  ])

  assert_eq(publisher.state(), Closed)
}

///|
test "peer REQUEST_UPDATE after control GOAWAY is rejected and ends that subscription" {
  let publisher = client_session_ready()
  let track = client_track(b"video")
  let (publish_id, _) = publisher.publish_track(track, TrackAlias(1UL)).unwrap()
  assert_eq(
    publisher.receive(StreamOpened(Request(publish_id), StreamId(20))),
    Ok([
      SendChunk(
        StreamId(20),
        @protocol.encode_publish({
          request_id: publish_id.to_uint64(),
          track,
          track_alias: 1UL,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ]),
  )
  ignore(publisher.receive(SendCompleted(StreamId(20), Sent)))
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_request_ok(
          { parameters: [], properties: b"", },
          Publish,
        ).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    Publish(
      LocalPublishAcceptedNotice(
        publish_id,
        { namespace_fields: [b"demo"], name: b"video", },
        1UL,
      ),
    ),
  ])

  assert_eq(
    publisher.receive(InboundStreamStarted(StreamId(30), Bidirectional)),
    Ok([]),
  )
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_subscribe({ request_id: 1UL, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionRequestedNotice(InboundRequest::new(1UL, 30), track, []),
    ),
  ])

  ignore(publisher.accept_subscription(InboundRequest::new(1UL, 30)).unwrap())
  ignore(publisher.take_notices())
  ignore(publisher.receive(SendCompleted(StreamId(30), Sent)))
  ignore(publisher.take_notices())
  assert_eq(
    publisher.send_goaway({ uri: b"", timeout_ms: 0UL, }),
    Ok([SendChunk(StreamId(10), client_goaway_control(3UL, 0UL, b""))]),
  )
  let error = @protocol.RequestErrorMessage::{
    code: 6UL,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  let done = @protocol.PublishDoneMessage::{
    code: 8UL,
    stream_count: 0UL,
    reason: b"",
  }
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_request_update(
          { request_id: 3UL, parameters: [], },
          RequestStream,
        ).unwrap(),
      ),
    ),
    Ok([
      SendChunk(StreamId(30), @protocol.encode_request_error(error).unwrap()),
      SendFin(StreamId(30), @protocol.encode_publish_done(done).unwrap()),
    ]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionUpdateRejectedNotice(
        InboundRequestUpdate::new(1UL, 3UL, 30),
        error,
      ),
    ),
    Publish(PublishDoneNotice(1UL, done)),
  ])

  assert_eq(
    publisher.cancel_request(publish_id),
    Ok([AbortSend(StreamId(20), 1UL), StopReceiving(StreamId(20), 1UL)]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      LocalSubscriptionEndedNotice(publish_id, 20, {
        namespace_fields: [b"demo"],
        name: b"video",
      }),
    ),
  ])

  assert_eq(publisher.receive(SendCompleted(StreamId(30), Sent)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Stream(StreamSendFinishedNotice(30, Sent)),
  ])

  assert_eq(publisher.state(), Draining)
  assert_eq(publisher.receive(SendCompleted(StreamId(30), Sent)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Stream(StreamSendFinishedNotice(30, Sent)),
  ])

  assert_eq(
    publisher.receive(SendCompleted(StreamId(10), Sent)),
    Ok([CloseConnection(0UL, b"")]),
  )
  assert_eq(publisher.take_notices(), [
    Stream(StreamSendFinishedNotice(10, Sent)),
    Lifecycle(SessionEndedNotice(Local(0UL, b""))),
  ])
}

///|
test "received control GOAWAY blocks new requests and leaves in-flight ones alone" {
  let subscriber = client_session_ready()
  let track = client_track(b"video")
  let (before, _) = subscriber.subscribe_track(track).unwrap()
  let (at_boundary, _) = subscriber
    .subscribe_track(client_track(b"audio"))
    .unwrap()
  assert_eq((before, at_boundary), (0UL, 2UL))
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(11), client_goaway_control(2UL, 0UL, b"moqt://next")),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Control(
      ControlMessageReceivedNotice(
        GoAway({ uri: b"moqt://next", timeout_ms: 0UL, }),
      ),
    ),
    Control(ControlGoAwayReceivedNotice(b"moqt://next", 0UL)),
  ])

  assert_eq(subscriber.state(), Draining)
  assert_eq(
    subscriber.subscribe_track(client_track(b"captions")),
    Err(SessionDraining),
  )
  assert_eq(
    subscriber.publish_track(client_track(b"camera"), TrackAlias(9UL)),
    Err(SessionDraining),
  )
  assert_eq(
    subscriber.receive(StreamOpened(Request(at_boundary), StreamId(32))),
    Ok([
      SendChunk(
        StreamId(32),
        @protocol.encode_subscribe({
          request_id: at_boundary.to_uint64(),
          track: client_track(b"audio"),
          parameters: [],
        }).unwrap(),
      ),
    ]),
  )
  assert_eq(subscriber.state(), Draining)
}

///|
test "duplicate control GOAWAY closes the session" {
  let duplicate = client_session_ready()
  let (_, _) = duplicate.subscribe_track(client_track(b"video")).unwrap()
  let goaway = client_goaway_control(2UL, 0UL, b"")
  assert_eq(duplicate.receive(StreamData(StreamId(11), goaway)), Ok([]))
  assert_eq(duplicate.take_notices(), [
    Control(
      ControlMessageReceivedNotice(GoAway({ uri: b"", timeout_ms: 0UL, })),
    ),
    Control(ControlGoAwayReceivedNotice(b"", 0UL)),
  ])

  assert_eq(
    duplicate.receive(StreamData(StreamId(11), goaway)),
    Ok([CloseConnection(3UL, b"")]),
  )
  assert_eq(duplicate.take_notices(), [
    Control(
      ControlMessageReceivedNotice(GoAway({ uri: b"", timeout_ms: 0UL, })),
    ),
    Lifecycle(SessionEndedNotice(Local(3UL, b""))),
  ])
}

///|
test "request GOAWAY is scoped to its stream and resets after its deadline" {
  let subscriber = client_session_ready()
  let (request_id, _) = subscriber
    .subscribe_track(client_track(b"video"))
    .unwrap()
  assert_eq(
    subscriber.receive(StreamOpened(Request(request_id), StreamId(20))),
    Ok([
      SendChunk(
        StreamId(20),
        @protocol.encode_subscribe({
          request_id: request_id.to_uint64(),
          track: client_track(b"video"),
          parameters: [],
        }).unwrap(),
      ),
    ]),
  )
  assert_eq(subscriber.receive(SendCompleted(StreamId(20), Sent)), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Stream(StreamSendFinishedNotice(20, Sent)),
  ])

  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_subscribe_ok({
          track_alias: 1UL,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscribeEstablishedNotice(request_id, 1UL)),
  ])

  assert_eq(subscriber.receive(Clock(100UL)), Ok([]))
  let request_goaway = @protocol.GoAwayMessage::{
    uri: b"moqt://next",
    timeout_ms: 10UL,
  }
  let request_goaway_wire = @protocol.encode_goaway(request_goaway).unwrap()
  assert_eq(
    subscriber.receive(StreamData(StreamId(20), request_goaway_wire)),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Lifecycle(RequestGoAwayReceivedNotice(request_id, 20, b"moqt://next", 10UL)),
  ])

  assert_eq(subscriber.state(), Active)
  assert_eq(subscriber.receive(Clock(109UL)), Ok([]))
  assert_eq(
    subscriber.receive(Clock(110UL)),
    Ok([AbortSend(StreamId(20), 4UL), StopReceiving(StreamId(20), 4UL)]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(
      LocalSubscriptionEndedNotice(request_id, 20, {
        namespace_fields: [b"demo"],
        name: b"video",
      }),
    ),
  ])

  assert_eq(subscriber.state(), Active)
}

///|
test "request GOAWAY timeout zero does not reset and duplicate GOAWAY is a violation" {
  let subscriber = client_session_ready()
  let (request_id, _) = subscriber
    .subscribe_track(client_track(b"video"))
    .unwrap()
  assert_eq(
    subscriber.receive(StreamOpened(Request(request_id), StreamId(20))),
    Ok([
      SendChunk(
        StreamId(20),
        @protocol.encode_subscribe({
          request_id: request_id.to_uint64(),
          track: client_track(b"video"),
          parameters: [],
        }).unwrap(),
      ),
    ]),
  )
  let goaway = @protocol.encode_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap()
  assert_eq(subscriber.receive(StreamData(StreamId(20), goaway)), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Lifecycle(RequestGoAwayReceivedNotice(request_id, 20, b"", 0UL)),
  ])

  assert_eq(subscriber.receive(Clock(100000UL)), Ok([]))
  assert_eq(subscriber.state(), Active)
  assert_eq(
    subscriber.receive(StreamData(StreamId(20), goaway)),
    Ok([CloseConnection(3UL, b"")]),
  )
  assert_eq(subscriber.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(3UL, b""))),
  ])
}

///|
test "duplicate request GOAWAY with trailing bytes closes without parsing further" {
  let subscriber = client_session_ready()
  let (request_id, _) = subscriber
    .subscribe_track(client_track(b"video"))
    .unwrap()
  ignore(subscriber.receive(StreamOpened(Request(request_id), StreamId(20))))
  ignore(subscriber.take_notices())
  let goaway = @protocol.encode_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap()
  let subscribe_ok = @protocol.encode_subscribe_ok({
    track_alias: 1UL,
    parameters: [],
    properties: b"",
  }).unwrap()
  assert_eq(
    subscriber.receive(StreamData(StreamId(20), goaway + goaway + subscribe_ok)),
    Ok([CloseConnection(3UL, b"")]),
  )
  assert_eq(subscriber.take_notices(), [
    Lifecycle(RequestGoAwayReceivedNotice(request_id, 20, b"", 0UL)),
    Lifecycle(SessionEndedNotice(Local(3UL, b""))),
  ])
  assert_eq(subscriber.state(), Closed)
}

///|
test "peer request bytes after session end do not create requests" {
  let session = client_session_ready()
  let track = client_track(b"video")
  assert_eq(
    session.receive(InboundStreamStarted(StreamId(40), Bidirectional)),
    Ok([]),
  )
  assert_eq(
    session.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_track_status({
          request_id: 1UL,
          track,
          parameters: [],
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(session.take_notices(), [
    TrackStatus(
      PeerTrackStatusRequestedNotice(InboundRequest::new(1UL, 40), track, []),
    ),
  ])
  let goaway = @protocol.encode_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap()
  assert_eq(session.receive(StreamData(StreamId(40), goaway)), Ok([]))
  assert_eq(session.take_notices(), [
    Lifecycle(RequestGoAwayReceivedNotice(RequestId(1UL), 40, b"", 0UL)),
  ])
  let publish = @protocol.encode_publish({
    request_id: 3UL,
    track,
    track_alias: 1UL,
    parameters: [],
    properties: b"",
  }).unwrap()
  assert_eq(
    session.receive(StreamData(StreamId(40), goaway + publish)),
    Ok([CloseConnection(3UL, b"")]),
  )
  assert_eq(session.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(3UL, b""))),
  ])
  assert_eq(session.state(), Closed)
}

///|
test "drain waits for a pending local request after a control GOAWAY" {
  let subscriber = client_session_ready()
  let (request_id, _) = subscriber
    .subscribe_track(client_track(b"video"))
    .unwrap()
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(11), client_goaway_control(0UL, 0UL, b"")),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Control(
      ControlMessageReceivedNotice(GoAway({ uri: b"", timeout_ms: 0UL, })),
    ),
    Control(ControlGoAwayReceivedNotice(b"", 0UL)),
  ])

  assert_eq(subscriber.state(), Draining)
  assert_eq(
    subscriber.receive(StreamOpened(Request(request_id), StreamId(20))),
    Ok([
      SendChunk(
        StreamId(20),
        @protocol.encode_subscribe({
          request_id: request_id.to_uint64(),
          track: client_track(b"video"),
          parameters: [],
        }).unwrap(),
      ),
    ]),
  )
}

///|
test "zero GOAWAY timeout does not expire a request and drain waits for sends" {
  let subscriber = client_session_ready()
  let (request_id, _) = subscriber
    .subscribe_track(client_track(b"video"))
    .unwrap()
  assert_eq(
    subscriber.send_goaway({ uri: b"", timeout_ms: 0UL, }),
    Ok([SendChunk(StreamId(10), client_goaway_control(1UL, 0UL, b""))]),
  )
  assert_eq(subscriber.receive(Clock(100000UL)), Ok([]))
  assert_eq(subscriber.state(), Draining)
  assert_eq(subscriber.cancel_request(request_id), Ok([]))
  assert_eq(subscriber.state(), Draining)
  assert_eq(
    subscriber.receive(SendCompleted(StreamId(10), Sent)),
    Ok([CloseConnection(0UL, b"")]),
  )
  assert_eq(subscriber.take_notices(), [
    Stream(StreamSendFinishedNotice(10, Sent)),
    Lifecycle(SessionEndedNotice(Local(0UL, b""))),
  ])

  assert_eq(subscriber.state(), Closed)
}

///|
test "sent control GOAWAY still allows initiating requests per Draft 22" {
  let subscriber = client_session_ready()
  assert_eq(
    subscriber.send_goaway({ uri: b"", timeout_ms: 0UL, }),
    Ok([SendChunk(StreamId(10), client_goaway_control(1UL, 0UL, b""))]),
  )
  assert_eq(subscriber.state(), Draining)
  let (request_id, actions) = subscriber
    .subscribe_track(client_track(b"video"))
    .unwrap()
  assert_eq(request_id, RequestId(0UL))
  assert_eq(actions, [OpenStream(Bidirectional, Request(0))])
}

///|
test "sent control GOAWAY timeout does not fire while only pending sends remain" {
  let subscriber = client_session_ready()
  ignore(subscriber.receive(Clock(0UL)))
  assert_eq(
    subscriber.send_goaway({ uri: b"", timeout_ms: 10UL, }),
    Ok([SendChunk(StreamId(10), client_goaway_control(1UL, 10UL, b""))]),
  )
  assert_eq(subscriber.receive(Clock(10UL)), Ok([]))
  assert_eq(subscriber.state(), Draining)
  assert_eq(
    subscriber.receive(SendCompleted(StreamId(10), Sent)),
    Ok([CloseConnection(0UL, b"")]),
  )
  assert_eq(subscriber.take_notices(), [
    Stream(StreamSendFinishedNotice(10, Sent)),
    Lifecycle(SessionEndedNotice(Local(0UL, b""))),
  ])
  assert_eq(subscriber.state(), Closed)
}

///|
test "sent control GOAWAY times out while requests remain" {
  let publisher = client_session_ready()
  ignore(publisher.receive(Clock(0UL)))
  let (_, _) = publisher
    .publish_track(client_track(b"video"), TrackAlias(1UL))
    .unwrap()
  assert_eq(
    publisher.send_goaway({ uri: b"", timeout_ms: 10UL, }),
    Ok([SendChunk(StreamId(10), client_goaway_control(1UL, 10UL, b""))]),
  )
  assert_eq(publisher.receive(Clock(10UL)), Ok([CloseConnection(0x10UL, b"")]))
  assert_eq(publisher.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(0x10UL, b""))),
  ])

  assert_eq(publisher.state(), Closed)
}

///|
test "existing object delivery continues during session drain" {
  let subscriber = client_session_ready()
  let track = client_track(b"video")
  let (request_id, _) = subscriber.subscribe_track(track).unwrap()
  assert_eq(
    subscriber.receive(StreamOpened(Request(request_id), StreamId(20))),
    Ok([
      SendChunk(
        StreamId(20),
        @protocol.encode_subscribe({
          request_id: request_id.to_uint64(),
          track,
          parameters: [],
        }).unwrap(),
      ),
    ]),
  )
  assert_eq(subscriber.receive(SendCompleted(StreamId(20), Sent)), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Stream(StreamSendFinishedNotice(20, Sent)),
  ])

  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_subscribe_ok({
          track_alias: 1UL,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscribeEstablishedNotice(request_id, 1UL)),
  ])

  assert_eq(
    subscriber.receive(
      StreamData(StreamId(11), client_goaway_control(2UL, 0UL, b"")),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Control(
      ControlMessageReceivedNotice(GoAway({ uri: b"", timeout_ms: 0UL, })),
    ),
    Control(ControlGoAwayReceivedNotice(b"", 0UL)),
  ])

  let header = client_subgroup_header(1UL, 9UL)
  let frame = client_object(0UL, b"payload")
  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(41), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(41),
        @protocol.encode_subgroup_stream(header, [frame]).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Object(
      ObjectReceivedNotice(
        request_id,
        41,
        { namespace_fields: [b"demo"], name: b"video", },
        header,
        [frame],
      ),
    ),
  ])

  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(41))), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Object(GroupFinishedNotice(request_id, 9UL)),
    Object(ObjectStreamFinishedNotice(request_id, 41)),
  ])

  assert_eq(subscriber.state(), Draining)
}

///|
test "peer and transport close notifications are one-shot" {
  let peer_closed = client_session_ready()
  assert_eq(peer_closed.receive(PeerClosed(7UL)), Ok([]))
  assert_eq(peer_closed.take_notices(), [
    Lifecycle(SessionEndedNotice(Peer(7UL))),
  ])

  assert_eq(peer_closed.receive(PeerClosed(7UL)), Ok([]))
  assert_eq(peer_closed.close(0UL, b""), [])
  assert_eq(
    peer_closed.subscribe_track(client_track(b"video")),
    Err(SessionClosed),
  )

  let transport_failed = client_session_ready()
  assert_eq(transport_failed.receive(TransportFailed(Unavailable)), Ok([]))
  assert_eq(transport_failed.take_notices(), [
    Lifecycle(SessionEndedNotice(Transport(Unavailable))),
  ])

  let locally_closed = client_session_ready()
  assert_eq(locally_closed.close(9UL, b"done"), [CloseConnection(9UL, b"done")])
  assert_eq(locally_closed.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(9UL, b"done"))),
  ])

  assert_eq(locally_closed.close(10UL, b"ignored"), [])
}

///|
test "aborting a request releases its pending sends for drain" {
  let subscriber = subscriber_started()
  assert_eq(
    subscriber.send_goaway({ uri: b"", timeout_ms: 0UL, }),
    Ok([SendChunk(StreamId(10), client_goaway_control(1UL, 0UL, b""))]),
  )
  ignore(subscriber.update_subscription(0UL, [forward_parameter(0)]).unwrap())
  ignore(subscriber.take_notices())
  assert_eq(
    subscriber.cancel_request(0UL),
    Ok([AbortSend(StreamId(30), 1UL), StopReceiving(StreamId(30), 1UL)]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscriptionEndedNotice(0, 30, subscriber_track())),
  ])

  assert_eq(subscriber.state(), Draining)
  assert_eq(
    subscriber.receive(SendCompleted(StreamId(10), Sent)),
    Ok([CloseConnection(0UL, b"")]),
  )
  assert_eq(subscriber.take_notices(), [
    Stream(StreamSendFinishedNotice(10, Sent)),
    Lifecycle(SessionEndedNotice(Local(0UL, b""))),
  ])

  assert_eq(subscriber.state(), Closed)
}

///|
test "received GOAWAY still allows registering an accepted subscription alias" {
  let server = server_session_ready()
  let track = client_track(b"video")
  let request = InboundRequest::new(2UL, 40)
  assert_eq(
    server.receive(InboundStreamStarted(StreamId(40), Bidirectional)),
    Ok([]),
  )
  assert_eq(
    server.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe({ request_id: 2UL, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(server.take_notices())
  let goaway = @protocol.encode_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap()
  assert_eq(server.receive(StreamData(StreamId(11), goaway)), Ok([]))
  ignore(server.take_notices())
  assert_eq(server.state(), Draining)
  let (request_id, track_alias) = server
    .register_published_track(track)
    .unwrap()
  assert_eq(track_alias, TrackAlias(1UL))
  assert_eq(
    server.accept_subscription(request, publisher=Some(request_id)),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_subscribe_ok({
          track_alias: track_alias.to_uint64(),
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ]),
  )
  assert_eq(
    server.publish_track(client_track(b"audio"), TrackAlias(9UL)),
    Err(SessionDraining),
  )
}

///|
test "timed peer GOAWAY before a clock is accepted and armed by the first Clock" {
  let client = client_session_ready()
  let track = client_track(b"video")
  let start = @protocol.FetchLocation::{ group: 0UL, object: 0UL, }
  let end = @protocol.FetchLocation::{ group: 1UL, object: 0UL, }
  let (request_id, _) = client.fetch_track(track, start, end, []).unwrap()
  ignore(client.receive(StreamOpened(Request(request_id), StreamId(20))))
  ignore(client.take_notices())
  let error = @protocol.RequestErrorMessage::{
    code: 1UL,
    retry_interval: 0UL,
    reason: b"no",
    redirect: b"",
  }
  let error_bytes = @protocol.encode_request_error(error).unwrap()
  let goaway = @protocol.encode_goaway({ uri: b"", timeout_ms: 5UL, }).unwrap()
  let chunk = error_bytes + goaway
  let actions = client.receive(StreamData(StreamId(20), chunk)).unwrap()
  assert_true(actions.contains(SendFin(StreamId(20), b"")))
  assert_eq(client.take_notices(), [
    Fetch(LocalFetchFailedNotice(request_id, error)),
  ])
  assert_eq(client.state(), Active)
  assert_eq(client.next_deadline_ms(), None)
  assert_eq(client.receive(Clock(100UL)), Ok([]))
  assert_eq(client.next_deadline_ms(), None)
}

///|
test "peer NAMESPACE and timed GOAWAY process before the clock and arm on Clock" {
  let client = client_session_ready()
  let prefix = @protocol.TrackNamespace::{ fields: [b"example"], }
  let (request_id, _) = client.subscribe_namespace(prefix).unwrap()
  ignore(client.receive(StreamOpened(Request(request_id), StreamId(30))))
  ignore(client.take_notices())
  let ok = @protocol.encode_request_ok(
    { parameters: [], properties: b"", },
    Namespace,
  ).unwrap()
  ignore(client.receive(StreamData(StreamId(30), ok)))
  ignore(client.take_notices())
  let namespace_frame = @protocol.encode_namespace({
    track_namespace: { fields: [b"a"], },
  }).unwrap()
  let goaway = @protocol.encode_goaway({ uri: b"", timeout_ms: 5UL, }).unwrap()
  let chunk = namespace_frame + goaway
  assert_true(client.receive(StreamData(StreamId(30), chunk)) is Ok(_))
  let full = @protocol.TrackNamespace::{ fields: [b"example", b"a"], }
  assert_eq(client.take_notices(), [
    Namespace(LocalNamespaceDiscoveredNotice(request_id, full)),
    Lifecycle(RequestGoAwayReceivedNotice(request_id, StreamId(30), b"", 5UL)),
  ])
  assert_eq(client.next_deadline_ms(), None)
  assert_eq(client.receive(Clock(100UL)), Ok([]))
  assert_eq(client.next_deadline_ms(), Some(105UL))
  assert_eq(client.receive(StreamData(StreamId(30), b"")), Ok([]))
}

///|
test "client send GOAWAY rejects non-empty and oversized New Session URIs" {
  let client = client_session_ready()
  assert_eq(
    client.send_goaway({ uri: b"moqt://next", timeout_ms: 0UL, }),
    Err(ClientGoAwayUriNonEmpty),
  )
  assert_eq(client.state(), Active)
  assert_eq(client.take_notices(), [])
  assert_eq(
    client.send_goaway({ uri: Bytes::make(8193, 0x61), timeout_ms: 0UL, }),
    Err(InvalidGoAwayUri),
  )
  assert_eq(client.state(), Active)
  assert_eq(client.next_deadline_ms(), None)
}

///|
test "server send GOAWAY advertises a New Session URI" {
  let server = server_session_ready()
  let message = @protocol.GoAwayMessage::{
    uri: b"moqt://next",
    timeout_ms: 0UL,
  }
  assert_eq(
    server.send_goaway(message),
    Ok([SendChunk(StreamId(10), @protocol.encode_goaway(message).unwrap())]),
  )
  assert_eq(server.state(), Draining)
}

///|
test "server rejects a control GOAWAY with a non-zero New Session URI" {
  let server = server_session_ready()
  let wire = @protocol.encode_goaway({ uri: b"moqt://next", timeout_ms: 0UL, }).unwrap()
  assert_eq(
    server.receive(StreamData(StreamId(11), wire)),
    Ok([CloseConnection(3UL, b"")]),
  )
  assert_eq(server.take_notices(), [
    Control(
      ControlMessageReceivedNotice(
        GoAway({ uri: b"moqt://next", timeout_ms: 0UL, }),
      ),
    ),
    Lifecycle(SessionEndedNotice(Local(3UL, b""))),
  ])
  assert_eq(server.state(), Closed)
}

///|
test "server rejects a request-stream GOAWAY with a non-zero New Session URI" {
  let server = server_session_ready()
  let track = client_track(b"video")
  assert_eq(
    server.receive(InboundStreamStarted(StreamId(40), Bidirectional)),
    Ok([]),
  )
  assert_eq(
    server.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe({ request_id: 2UL, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(server.take_notices())
  let wire = @protocol.encode_goaway({ uri: b"moqt://next", timeout_ms: 0UL, }).unwrap()
  assert_eq(
    server.receive(StreamData(StreamId(40), wire)),
    Ok([CloseConnection(3UL, b"")]),
  )
  assert_eq(server.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(3UL, b""))),
  ])
  assert_eq(server.state(), Closed)
}

///|
test "received control GOAWAY rejects new peer requests with GOING_AWAY" {
  let subscriber = client_session_ready()
  ignore(subscriber.subscribe_track(client_track(b"existing")))
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(11), client_goaway_control(0UL, 0UL, b"")),
    ),
    Ok([]),
  )
  ignore(subscriber.take_notices())
  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(31), Bidirectional)),
    Ok([]),
  )
  let going_away = @protocol.RequestErrorMessage::{
    code: 6UL,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(31),
        @protocol.encode_subscribe({
          request_id: 1UL,
          track: client_track(b"video"),
          parameters: [],
        }).unwrap(),
      ),
    ),
    Ok([
      SendFin(StreamId(31), @protocol.encode_request_error(going_away).unwrap()),
    ]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(PeerSubscriptionRejectedNotice(InboundRequest::new(1UL, 31))),
  ])

  ignore(subscriber.receive(InboundStreamStarted(StreamId(33), Bidirectional)))
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(33),
        @protocol.encode_publish({
          request_id: 3UL,
          track: client_track(b"video"),
          track_alias: 1UL,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
    Ok([
      SendFin(StreamId(33), @protocol.encode_request_error(going_away).unwrap()),
    ]),
  )
  assert_eq(subscriber.take_notices(), [
    Publish(
      PeerPublicationRejectedNotice(InboundRequest::new(3UL, 33), going_away),
    ),
  ])

  ignore(subscriber.receive(InboundStreamStarted(StreamId(35), Bidirectional)))
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(35),
        @protocol.encode_track_status({
          request_id: 5UL,
          track: client_track(b"video"),
          parameters: [],
        }).unwrap(),
      ),
    ),
    Ok([
      SendFin(StreamId(35), @protocol.encode_request_error(going_away).unwrap()),
    ]),
  )
  assert_eq(subscriber.take_notices(), [
    TrackStatus(
      PeerTrackStatusRejectedNotice(InboundRequest::new(5UL, 35), going_away),
    ),
  ])

  ignore(subscriber.receive(InboundStreamStarted(StreamId(37), Bidirectional)))
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(37),
        @protocol.encode_subscribe_tracks({
          request_id: 7UL,
          track_namespace: { fields: [b"demo"], },
          parameters: [],
        }).unwrap(),
      ),
    ),
    Ok([
      SendFin(StreamId(37), @protocol.encode_request_error(going_away).unwrap()),
    ]),
  )
  assert_eq(subscriber.take_notices(), [
    SubscribeTracks(
      PeerSubscribeTracksRejectedNotice(
        InboundRequest::new(7UL, 37),
        going_away,
      ),
    ),
  ])

  ignore(subscriber.receive(InboundStreamStarted(StreamId(39), Bidirectional)))
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(39),
        @protocol.encode_publish_namespace({
          request_id: 9UL,
          track_namespace: { fields: [b"demo"], },
          parameters: [],
        }).unwrap(),
      ),
    ),
    Ok([
      SendFin(StreamId(39), @protocol.encode_request_error(going_away).unwrap()),
    ]),
  )
  assert_eq(subscriber.take_notices(), [
    Namespace(
      PeerNamespacePublicationRejectedNotice(
        InboundRequest::new(9UL, 39),
        going_away,
      ),
    ),
  ])

  ignore(subscriber.receive(InboundStreamStarted(StreamId(41), Bidirectional)))
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(41),
        @protocol.encode_subscribe_namespace({
          request_id: 11UL,
          track_namespace: { fields: [b"demo"], },
          parameters: [],
        }).unwrap(),
      ),
    ),
    Ok([
      SendFin(StreamId(41), @protocol.encode_request_error(going_away).unwrap()),
    ]),
  )
  assert_eq(subscriber.take_notices(), [
    Namespace(
      PeerNamespaceSubscriptionRejectedNotice(
        InboundRequest::new(11UL, 41),
        going_away,
      ),
    ),
  ])
}

///|
test "sent request GOAWAY validates the stream, duplicate, and deadline" {
  let subscriber = client_session_ready()
  let track = client_track(b"video")
  let (request_id, _) = subscriber.subscribe_track(track).unwrap()
  assert_eq(
    subscriber.receive(StreamOpened(Request(request_id), StreamId(20))),
    Ok([
      SendChunk(
        StreamId(20),
        @protocol.encode_subscribe({
          request_id: request_id.to_uint64(),
          track,
          parameters: [],
        }).unwrap(),
      ),
    ]),
  )
  ignore(subscriber.take_notices())
  assert_eq(
    subscriber.send_request_goaway(StreamId(99), { uri: b"", timeout_ms: 0UL, }),
    Err(UnknownStream),
  )
  assert_eq(
    subscriber.send_request_goaway(StreamId(20), {
      uri: b"moqt://next",
      timeout_ms: 0UL,
    }),
    Err(ClientGoAwayUriNonEmpty),
  )
  assert_eq(
    subscriber.send_request_goaway(StreamId(20), { uri: b"", timeout_ms: 5UL, }),
    Err(ClockNotInitialized),
  )
  ignore(subscriber.receive(Clock(0UL)))
  let message = @protocol.GoAwayMessage::{ uri: b"", timeout_ms: 10UL, }
  assert_eq(
    subscriber.send_request_goaway(StreamId(20), message),
    Ok([SendChunk(StreamId(20), @protocol.encode_goaway(message).unwrap())]),
  )
  assert_eq(subscriber.next_deadline_ms(), Some(10UL))
  assert_eq(
    subscriber.send_request_goaway(StreamId(20), message),
    Err(UnexpectedMessage),
  )
  assert_eq(
    subscriber.receive(Clock(10UL)),
    Ok([AbortSend(StreamId(20), 4UL), StopReceiving(StreamId(20), 4UL)]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscriptionEndedNotice(request_id, 20, track)),
  ])
  assert_eq(subscriber.next_deadline_ms(), None)
  assert_eq(subscriber.state(), Active)
}

///|
test "request migration exposes re-issue material and clears on timeout" {
  let subscriber = client_session_ready()
  let track = client_track(b"video")
  let (request_id, _) = subscriber.subscribe_track(track).unwrap()
  assert_eq(subscriber.request_migration(request_id), None)
  assert_eq(
    subscriber.receive(StreamOpened(Request(request_id), StreamId(20))),
    Ok([
      SendChunk(
        StreamId(20),
        @protocol.encode_subscribe({
          request_id: request_id.to_uint64(),
          track,
          parameters: [],
        }).unwrap(),
      ),
    ]),
  )
  ignore(subscriber.take_notices())
  ignore(subscriber.receive(Clock(100UL)))
  let goaway = @protocol.encode_goaway({
    uri: b"moqt://next",
    timeout_ms: 10UL,
  }).unwrap()
  assert_eq(subscriber.receive(StreamData(StreamId(20), goaway)), Ok([]))
  ignore(subscriber.take_notices())
  assert_eq(
    subscriber.request_migration(request_id),
    Some({
      request_id,
      stream: StreamId(20),
      uri: b"moqt://next",
      timeout_ms: 10UL,
      track: Some(track),
      parameters: [],
    }),
  )
  assert_eq(
    subscriber.receive(Clock(110UL)),
    Ok([AbortSend(StreamId(20), 4UL), StopReceiving(StreamId(20), 4UL)]),
  )
  ignore(subscriber.take_notices())
  assert_eq(subscriber.request_migration(request_id), None)
  assert_eq(subscriber.next_deadline_ms(), None)
  assert_eq(subscriber.receive(Clock(111UL)), Ok([]))
  assert_eq(subscriber.next_deadline_ms(), None)
  assert_eq(subscriber.take_notices(), [])
}
