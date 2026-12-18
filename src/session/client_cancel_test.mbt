///|
test "cancellation before Request stream open closes the delayed stream without sending the request" {
  let subscriber = client_session_ready()
  let (request_id, _) = subscriber
    .subscribe_track(client_track(b"video"))
    .unwrap()
  assert_eq(request_id, RequestId(0UL))
  assert_eq(subscriber.cancel_request(request_id), Ok([]))
  assert_eq(subscriber.cancel_request(request_id), Ok([]))
  assert_eq(
    subscriber.receive(StreamOpened(Request(request_id), 30)),
    Ok([AbortSend(30, 1UL), StopReceiving(30, 1UL)]),
  )
  assert_eq(subscriber.take_notices(), [
    LocalSubscriptionEnded(request_id, 30, {
      namespace_fields: [b"demo"],
      name: b"video",
    }),
  ])

  assert_eq(subscriber.receive(StreamData(30, b"late")), Ok([]))
  assert_eq(subscriber.receive(SendCompleted(30, Sent)), Ok([]))
  assert_eq(subscriber.receive(StreamReset(30, 1UL)), Ok([]))
}

///|
test "cancellation closes pending local and peer requests before acceptance" {
  let subscriber = client_session_ready()
  let (local_request_id, _) = subscriber
    .subscribe_track(client_track(b"video"))
    .unwrap()
  assert_eq(
    subscriber.receive(StreamOpened(Request(local_request_id), 30)),
    Ok([
      SendChunk(
        30,
        @protocol.encode_subscribe({
          request_id: local_request_id.to_uint64(),
          track: client_track(b"video"),
          parameters: [],
        }).unwrap(),
      ),
    ]),
  )
  assert_eq(
    subscriber.cancel_request(local_request_id),
    Ok([AbortSend(30, 1UL), StopReceiving(30, 1UL)]),
  )
  assert_eq(subscriber.take_notices(), [
    LocalSubscriptionEnded(local_request_id, 30, {
      namespace_fields: [b"demo"],
      name: b"video",
    }),
  ])

  assert_eq(
    subscriber.receive(
      StreamData(
        30,
        @protocol.encode_subscribe_ok({
          track_alias: 1UL,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(InboundStreamStarted(31, Unidirectional)),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(
      StreamData(
        31,
        @protocol.encode_subgroup_header(subscriber_header(1, true)),
      ),
    ),
    Ok([StopReceiving(31, 1UL)]),
  )
  assert_eq(subscriber.receive(InboundStreamFinished(31)), Ok([]))

  let publisher = publisher_announced()
  let track = publisher_track()
  assert_eq(publisher.receive(InboundStreamStarted(40, Bidirectional)), Ok([]))
  assert_eq(
    publisher.receive(
      StreamData(
        40,
        @protocol.encode_subscribe({ request_id: 1UL, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    PeerSubscriptionRequested(@session.InboundRequest::new(1UL, 40), track),
  ])

  assert_eq(
    publisher.cancel_request(1UL),
    Ok([AbortSend(40, 1UL), StopReceiving(40, 1UL)]),
  )
  assert_eq(publisher.take_notices(), [
    PeerSubscriptionEnded(@session.InboundRequest::new(1UL, 40), track),
  ])

  assert_eq(
    publisher.accept_subscription(@session.InboundRequest::new(1UL, 40)),
    Err(UnexpectedMessage),
  )
}

///|
test "cancellation stops active and late incoming Object streams once" {
  let subscriber = subscriber_started()
  for stream in [40L, 41L] {
    assert_eq(
      subscriber.receive(InboundStreamStarted(stream, Unidirectional)),
      Ok([]),
    )
  }
  let header = subscriber_header(1, true)
  assert_eq(
    subscriber.receive(StreamData(40, @protocol.encode_subgroup_header(header))),
    Ok([]),
  )
  assert_eq(
    subscriber.cancel_request(0UL),
    Ok([AbortSend(30, 1UL), StopReceiving(30, 1UL), StopReceiving(40, 1UL)]),
  )
  assert_eq(subscriber.take_notices(), [
    LocalSubscriptionEnded(0, 30, {
      namespace_fields: [b"demo"],
      name: b"video",
    }),
  ])

  assert_eq(subscriber.cancel_request(0UL), Ok([]))
  assert_eq(
    subscriber.receive(
      StreamData(
        40,
        @protocol.encode_subgroup_stream(header, [subscriber_frame(0, b"late")]).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.receive(InboundStreamFinished(40)), Ok([]))
  assert_eq(
    subscriber.receive(StreamData(41, @protocol.encode_subgroup_header(header))),
    Ok([StopReceiving(41, 1UL)]),
  )
  assert_eq(subscriber.receive(InboundStreamFinished(41)), Ok([]))
  assert_eq(subscriber.receive(StreamReset(30, 1UL)), Ok([]))
}

///|
test "cancellation of a peer SUBSCRIBE is idempotent and leaves its PUBLISH active" {
  let publisher = publisher_announced()
  let track = publisher_track()
  let header = publisher_header(1, false)
  assert_eq(publisher.receive(InboundStreamStarted(40, Bidirectional)), Ok([]))
  assert_eq(
    publisher.receive(
      StreamData(
        40,
        @protocol.encode_subscribe({ request_id: 1, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    PeerSubscriptionRequested(@session.InboundRequest::new(1, 40), track),
  ])

  ignore(
    publisher
    .accept_subscription(@session.InboundRequest::new(1UL, 40))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  let token = match
    publisher.open_object_stream(StreamId(40), header).unwrap() {
    [OpenStream(Unidirectional, Object(token))] => token
    _ => fail("expected object stream request")
  }
  ignore(publisher.receive(StreamOpened(Object(token), 50)).unwrap())
  ignore(publisher.take_notices())
  let pending_token = match
    publisher.open_object_stream(StreamId(40), header).unwrap() {
    [OpenStream(Unidirectional, Object(token))] => token
    _ => fail("expected pending object stream request")
  }
  assert_eq(
    publisher.cancel_request(1UL),
    Ok([AbortSend(40, 1UL), StopReceiving(40, 1UL), AbortSend(50, 1UL)]),
  )
  assert_eq(publisher.take_notices(), [
    PeerSubscriptionEnded(@session.InboundRequest::new(1, 40), {
      namespace_fields: [b"demo"],
      name: b"video",
    }),
  ])

  assert_eq(publisher.cancel_request(1UL), Ok([]))
  assert_eq(publisher.receive(SendStopped(40, 1UL)), Ok([]))
  assert_eq(
    publisher.receive(StreamOpened(Object(pending_token), 51)),
    Ok([AbortSend(51, 1UL)]),
  )
  assert_eq(
    publisher.open_object_stream(StreamId(40), header),
    Err(SubscriptionNotAccepted),
  )
  assert_eq(
    publisher.open_object_stream(StreamId(20), header),
    Ok([OpenStream(Unidirectional, Object(2))]),
  )
}

///|
fn cancellation_publish_track(
  publisher : @session.ClientSession,
  track : @protocol.TrackName,
  track_alias : UInt64,
  stream : Int64,
) -> UInt64 raise {
  let (request_id, _) = publisher
    .publish_track(track, TrackAlias(track_alias))
    .unwrap()
  ignore(publisher.receive(StreamOpened(Request(request_id), stream)).unwrap())
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(
      StreamData(
        stream,
        @protocol.encode_request_ok({ parameters: [], properties: b"", }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    LocalPublishAccepted(request_id, track, TrackAlias(track_alias)),
  ])

  request_id.to_uint64()
}

///|
fn cancellation_accept_peer_subscription(
  publisher : @session.ClientSession,
  request_id : UInt64,
  stream : Int64,
  track : @protocol.TrackName,
  track_alias : UInt64,
) -> Unit raise {
  assert_eq(
    publisher.receive(InboundStreamStarted(stream, Bidirectional)),
    Ok([]),
  )
  assert_eq(
    publisher.receive(
      StreamData(
        stream,
        @protocol.encode_subscribe({ request_id, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    PeerSubscriptionRequested(
      @session.InboundRequest::new(request_id, stream),
      track,
    ),
  ])

  assert_eq(
    publisher.accept_subscription(
      @session.InboundRequest::new(request_id, stream),
    ),
    Ok([
      SendChunk(
        stream,
        @protocol.encode_subscribe_ok({
          track_alias,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ]),
  )
  assert_eq(publisher.take_notices(), [
    PeerSubscriptionAccepted(
      @session.InboundRequest::new(request_id, stream),
      track_alias,
    ),
  ])
}

///|
fn request_lifetime_fixture(
  kind : UInt64,
) -> (@session.ClientSession, UInt64, Int64) raise {
  let session = client_session_ready()
  let track = client_track(b"lifetime")
  if kind == 0UL {
    let request_id = cancellation_publish_track(session, track, 1UL, 20)
    return (session, request_id, 20)
  }
  if kind == 1UL {
    let (request_id, _) = session.subscribe_track(track).unwrap()
    ignore(session.receive(StreamOpened(Request(request_id), 20)))
    ignore(session.take_notices())
    assert_eq(
      session.receive(
        StreamData(
          20,
          @protocol.encode_subscribe_ok({
            track_alias: 10UL,
            parameters: [],
            properties: b"",
          }).unwrap(),
        ),
      ),
      Ok([]),
    )
    assert_eq(session.take_notices(), [
      LocalSubscribeEstablished(request_id, 10UL),
    ])

    return (session, request_id.to_uint64(), 20)
  }
  let parent_id = cancellation_publish_track(session, track, 1UL, 20)
  ignore(parent_id)
  cancellation_accept_peer_subscription(session, 1UL, 40, track, 1UL)
  (session, 1UL, 40)
}

///|
test "cancelling a local PUBLISH tears down its subscriptions but preserves other tracks" {
  let publisher = client_session_ready()
  let first_track = client_track(b"first")
  let second_track = client_track(b"second")
  let first_request = cancellation_publish_track(
    publisher, first_track, 1UL, 20,
  )
  ignore(cancellation_publish_track(publisher, second_track, 2UL, 22))
  cancellation_accept_peer_subscription(publisher, 1UL, 40, first_track, 1UL)
  cancellation_accept_peer_subscription(publisher, 3UL, 42, second_track, 2UL)
  let first_header = client_subgroup_header(1UL, 1UL)
  let token = match
    publisher.open_object_stream(StreamId(40), first_header).unwrap() {
    [OpenStream(Unidirectional, Object(token))] => token
    _ => fail("expected object stream request")
  }
  ignore(publisher.receive(StreamOpened(Object(token), 50)).unwrap())
  ignore(publisher.take_notices())
  assert_eq(
    publisher.cancel_request(first_request),
    Ok([
      AbortSend(20, 1UL),
      StopReceiving(20, 1UL),
      AbortSend(40, 1UL),
      StopReceiving(40, 1UL),
      AbortSend(50, 1UL),
    ]),
  )
  assert_eq(publisher.take_notices(), [
    PeerSubscriptionEnded(@session.InboundRequest::new(1UL, 40), first_track),
    LocalSubscriptionEnded(first_request, 20, first_track),
  ])

  let second_header = client_subgroup_header(2UL, 2UL)
  let second_token = match
    publisher.open_object_stream(StreamId(42), second_header).unwrap() {
    [OpenStream(Unidirectional, Object(token))] => token
    _ => fail("unrelated track subscription should remain active")
  }
  ignore(publisher.receive(StreamOpened(Object(second_token), 52)).unwrap())
  ignore(publisher.take_notices())
  assert_true(
    publisher.send_object(StreamId(52), client_object(0UL, b"still active"))
    is Ok(_),
  )
}

///|
test "request FIN then cancellation closes only the still-open direction for every request kind" {
  for kind in [0UL, 1UL, 2UL] {
    let (session, request_id, stream) = request_lifetime_fixture(kind)
    assert_eq(session.receive(InboundStreamFinished(stream)), Ok([]))
    assert_eq(session.cancel_request(request_id), Ok([AbortSend(stream, 1UL)]))
    let ended = if kind == 2UL {
      @session.PeerSubscriptionEnded(
        @session.InboundRequest::new(RequestId(request_id), StreamId(stream)),
        client_track(b"lifetime"),
      )
    } else {
      LocalSubscriptionEnded(
        RequestId(request_id),
        StreamId(stream),
        client_track(b"lifetime"),
      )
    }
    assert_eq(session.take_notices(), [ended])

    assert_eq(session.cancel_request(request_id), Ok([]))
    assert_eq(session.receive(StreamReset(stream, 1UL)), Ok([]))
    assert_eq(session.receive(SendStopped(stream, 1UL)), Ok([]))
    assert_eq(session.receive(InboundStreamFinished(stream)), Ok([]))
  }
}

///|
test "cancelling a SUBSCRIBE while PUBLISH_DONE waits for Object streams" {
  let subscriber = subscriber_started()
  let request_id = 0UL
  assert_eq(
    subscriber.receive(
      StreamData(
        30,
        @protocol.encode_publish_done({
          code: 0UL,
          stream_count: 2UL,
          reason: b"",
        }).unwrap(),
      ),
    ),
    Ok([SendFin(30, b"")]),
  )
  assert_eq(
    subscriber.receive(InboundStreamStarted(40, Unidirectional)),
    Ok([]),
  )
  let header = subscriber_header(0UL, true)
  assert_eq(
    subscriber.receive(StreamData(40, @protocol.encode_subgroup_header(header))),
    Ok([]),
  )
  assert_eq(
    subscriber.cancel_request(request_id),
    Ok([StopReceiving(30, 1UL), StopReceiving(40, 1UL)]),
  )
  assert_eq(subscriber.take_notices(), [
    LocalSubscriptionEnded(request_id, 30, {
      namespace_fields: [b"demo"],
      name: b"video",
    }),
  ])

  assert_eq(
    subscriber.receive(
      StreamData(
        40,
        @protocol.encode_subgroup_stream(header, [
          subscriber_frame(0UL, b"late"),
        ]).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.receive(InboundStreamFinished(40)), Ok([]))
  assert_eq(
    subscriber.receive(InboundStreamStarted(41, Unidirectional)),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(StreamData(41, @protocol.encode_subgroup_header(header))),
    Ok([StopReceiving(41, 1UL)]),
  )
  assert_eq(subscriber.receive(InboundStreamFinished(41)), Ok([]))

  let other_track = client_track(b"other")
  let (other_request_id, _) = subscriber.subscribe_track(other_track).unwrap()
  ignore(subscriber.receive(StreamOpened(Request(other_request_id), 32)))
  ignore(subscriber.take_notices())
  assert_eq(
    subscriber.receive(
      StreamData(
        32,
        @protocol.encode_subscribe_ok({
          track_alias: 11UL,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    LocalSubscribeEstablished(other_request_id, 11UL),
  ])

  let (next_request_id, _) = subscriber
    .subscribe_track(client_track(b"next"))
    .unwrap()
  ignore(subscriber.receive(StreamOpened(Request(next_request_id), 34)))
  ignore(subscriber.take_notices())
  assert_eq(
    subscriber.receive(
      StreamData(
        34,
        @protocol.encode_subscribe_ok({
          track_alias: 1UL,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
    Ok([CloseConnection(3UL, b"")]),
  )
  assert_eq(subscriber.take_notices(), [SessionEnded(Local(3UL, b""))])

  assert_eq(subscriber.state(), Closed)
}

///|
test "SUBSCRIBE Alias remains reserved until PUBLISH_DONE Object drain completes" {
  let subscriber = subscriber_started()
  assert_eq(
    subscriber.receive(InboundStreamStarted(40, Unidirectional)),
    Ok([]),
  )
  let header = subscriber_header(0UL, true)
  assert_eq(
    subscriber.receive(StreamData(40, @protocol.encode_subgroup_header(header))),
    Ok([]),
  )
  let done = @protocol.PublishDoneMessage::{
    code: 0UL,
    stream_count: 1UL,
    reason: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(30, @protocol.encode_publish_done(done).unwrap()),
    ),
    Ok([SendFin(30, b"")]),
  )
  let (next_request_id, _) = subscriber
    .subscribe_track(client_track(b"next"))
    .unwrap()
  ignore(subscriber.receive(StreamOpened(Request(next_request_id), 32)))
  ignore(subscriber.take_notices())
  let response = @protocol.encode_subscribe_ok({
    track_alias: 1UL,
    parameters: [],
    properties: b"",
  }).unwrap()
  assert_eq(
    subscriber.receive(StreamData(32, response)),
    Ok([CloseConnection(3UL, b"")]),
  )
  assert_eq(subscriber.take_notices(), [SessionEnded(Local(3UL, b""))])

  assert_eq(subscriber.state(), Closed)

  let released = subscriber_started()
  let request_id = 0UL
  assert_eq(released.receive(InboundStreamStarted(40, Unidirectional)), Ok([]))
  assert_eq(
    released.receive(StreamData(40, @protocol.encode_subgroup_header(header))),
    Ok([]),
  )
  assert_eq(
    released.receive(
      StreamData(30, @protocol.encode_publish_done(done).unwrap()),
    ),
    Ok([SendFin(30, b"")]),
  )
  assert_eq(released.receive(InboundStreamFinished(40)), Ok([]))
  assert_eq(released.take_notices(), [
    GroupFinished(request_id, 0UL),
    PublishDone(request_id, done),
  ])

  let (released_request_id, _) = released
    .subscribe_track(client_track(b"next"))
    .unwrap()
  ignore(released.receive(StreamOpened(Request(released_request_id), 32)))
  ignore(released.take_notices())
  assert_eq(released.receive(StreamData(32, response)), Ok([]))
  assert_eq(released.take_notices(), [
    LocalSubscribeEstablished(released_request_id, 1UL),
  ])
}
