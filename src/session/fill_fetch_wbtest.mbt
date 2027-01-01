///|
test "SUBSCRIBE with FILL_PARAMETERS accepts a fill fetch stream" {
  let client = client_session_ready()
  let track = client_track(b"archive")
  let fill = @protocol.FillParameters([LocationFilter(AbsoluteStart(0UL, 0UL))])
  let (subscription_id, actions) = client
    .subscribe_track(track, parameters=[fill])
    .unwrap()
  assert_eq(actions, [OpenStream(Bidirectional, Request(subscription_id))])
  assert_eq(
    client.receive(StreamOpened(Request(subscription_id), StreamId(20))),
    Ok([
      SendChunk(
        StreamId(20),
        @protocol.encode_subscribe({
          request_id: subscription_id.to_uint64(),
          track,
          parameters: [fill],
        }).unwrap(),
      ),
    ]),
  )
  let response = @protocol.SubscribeOkMessage::{
    track_alias: 1UL,
    parameters: [LargestObject(0UL, 1UL)],
    properties: b"",
  }
  assert_eq(
    client.receive(
      StreamData(StreamId(20), @protocol.encode_subscribe_ok(response).unwrap()),
    ),
    Ok([]),
  )
  assert_eq(client.take_notices(), [
    Subscribe(LocalSubscribeEstablishedNotice(subscription_id, 1UL)),
  ])

  let object = @protocol.FetchObject::{
    group_id: 0UL,
    subgroup_id: Some(0UL),
    object_id: 0UL,
    publisher_priority: 0,
    datagram_forwarding: false,
    properties: b"",
    payload: b"fill",
  }
  let wire = @protocol.encode_fetch_header({
      request_id: subscription_id.to_uint64(),
    }) +
    @protocol.FetchDataEncoder::new(Ascending)
    .encode(FetchDataObject(object))
    .unwrap()
  assert_eq(
    client.receive(InboundStreamStarted(StreamId(30), Unidirectional)),
    Ok([]),
  )
  assert_eq(client.receive(StreamData(StreamId(30), wire)), Ok([]))
  assert_eq(client.take_notices(), [
    Fetch(FetchObjectReceivedNotice(subscription_id, object)),
  ])

  assert_eq(client.receive(InboundStreamFinished(StreamId(30))), Ok([]))
  assert_eq(client.take_notices(), [
    Fetch(LocalFetchFinishedNotice(subscription_id)),
  ])
}

///|
test "publisher opens a fill fetch stream for a subscription with FILL_PARAMETERS" {
  let publisher = publisher_started()
  let header = publisher_header(0, true)
  ignore(publisher_open(publisher, 40, 50, header))
  ignore(
    publisher.send_object(StreamId(50), publisher_frame(0, b"payload")).unwrap(),
  )
  ignore(publisher.take_notices())

  let fill = @protocol.FillParameters([LocationFilter(AbsoluteStart(0UL, 0UL))])
  let subscribe = @protocol.encode_subscribe({
    request_id: 3UL,
    track: publisher_track(),
    parameters: [fill],
  }).unwrap()
  ignore(
    publisher
    .receive(InboundStreamStarted(StreamId(42), Bidirectional))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  assert_eq(publisher.receive(StreamData(StreamId(42), subscribe)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionRequestedNotice(
        InboundRequest::new(3UL, 42),
        publisher_track(),
        [fill],
      ),
    ),
  ])

  let response = @protocol.encode_subscribe_ok({
    track_alias: 1UL,
    parameters: [LargestObject(0UL, 0UL)],
    properties: b"",
  }).unwrap()
  assert_eq(
    publisher.accept_subscription(InboundRequest::new(3UL, 42)),
    Ok([
      SendChunk(StreamId(42), response),
      OpenStream(Unidirectional, FetchData(3UL)),
    ]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(PeerSubscriptionAcceptedNotice(InboundRequest::new(3UL, 42), 1UL)),
  ])

  assert_eq(
    publisher.receive(StreamOpened(FetchData(3UL), StreamId(60))),
    Ok([
      SendChunk(
        StreamId(60),
        @protocol.encode_fetch_header({ request_id: 3UL, }),
      ),
    ]),
  )
  let object = @protocol.FetchObject::{
    group_id: 0UL,
    subgroup_id: Some(0UL),
    object_id: 0UL,
    publisher_priority: 0,
    datagram_forwarding: false,
    properties: b"",
    payload: b"fill",
  }
  assert_eq(
    client_send_bytes(publisher.send_fetch_object(3UL, object).unwrap()),
    @protocol.FetchDataEncoder::new(Ascending)
    .encode(FetchDataObject(object))
    .unwrap(),
  )
  assert_eq(publisher.finish_fetch(3UL), Ok([SendFin(StreamId(60), b"")]))
}

///|
fn fill_test_parameters() -> Array[@protocol.MessageParameter] {
  [FillParameters([LocationFilter(AbsoluteStart(0UL, 0UL))])]
}

///|
fn fill_test_local_update_subscription_with_config(
  config : SessionConfig,
) -> (Session, RequestId, RequestId) raise {
  let subscriber = client_session_ready(config~)
  let track = client_track(b"archive")
  let (subscription_id, _) = subscriber.subscribe_track(track).unwrap()
  let subscribe = @protocol.encode_subscribe({
    request_id: subscription_id.to_uint64(),
    track,
    parameters: [],
  }).unwrap()
  assert_eq(
    subscriber.receive(StreamOpened(Request(subscription_id), StreamId(20))),
    Ok([SendChunk(StreamId(20), subscribe)]),
  )
  let subscribe_ok = @protocol.SubscribeOkMessage::{
    track_alias: 1UL,
    parameters: [LargestObject(0UL, 1UL)],
    properties: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_subscribe_ok(subscribe_ok).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscribeEstablishedNotice(subscription_id, 1UL)),
  ])
  let (update_id, _) = subscriber
    .update_subscription(subscription_id, fill_test_parameters())
    .unwrap()
  let update_ok = @protocol.RequestOkMessage::{
    parameters: [],
    properties: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_request_ok(update_ok, RequestUpdate).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(
      LocalSubscriptionUpdateAcceptedNotice(
        subscription_id, update_id, update_ok,
      ),
    ),
  ])
  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(30), Unidirectional)),
    Ok([]),
  )
  let header = @protocol.encode_fetch_header({
    request_id: update_id.to_uint64(),
  })
  assert_eq(subscriber.receive(StreamData(StreamId(30), header)), Ok([]))
  (subscriber, subscription_id, update_id)
}

///|
fn fill_test_local_update_subscription() -> (Session, RequestId, RequestId) raise {
  fill_test_local_update_subscription_with_config(SessionConfig::default())
}

///|
fn fill_test_peer_initial_fill_subscription() -> Session raise {
  let publisher = publisher_started()
  let header = publisher_header(0, true)
  ignore(publisher_open(publisher, 40, 50, header))
  ignore(
    publisher.send_object(StreamId(50), publisher_frame(0, b"payload")).unwrap(),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(InboundStreamStarted(StreamId(42), Bidirectional)),
    Ok([]),
  )
  let subscribe = @protocol.encode_subscribe({
    request_id: 3UL,
    track: publisher_track(),
    parameters: fill_test_parameters(),
  }).unwrap()
  assert_eq(publisher.receive(StreamData(StreamId(42), subscribe)), Ok([]))
  ignore(publisher.take_notices())
  let response = @protocol.encode_subscribe_ok({
    track_alias: 1UL,
    parameters: [LargestObject(0UL, 0UL)],
    properties: b"",
  }).unwrap()
  assert_eq(
    publisher.accept_subscription(InboundRequest::new(3UL, 42)),
    Ok([
      SendChunk(StreamId(42), response),
      OpenStream(Unidirectional, FetchData(3UL)),
    ]),
  )
  ignore(publisher.take_notices())
  publisher
}

///|
fn fill_test_peer_update_fill_subscription() -> Session raise {
  let publisher = publisher_started()
  let header = publisher_header(0, true)
  ignore(publisher_open(publisher, 40, 50, header))
  ignore(
    publisher.send_object(StreamId(50), publisher_frame(0, b"payload")).unwrap(),
  )
  ignore(publisher.take_notices())
  publisher_finish(publisher, 50, 1)
  let fill = fill_test_parameters()
  let update = @protocol.encode_request_update(
    { request_id: 3UL, parameters: fill, },
    RequestStream,
  ).unwrap()
  assert_eq(publisher.receive(StreamData(StreamId(40), update)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionUpdateRequestedNotice(
        InboundRequestUpdate::new(1UL, 3UL, 40),
        fill,
        [],
      ),
    ),
  ])
  let update_ok = @protocol.RequestOkMessage::{
    parameters: [],
    properties: b"",
  }
  assert_eq(
    publisher.accept_subscription_update(
      InboundRequestUpdate::new(1UL, 3UL, 40),
      update_ok,
    ),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_request_ok(update_ok, RequestUpdate).unwrap(),
      ),
      OpenStream(Unidirectional, FetchData(3UL)),
    ]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionUpdateAcceptedNotice(
        InboundRequestUpdate::new(1UL, 3UL, 40),
        [],
      ),
    ),
  ])
  publisher
}

///|
test "rejected SUBSCRIBE with FILL_PARAMETERS releases fill fetch and allows drain" {
  let client = client_session_ready()
  let track = client_track(b"archive")
  let fill = fill_test_parameters()
  let (subscription_id, _) = client
    .subscribe_track(track, parameters=fill)
    .unwrap()
  let subscribe = @protocol.encode_subscribe({
    request_id: subscription_id.to_uint64(),
    track,
    parameters: fill,
  }).unwrap()
  assert_eq(
    client.receive(StreamOpened(Request(subscription_id), StreamId(20))),
    Ok([SendChunk(StreamId(20), subscribe)]),
  )
  let error = @protocol.RequestErrorMessage::{
    code: 0x20UL,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  assert_eq(
    client.receive(
      StreamData(StreamId(20), @protocol.encode_request_error(error).unwrap()),
    ),
    Ok([SendFin(StreamId(20), b"")]),
  )
  assert_eq(client.take_notices(), [
    Subscribe(LocalSubscribeRejectedNotice(subscription_id, error)),
  ])

  assert_eq(
    client.receive(InboundStreamStarted(StreamId(30), Unidirectional)),
    Ok([]),
  )
  let header = @protocol.encode_fetch_header({
    request_id: subscription_id.to_uint64(),
  })
  assert_eq(client.receive(StreamData(StreamId(30), header)), Ok([]))
  assert_eq(client.receive(StreamData(StreamId(30), b"late")), Ok([]))
  assert_eq(client.receive(InboundStreamFinished(StreamId(30))), Ok([]))

  ignore(client.receive(SendCompleted(StreamId(20), Sent)))
  ignore(client.receive(SendCompleted(StreamId(20), Sent)))
  ignore(client.take_notices())
  assert_eq(
    client.send_goaway({ uri: b"", timeout_ms: 0UL, }),
    Ok([
      SendChunk(
        StreamId(10),
        @protocol.encode_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap(),
      ),
    ]),
  )
  assert_eq(
    client.receive(SendCompleted(StreamId(10), Sent)),
    Ok([CloseConnection(0UL, b"")]),
  )
  assert_eq(client.state(), Closed)
}

///|
test "local update-created fill fetch is stopped when the subscription is cancelled" {
  let (subscriber, subscription_id, update_id) = fill_test_local_update_subscription()
  assert_eq(
    subscriber.cancel_request(subscription_id),
    Ok([
      StopReceiving(StreamId(30), 1UL),
      AbortSend(StreamId(20), 1UL),
      StopReceiving(StreamId(20), 1UL),
    ]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(
      LocalSubscriptionEndedNotice(
        subscription_id,
        20,
        client_track(b"archive"),
      ),
    ),
  ])
  assert_eq(subscriber.receive(StreamData(StreamId(30), b"late")), Ok([]))
  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(32), Unidirectional)),
    Ok([]),
  )
  let header = @protocol.encode_fetch_header({
    request_id: update_id.to_uint64(),
  })
  assert_eq(subscriber.receive(StreamData(StreamId(32), header)), Ok([]))
  assert_eq(subscriber.receive(StreamData(StreamId(32), b"late")), Ok([]))
  assert_eq(
    subscriber.send_goaway({ uri: b"", timeout_ms: 0UL, }),
    Ok([
      SendChunk(
        StreamId(10),
        @protocol.encode_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap(),
      ),
    ]),
  )
  assert_eq(
    subscriber.receive(SendCompleted(StreamId(10), Sent)),
    Ok([CloseConnection(0UL, b"")]),
  )
  assert_eq(subscriber.state(), Closed)
}

///|
test "PUBLISH_DONE waits for an open fill fetch and delivers in-flight Objects" {
  let (subscriber, subscription_id, update_id) = fill_test_local_update_subscription()
  let done = @protocol.PublishDoneMessage::{
    code: 0UL,
    stream_count: 1UL,
    reason: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(20), @protocol.encode_publish_done(done).unwrap()),
    ),
    Ok([SendFin(StreamId(20), b"")]),
  )
  assert_eq(subscriber.take_notices(), [])
  let object = fill_test_object()
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(30),
        @protocol.FetchDataEncoder::new(Ascending)
        .encode(FetchDataObject(object))
        .unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Fetch(FetchObjectReceivedNotice(update_id, object)),
  ])
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(30))), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Fetch(LocalFetchFinishedNotice(update_id)),
    Publish(PublishDoneNotice(subscription_id, done)),
  ])
}

///|
test "PUBLISH_DONE drain timer stops an open fill fetch after expiry" {
  let (subscriber, subscription_id, _) = fill_test_local_update_subscription_with_config({
      ..SessionConfig::default(),
      publish_done_drain_timeout_ms: 100UL,
    },
  )
  ignore(subscriber.receive(Clock(0UL)))
  let done = @protocol.PublishDoneMessage::{
    code: 0UL,
    stream_count: 1UL,
    reason: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(20), @protocol.encode_publish_done(done).unwrap()),
    ),
    Ok([SendFin(StreamId(20), b"")]),
  )
  assert_eq(subscriber.take_notices(), [])
  assert_eq(subscriber.next_deadline_ms(), Some(100UL))
  assert_eq(
    subscriber.receive(Clock(100UL)),
    Ok([StopReceiving(StreamId(30), 0UL)]),
  )
  assert_eq(subscriber.take_notices(), [
    Publish(PublishDoneNotice(subscription_id, done)),
  ])
}

///|
test "peer PUBLISH update-created fill fetch counts toward PUBLISH_DONE drain" {
  let subscriber = client_session_ready()
  let track = client_track(b"video")
  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(40), Bidirectional)),
    Ok([]),
  )
  ignore(
    subscriber
    .receive(
      StreamData(
        StreamId(40),
        @protocol.encode_publish({
          request_id: 1UL,
          track,
          track_alias: 1UL,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    )
    .unwrap(),
  )
  ignore(subscriber.take_notices())
  let publish_ok = @protocol.RequestOkMessage::{
    parameters: [],
    properties: b"",
  }
  assert_eq(
    subscriber.accept_publication(
      InboundRequest::new(1UL, 40),
      response=publish_ok,
    ),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_request_ok(publish_ok, Publish).unwrap(),
      ),
    ]),
  )
  ignore(subscriber.take_notices())

  let fill = fill_test_parameters()
  let (update_id, _) = subscriber
    .update_subscription(RequestId(1UL), fill)
    .unwrap()
  assert_eq(update_id, RequestId(0UL))
  let update_ok = @protocol.RequestOkMessage::{
    parameters: [LargestObject(0UL, 0UL)],
    properties: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_request_ok(update_ok, RequestUpdate).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(
      LocalSubscriptionUpdateAcceptedNotice(
        RequestId(1UL),
        update_id,
        update_ok,
      ),
    ),
  ])

  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(34), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(34),
        @protocol.encode_fetch_header({ request_id: update_id.to_uint64(), }),
      ),
    ),
    Ok([]),
  )
  let done = @protocol.PublishDoneMessage::{
    code: 0UL,
    stream_count: 1UL,
    reason: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(40), @protocol.encode_publish_done(done).unwrap()),
    ),
    Ok([SendFin(StreamId(40), b"")]),
  )
  assert_eq(subscriber.take_notices(), [])
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(34))), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Fetch(LocalFetchFinishedNotice(update_id)),
    Publish(PublishDoneNotice(RequestId(1UL), done)),
  ])
  assert_eq(subscriber.state(), Active)
}

///|
test "local update-created fill fetch stops on parent peer reset and stop" {
  let (subscriber, subscription_id, _) = fill_test_local_update_subscription()
  assert_eq(
    subscriber.receive(StreamReset(StreamId(20), 4UL)),
    Ok([AbortSend(StreamId(20), 4UL), StopReceiving(StreamId(30), 4UL)]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(
      LocalSubscriptionEndedNotice(
        subscription_id,
        20,
        client_track(b"archive"),
      ),
    ),
  ])

  let (stopped, stopped_id, _) = fill_test_local_update_subscription()
  assert_eq(
    stopped.receive(SendStopped(StreamId(20), 5UL)),
    Ok([
      AbortSend(StreamId(20), 5UL),
      StopReceiving(StreamId(20), 5UL),
      StopReceiving(StreamId(30), 5UL),
    ]),
  )
  assert_eq(stopped.take_notices(), [
    Subscribe(
      LocalSubscriptionEndedNotice(stopped_id, 20, client_track(b"archive")),
    ),
  ])
}

///|
test "peer initial fill fetch cleanup aborts its stream and late StreamOpened" {
  let publisher = fill_test_peer_initial_fill_subscription()
  let fill_header = @protocol.encode_fetch_header({ request_id: 3UL, })
  assert_eq(
    publisher.receive(StreamOpened(FetchData(3UL), StreamId(60))),
    Ok([SendChunk(StreamId(60), fill_header)]),
  )
  assert_eq(
    publisher.cancel_request(RequestId(3UL)),
    Ok([
      AbortSend(StreamId(60), 1UL),
      AbortSend(StreamId(42), 1UL),
      StopReceiving(StreamId(42), 1UL),
    ]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionEndedNotice(
        InboundRequest::new(3UL, 42),
        publisher_track(),
      ),
    ),
  ])
  assert_eq(publisher.state(), Active)
  assert_eq(
    publisher.receive(StreamOpened(FetchData(3UL), StreamId(62))),
    Ok([AbortSend(StreamId(62), 1UL)]),
  )
  assert_eq(publisher.state(), Active)
}

///|
test "peer update-created fill fetch blocks PUBLISH_DONE and aborts on reset" {
  let publisher = fill_test_peer_update_fill_subscription()
  let fill_header = @protocol.encode_fetch_header({ request_id: 3UL, })
  assert_eq(
    publisher.receive(StreamOpened(FetchData(3UL), StreamId(60))),
    Ok([SendChunk(StreamId(60), fill_header)]),
  )
  assert_eq(
    publisher.publish_done(StreamId(40), 3UL, b""),
    Err(Track(ObjectStreamsStillOpen)),
  )
  assert_eq(
    publisher.receive(StreamReset(StreamId(40), 7UL)),
    Ok([AbortSend(StreamId(60), 7UL), AbortSend(StreamId(40), 7UL)]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionEndedNotice(
        InboundRequest::new(1UL, 40),
        publisher_track(),
      ),
    ),
  ])
}

///|
test "peer update-created fill fetch cleanup allows PUBLISH_DONE after FIN" {
  let publisher = fill_test_peer_update_fill_subscription()
  let fill_header = @protocol.encode_fetch_header({ request_id: 3UL, })
  assert_eq(
    publisher.receive(StreamOpened(FetchData(3UL), StreamId(60))),
    Ok([SendChunk(StreamId(60), fill_header)]),
  )
  assert_eq(publisher.finish_fetch(3UL), Ok([SendFin(StreamId(60), b"")]))
  assert_eq(publisher.receive(SendCompleted(StreamId(60), Sent)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Stream(StreamSendFinishedNotice(StreamId(60), Sent)),
  ])
  assert_eq(publisher.receive(SendCompleted(StreamId(60), Sent)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Stream(StreamSendFinishedNotice(StreamId(60), Sent)),
    Fetch(PeerFetchFinishedNotice(RequestId(3UL))),
  ])
  let done = @protocol.PublishDoneMessage::{
    code: 3UL,
    stream_count: 2UL,
    reason: b"",
  }
  assert_eq(
    publisher.publish_done(StreamId(40), 3UL, b""),
    Ok([SendFin(StreamId(40), @protocol.encode_publish_done(done).unwrap())]),
  )
  assert_eq(publisher.take_notices(), [Publish(PublishDoneNotice(1UL, done))])
  assert_eq(
    publisher.receive(StreamOpened(FetchData(3UL), StreamId(62))),
    Ok([AbortSend(StreamId(62), 0UL)]),
  )
  assert_eq(publisher.state(), Active)
}

///|
test "rejected peer update clears an earlier update-created fill fetch" {
  let publisher = fill_test_peer_update_fill_subscription()
  let update = @protocol.encode_request_update(
    { request_id: 5UL, parameters: [], },
    RequestStream,
  ).unwrap()
  assert_eq(publisher.receive(StreamData(StreamId(40), update)), Ok([]))
  ignore(publisher.take_notices())
  let error = @protocol.RequestErrorMessage::{
    code: 0x20UL,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  let done = @protocol.PublishDoneMessage::{
    code: 8UL,
    stream_count: 2UL,
    reason: b"",
  }
  assert_eq(
    publisher.reject_subscription_update(
      InboundRequestUpdate::new(1UL, 5UL, 40),
      error,
    ),
    Ok([
      SendChunk(StreamId(40), @protocol.encode_request_error(error).unwrap()),
      SendFin(StreamId(40), @protocol.encode_publish_done(done).unwrap()),
    ]),
  )
  assert_eq(publisher.take_notices(), [Publish(PublishDoneNotice(1UL, done))])
  assert_eq(
    publisher.receive(StreamOpened(FetchData(3UL), StreamId(60))),
    Ok([AbortSend(StreamId(60), 0x20UL)]),
  )
  assert_eq(publisher.state(), Active)
}

///|
fn fill_relative_parameters(
  groups_back : UInt64,
) -> Array[@protocol.MessageParameter] {
  [FillParameters([LocationFilter(RelativeStart(groups_back))])]
}

///|
fn fill_relative_object(
  group_id : UInt64,
  object_id : UInt64,
) -> @protocol.FetchObject {
  {
    group_id,
    subgroup_id: Some(0UL),
    object_id,
    publisher_priority: 0,
    datagram_forwarding: false,
    properties: b"",
    payload: b"fill",
  }
}

///|
test "publisher handles RelativeStart fill filters at UInt64 maximum" {
  let publisher = publisher_started()
  assert_true(
    publisher.send_object_datagram(
      StreamId(40),
      relative_filter_datagram(0xffffffffffffffffUL, 0UL),
    )
    is Ok(_),
  )
  ignore(publisher.take_notices())

  let valid_zero = accept_peer_filter_subscription(
    publisher,
    3UL,
    42,
    fill_relative_parameters(0UL),
  )
  match valid_zero {
    [
      SendChunk(StreamId(_), _),
      OpenStream(Unidirectional, FetchData(request_id)),
    ] => assert_eq(request_id, RequestId(3UL))
    _ => fail("expected a fill fetch stream for RelativeStart(0)")
  }
  ignore(publisher.receive(StreamOpened(FetchData(3UL), StreamId(58))).unwrap())
  assert_eq(
    publisher.send_fetch_object(
      RequestId(3UL),
      fill_relative_object(0xffffffffffffffffUL - 1UL, 0UL),
    ),
    Err(InvalidFetchRange),
  )
  assert_true(
    publisher.send_fetch_object(
      RequestId(3UL),
      fill_relative_object(0xffffffffffffffffUL, 0UL),
    )
    is Ok(_),
  )

  let valid = accept_peer_filter_subscription(
    publisher,
    5UL,
    44,
    fill_relative_parameters(2UL),
  )
  match valid {
    [
      SendChunk(StreamId(_), _),
      OpenStream(Unidirectional, FetchData(request_id)),
    ] => assert_eq(request_id, RequestId(5UL))
    _ => fail("expected a fill fetch stream for RelativeStart(2)")
  }
  ignore(publisher.receive(StreamOpened(FetchData(5UL), StreamId(60))).unwrap())
  assert_eq(
    publisher.send_fetch_object(
      RequestId(5UL),
      fill_relative_object(0xffffffffffffffffUL - 2UL, 0UL),
    ),
    Err(InvalidFetchRange),
  )
  assert_true(
    publisher.send_fetch_object(
      RequestId(5UL),
      fill_relative_object(0xffffffffffffffffUL - 1UL, 0UL),
    )
    is Ok(_),
  )
}

///|
test "publisher handles RelativeStart fill filters below UInt64 maximum" {
  let publisher = publisher_started()
  assert_true(
    publisher.send_object_datagram(
      StreamId(40),
      relative_filter_datagram(5UL, 0UL),
    )
    is Ok(_),
  )
  ignore(publisher.take_notices())

  let valid = accept_peer_filter_subscription(
    publisher,
    3UL,
    42,
    fill_relative_parameters(2UL),
  )
  match valid {
    [
      SendChunk(StreamId(_), _),
      OpenStream(Unidirectional, FetchData(request_id)),
    ] => assert_eq(request_id, RequestId(3UL))
    _ => fail("expected a fill fetch stream for RelativeStart(2)")
  }
  ignore(publisher.receive(StreamOpened(FetchData(3UL), StreamId(60))).unwrap())
  assert_eq(
    publisher.send_fetch_object(RequestId(3UL), fill_relative_object(3UL, 0UL)),
    Err(InvalidFetchRange),
  )
  assert_true(
    publisher.send_fetch_object(RequestId(3UL), fill_relative_object(4UL, 0UL))
    is Ok(_),
  )
}

///|
fn fill_test_empty_relative_fill_parameters() -> Array[
  @protocol.MessageParameter,
] {
  [FillParameters([LocationFilter(RelativeStart(0UL))])]
}

///|
test "local SUBSCRIBE with RelativeStart(0) fill range at UInt64 maximum accepts max group" {
  let subscriber = client_session_ready()
  let track = client_track(b"archive")
  let fill = fill_test_empty_relative_fill_parameters()
  let (subscription_id, _) = subscriber
    .subscribe_track(track, parameters=fill)
    .unwrap()
  let subscribe = @protocol.encode_subscribe({
    request_id: subscription_id.to_uint64(),
    track,
    parameters: fill,
  }).unwrap()
  assert_eq(
    subscriber.receive(StreamOpened(Request(subscription_id), StreamId(20))),
    Ok([SendChunk(StreamId(20), subscribe)]),
  )
  assert_eq(subscriber.receive(SendCompleted(StreamId(20), Sent)), Ok([]))
  ignore(subscriber.take_notices())
  let subscribe_ok = @protocol.SubscribeOkMessage::{
    track_alias: 1UL,
    parameters: [LargestObject(0xffffffffffffffffUL, 0UL)],
    properties: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_subscribe_ok(subscribe_ok).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscribeEstablishedNotice(subscription_id, 1UL)),
  ])

  let fill_object = fill_relative_object(0xffffffffffffffffUL, 0UL)
  let wire = @protocol.encode_fetch_header({
      request_id: subscription_id.to_uint64(),
    }) +
    @protocol.FetchDataEncoder::new(Ascending)
    .encode(FetchDataObject(fill_object))
    .unwrap()
  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(30), Unidirectional)),
    Ok([]),
  )
  assert_eq(subscriber.receive(StreamData(StreamId(30), wire)), Ok([]))
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(30))), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Fetch(FetchObjectReceivedNotice(subscription_id, fill_object)),
    Fetch(LocalFetchFinishedNotice(subscription_id)),
  ])

  let done = @protocol.PublishDoneMessage::{
    code: 0UL,
    stream_count: 1UL,
    reason: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(20), @protocol.encode_publish_done(done).unwrap()),
    ),
    Ok([SendFin(StreamId(20), b"")]),
  )
  assert_eq(subscriber.take_notices(), [
    Publish(PublishDoneNotice(subscription_id, done)),
  ])
  assert_eq(subscriber.receive(SendCompleted(StreamId(20), Sent)), Ok([]))
  ignore(subscriber.take_notices())

  assert_eq(
    subscriber.send_goaway({ uri: b"", timeout_ms: 0UL, }),
    Ok([
      SendChunk(
        StreamId(10),
        @protocol.encode_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap(),
      ),
    ]),
  )
  assert_eq(
    subscriber.receive(SendCompleted(StreamId(10), Sent)),
    Ok([CloseConnection(0UL, b"")]),
  )
  assert_eq(subscriber.state(), Closed)
}

///|
test "local SUBSCRIBE with valid RelativeStart fill range accepts fill objects" {
  let subscriber = client_session_ready()
  let track = client_track(b"archive")
  let fill = fill_relative_parameters(2UL)
  let (subscription_id, _) = subscriber
    .subscribe_track(track, parameters=fill)
    .unwrap()
  let subscribe = @protocol.encode_subscribe({
    request_id: subscription_id.to_uint64(),
    track,
    parameters: fill,
  }).unwrap()
  assert_eq(
    subscriber.receive(StreamOpened(Request(subscription_id), StreamId(20))),
    Ok([SendChunk(StreamId(20), subscribe)]),
  )
  assert_eq(subscriber.receive(SendCompleted(StreamId(20), Sent)), Ok([]))
  ignore(subscriber.take_notices())
  let subscribe_ok = @protocol.SubscribeOkMessage::{
    track_alias: 1UL,
    parameters: [LargestObject(0xffffffffffffffffUL, 0UL)],
    properties: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_subscribe_ok(subscribe_ok).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscribeEstablishedNotice(subscription_id, 1UL)),
  ])

  let object = fill_relative_object(0xffffffffffffffffUL - 1UL, 0UL)
  let wire = @protocol.encode_fetch_header({
      request_id: subscription_id.to_uint64(),
    }) +
    @protocol.FetchDataEncoder::new(Ascending)
    .encode(FetchDataObject(object))
    .unwrap()
  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(30), Unidirectional)),
    Ok([]),
  )
  assert_eq(subscriber.receive(StreamData(StreamId(30), wire)), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Fetch(FetchObjectReceivedNotice(subscription_id, object)),
  ])
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(30))), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Fetch(LocalFetchFinishedNotice(subscription_id)),
  ])
}

///|
fn fill_test_local_publish_update() -> Session raise {
  let publisher = publisher_announced()
  let fill = fill_test_parameters()
  let update = @protocol.encode_request_update(
    { request_id: 3UL, parameters: fill, },
    RequestStream,
  ).unwrap()
  assert_eq(publisher.receive(StreamData(StreamId(20), update)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionUpdateRequestedNotice(
        InboundRequestUpdate::new(0UL, 3UL, 20),
        fill,
        [],
      ),
    ),
  ])
  let update_ok = @protocol.RequestOkMessage::{
    parameters: [LargestObject(0UL, 0UL)],
    properties: b"",
  }
  assert_eq(
    publisher.accept_subscription_update(
      InboundRequestUpdate::new(0UL, 3UL, 20),
      update_ok,
    ),
    Ok([
      SendChunk(
        StreamId(20),
        @protocol.encode_request_ok(update_ok, RequestUpdate).unwrap(),
      ),
      OpenStream(Unidirectional, FetchData(3UL)),
    ]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionUpdateAcceptedNotice(
        InboundRequestUpdate::new(0UL, 3UL, 20),
        [],
      ),
    ),
  ])
  let header = @protocol.encode_fetch_header({ request_id: 3UL, })
  assert_eq(
    publisher.receive(StreamOpened(FetchData(3UL), StreamId(60))),
    Ok([SendChunk(StreamId(60), header)]),
  )
  publisher
}

///|
test "cancelling local PUBLISH stops its update-created fill fetch and releases drain" {
  let publisher = fill_test_local_publish_update()
  assert_eq(
    publisher.cancel_request(0UL),
    Ok([
      AbortSend(StreamId(60), 1UL),
      AbortSend(StreamId(20), 1UL),
      StopReceiving(StreamId(20), 1UL),
    ]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(LocalSubscriptionEndedNotice(0UL, 20, publisher_track())),
  ])
  assert_eq(
    publisher.receive(StreamOpened(FetchData(3UL), StreamId(62))),
    Ok([AbortSend(StreamId(62), 1UL)]),
  )
  assert_eq(
    publisher.send_goaway({ uri: b"", timeout_ms: 0UL, }),
    Ok([
      SendChunk(
        StreamId(10),
        @protocol.encode_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap(),
      ),
    ]),
  )
  assert_eq(
    publisher.receive(SendCompleted(StreamId(10), Sent)),
    Ok([CloseConnection(0UL, b"")]),
  )
  assert_eq(publisher.state(), Closed)
}

///|
test "resetting or stopping local PUBLISH aborts its update-created fill fetch" {
  let reset = fill_test_local_publish_update()
  assert_eq(
    reset.receive(StreamReset(StreamId(20), 7UL)),
    Ok([AbortSend(StreamId(20), 7UL), AbortSend(StreamId(60), 7UL)]),
  )
  assert_eq(reset.take_notices(), [
    Subscribe(LocalSubscriptionEndedNotice(0UL, 20, publisher_track())),
  ])
  assert_eq(
    reset.receive(StreamOpened(FetchData(3UL), StreamId(62))),
    Ok([AbortSend(StreamId(62), 7UL)]),
  )

  let stopped = fill_test_local_publish_update()
  assert_eq(
    stopped.receive(SendStopped(StreamId(20), 5UL)),
    Ok([
      AbortSend(StreamId(20), 5UL),
      StopReceiving(StreamId(20), 5UL),
      AbortSend(StreamId(60), 5UL),
    ]),
  )
  assert_eq(stopped.take_notices(), [
    Subscribe(LocalSubscriptionEndedNotice(0UL, 20, publisher_track())),
  ])
  assert_eq(
    stopped.receive(StreamOpened(FetchData(3UL), StreamId(62))),
    Ok([AbortSend(StreamId(62), 5UL)]),
  )
}

///|
test "GOAWAY timeout on local PUBLISH removes update-created fill fetch and allows drain" {
  let publisher = fill_test_local_publish_update()
  ignore(publisher.receive(Clock(0UL)))
  assert_eq(
    publisher.send_goaway({ uri: b"", timeout_ms: 0UL, }),
    Ok([
      SendChunk(
        StreamId(10),
        @protocol.encode_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap(),
      ),
    ]),
  )
  assert_eq(publisher.receive(SendCompleted(StreamId(10), Sent)), Ok([]))
  ignore(publisher.take_notices())
  assert_eq(publisher.state(), Draining)

  let goaway = @protocol.encode_goaway({ uri: b"", timeout_ms: 5UL, }).unwrap()
  assert_eq(publisher.receive(StreamData(StreamId(20), goaway)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Lifecycle(
      RequestGoAwayReceivedNotice(RequestId(0UL), StreamId(20), b"", 5UL),
    ),
  ])
  assert_eq(
    publisher.receive(Clock(5UL)),
    Ok([
      AbortSend(StreamId(20), 4UL),
      StopReceiving(StreamId(20), 4UL),
      AbortSend(StreamId(60), 4UL),
      CloseConnection(0UL, b""),
    ]),
  )
  assert_eq(publisher.state(), Closed)
}

///|
fn fill_test_object() -> @protocol.FetchObject {
  {
    group_id: 0UL,
    subgroup_id: Some(0UL),
    object_id: 0UL,
    publisher_priority: 0,
    datagram_forwarding: false,
    properties: b"",
    payload: b"fill",
  }
}

///|
fn fill_test_wire(request_id : UInt64, object : @protocol.FetchObject) -> Bytes {
  @protocol.encode_fetch_header({ request_id, }) +
  @protocol.FetchDataEncoder::new(Ascending)
  .encode(FetchDataObject(object))
  .unwrap()
}

///|
test "PUBLISH_DONE before initial fill FetchHeader completes drain and releases alias" {
  let subscriber = client_session_ready()
  let track = client_track(b"archive")
  let fill = fill_test_parameters()
  let (subscription_id, _) = subscriber
    .subscribe_track(track, parameters=fill)
    .unwrap()
  let subscribe = @protocol.encode_subscribe({
    request_id: subscription_id.to_uint64(),
    track,
    parameters: fill,
  }).unwrap()
  assert_eq(
    subscriber.receive(StreamOpened(Request(subscription_id), StreamId(20))),
    Ok([SendChunk(StreamId(20), subscribe)]),
  )
  let subscribe_ok = @protocol.SubscribeOkMessage::{
    track_alias: 1UL,
    parameters: [LargestObject(0UL, 1UL)],
    properties: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_subscribe_ok(subscribe_ok).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscribeEstablishedNotice(subscription_id, 1UL)),
  ])

  let done = @protocol.PublishDoneMessage::{
    code: 0UL,
    stream_count: 1UL,
    reason: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(20), @protocol.encode_publish_done(done).unwrap()),
    ),
    Ok([SendFin(StreamId(20), b"")]),
  )
  assert_eq(subscriber.take_notices(), [])

  let object = fill_test_object()
  let wire = fill_test_wire(subscription_id.to_uint64(), object)
  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(30), Unidirectional)),
    Ok([]),
  )
  assert_eq(subscriber.receive(StreamData(StreamId(30), wire)), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Fetch(FetchObjectReceivedNotice(subscription_id, object)),
  ])
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(30))), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Fetch(LocalFetchFinishedNotice(subscription_id)),
    Publish(PublishDoneNotice(subscription_id, done)),
  ])
  assert_eq(subscriber.state(), Active)

  let (next_id, _) = subscriber.subscribe_track(client_track(b"next")).unwrap()
  ignore(
    subscriber.receive(StreamOpened(Request(next_id), StreamId(32))).unwrap(),
  )
  ignore(subscriber.take_notices())
  let ok = @protocol.encode_subscribe_ok({
    track_alias: 1UL,
    parameters: [],
    properties: b"",
  }).unwrap()
  assert_eq(subscriber.receive(StreamData(StreamId(32), ok)), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscribeEstablishedNotice(next_id, 1UL)),
  ])
}

///|
test "PUBLISH_DONE before update fill FetchHeader completes completion and drain" {
  let subscriber = client_session_ready()
  let track = client_track(b"archive")
  let (subscription_id, _) = subscriber.subscribe_track(track).unwrap()
  let subscribe = @protocol.encode_subscribe({
    request_id: subscription_id.to_uint64(),
    track,
    parameters: [],
  }).unwrap()
  assert_eq(
    subscriber.receive(StreamOpened(Request(subscription_id), StreamId(20))),
    Ok([SendChunk(StreamId(20), subscribe)]),
  )
  let subscribe_ok = @protocol.SubscribeOkMessage::{
    track_alias: 1UL,
    parameters: [LargestObject(0UL, 1UL)],
    properties: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_subscribe_ok(subscribe_ok).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscribeEstablishedNotice(subscription_id, 1UL)),
  ])
  let (update_id, _) = subscriber
    .update_subscription(subscription_id, fill_test_parameters())
    .unwrap()
  let update_ok = @protocol.RequestOkMessage::{
    parameters: [],
    properties: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_request_ok(update_ok, RequestUpdate).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(
      LocalSubscriptionUpdateAcceptedNotice(
        subscription_id, update_id, update_ok,
      ),
    ),
  ])

  let done = @protocol.PublishDoneMessage::{
    code: 0UL,
    stream_count: 1UL,
    reason: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(20), @protocol.encode_publish_done(done).unwrap()),
    ),
    Ok([SendFin(StreamId(20), b"")]),
  )
  assert_eq(subscriber.take_notices(), [])

  let object = fill_test_object()
  let wire = fill_test_wire(update_id.to_uint64(), object)
  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(30), Unidirectional)),
    Ok([]),
  )
  assert_eq(subscriber.receive(StreamData(StreamId(30), wire)), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Fetch(FetchObjectReceivedNotice(update_id, object)),
  ])
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(30))), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Fetch(LocalFetchFinishedNotice(update_id)),
    Publish(PublishDoneNotice(subscription_id, done)),
  ])

  ignore(subscriber.receive(SendCompleted(StreamId(20), Sent)))
  ignore(subscriber.receive(SendCompleted(StreamId(20), Sent)))
  ignore(subscriber.receive(SendCompleted(StreamId(20), Sent)))
  ignore(subscriber.take_notices())
  assert_eq(
    subscriber.send_goaway({ uri: b"", timeout_ms: 0UL, }),
    Ok([
      SendChunk(
        StreamId(10),
        @protocol.encode_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap(),
      ),
    ]),
  )
  assert_eq(
    subscriber.receive(SendCompleted(StreamId(10), Sent)),
    Ok([CloseConnection(0UL, b"")]),
  )
  assert_eq(subscriber.state(), Closed)
}

///|
test "PUBLISH_DONE before peer PUBLISH update fill FetchHeader completes drain" {
  let subscriber = client_session_ready()
  let track = client_track(b"video")
  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(40), Bidirectional)),
    Ok([]),
  )
  ignore(
    subscriber
    .receive(
      StreamData(
        StreamId(40),
        @protocol.encode_publish({
          request_id: 1UL,
          track,
          track_alias: 1UL,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    )
    .unwrap(),
  )
  ignore(subscriber.take_notices())
  let publish_ok = @protocol.RequestOkMessage::{
    parameters: [],
    properties: b"",
  }
  assert_eq(
    subscriber.accept_publication(
      InboundRequest::new(1UL, 40),
      response=publish_ok,
    ),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_request_ok(publish_ok, Publish).unwrap(),
      ),
    ]),
  )
  ignore(subscriber.take_notices())
  let (update_id, _) = subscriber
    .update_subscription(RequestId(1UL), fill_test_parameters())
    .unwrap()
  assert_eq(update_id, RequestId(0UL))
  let update_ok = @protocol.RequestOkMessage::{
    parameters: [LargestObject(0UL, 0UL)],
    properties: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_request_ok(update_ok, RequestUpdate).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(
      LocalSubscriptionUpdateAcceptedNotice(
        RequestId(1UL),
        update_id,
        update_ok,
      ),
    ),
  ])
  let done = @protocol.PublishDoneMessage::{
    code: 0UL,
    stream_count: 1UL,
    reason: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(40), @protocol.encode_publish_done(done).unwrap()),
    ),
    Ok([SendFin(StreamId(40), b"")]),
  )
  assert_eq(subscriber.take_notices(), [])

  let object = fill_test_object()
  let wire = fill_test_wire(update_id.to_uint64(), object)
  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(34), Unidirectional)),
    Ok([]),
  )
  assert_eq(subscriber.receive(StreamData(StreamId(34), wire)), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Fetch(FetchObjectReceivedNotice(update_id, object)),
  ])
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(34))), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Fetch(LocalFetchFinishedNotice(update_id)),
    Publish(PublishDoneNotice(RequestId(1UL), done)),
  ])
  assert_eq(subscriber.state(), Active)
}

///|
test "PUBLISH_DONE before fill stream reset or drop completes drain" {
  for kind in [0UL, 1UL] {
    let subscriber = client_session_ready()
    let track = client_track(b"archive")
    let fill = fill_test_parameters()
    let (subscription_id, _) = subscriber
      .subscribe_track(track, parameters=fill)
      .unwrap()
    ignore(
      subscriber.receive(StreamOpened(Request(subscription_id), StreamId(20))),
    )
    ignore(subscriber.take_notices())
    let subscribe_ok = @protocol.SubscribeOkMessage::{
      track_alias: 1UL,
      parameters: [LargestObject(0UL, 1UL)],
      properties: b"",
    }
    ignore(
      subscriber.receive(
        StreamData(
          StreamId(20),
          @protocol.encode_subscribe_ok(subscribe_ok).unwrap(),
        ),
      ),
    )
    ignore(subscriber.take_notices())
    let done = @protocol.PublishDoneMessage::{
      code: 0UL,
      stream_count: 1UL,
      reason: b"",
    }
    ignore(
      subscriber.receive(
        StreamData(StreamId(20), @protocol.encode_publish_done(done).unwrap()),
      ),
    )
    ignore(subscriber.take_notices())

    assert_eq(
      subscriber.receive(InboundStreamStarted(StreamId(30), Unidirectional)),
      Ok([]),
    )
    assert_eq(
      subscriber.receive(
        StreamData(
          StreamId(30),
          @protocol.encode_fetch_header({
            request_id: subscription_id.to_uint64(),
          }),
        ),
      ),
      Ok([]),
    )
    if kind == 0UL {
      assert_eq(subscriber.receive(StreamReset(StreamId(30), 7UL)), Ok([]))
      assert_eq(subscriber.take_notices(), [
        Fetch(LocalFetchResetNotice(subscription_id, 30, 7UL)),
        Publish(PublishDoneNotice(subscription_id, done)),
      ])
    } else {
      assert_eq(
        subscriber.receive(StreamDropped(StreamId(30), EventQueueCount)),
        Ok([]),
      )
      assert_eq(subscriber.take_notices(), [
        Stream(StreamDroppedNotice(StreamId(30), EventQueueCount)),
        Publish(PublishDoneNotice(subscription_id, done)),
      ])
    }
    assert_eq(subscriber.state(), Active)
  }
}

///|
test "PUBLISH_DONE rejects a late fill FetchHeader beyond the announced stream count" {
  let subscriber = client_session_ready()
  let track = client_track(b"archive")
  let fill = fill_test_parameters()
  let (subscription_id, _) = subscriber
    .subscribe_track(track, parameters=fill)
    .unwrap()
  ignore(
    subscriber.receive(StreamOpened(Request(subscription_id), StreamId(20))),
  )
  ignore(subscriber.take_notices())
  let subscribe_ok = @protocol.SubscribeOkMessage::{
    track_alias: 1UL,
    parameters: [LargestObject(0UL, 1UL)],
    properties: b"",
  }
  ignore(
    subscriber.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_subscribe_ok(subscribe_ok).unwrap(),
      ),
    ),
  )
  ignore(subscriber.take_notices())

  let subgroup = @protocol.SubgroupHeader::{
    track_alias: 1UL,
    group_id: 0UL,
    subgroup_id_mode: Zero,
    publisher_priority: None,
    end_of_group: true,
    first_object: true,
    has_properties: false,
  }
  let frame = client_object(0UL, b"active")
  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(30), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_subgroup_stream(subgroup, [frame]).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Object(ObjectReceivedNotice(subscription_id, 30, track, subgroup, [frame])),
  ])

  let done = @protocol.PublishDoneMessage::{
    code: 0UL,
    stream_count: 1UL,
    reason: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(20), @protocol.encode_publish_done(done).unwrap()),
    ),
    Ok([SendFin(StreamId(20), b"")]),
  )
  assert_eq(subscriber.take_notices(), [])

  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(32), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(32),
        @protocol.encode_fetch_header({
          request_id: subscription_id.to_uint64(),
        }),
      ),
    ),
    Ok([StopReceiving(StreamId(32), 3UL)]),
  )
  assert_eq(subscriber.receive(StreamData(StreamId(32), b"late")), Ok([]))
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(32))), Ok([]))

  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(30))), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Object(GroupFinishedNotice(subscription_id, 0UL)),
    Object(ObjectStreamFinishedNotice(subscription_id, 30)),
    Publish(PublishDoneNotice(subscription_id, done)),
  ])
  assert_eq(subscriber.state(), Active)

  let (next_id, _) = subscriber.subscribe_track(client_track(b"next")).unwrap()
  ignore(
    subscriber.receive(StreamOpened(Request(next_id), StreamId(34))).unwrap(),
  )
  ignore(subscriber.take_notices())
  let next_ok = @protocol.encode_subscribe_ok({
    track_alias: 1UL,
    parameters: [],
    properties: b"",
  }).unwrap()
  assert_eq(subscriber.receive(StreamData(StreamId(34), next_ok)), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscribeEstablishedNotice(next_id, 1UL)),
  ])
}

///|
test "PUBLISH_DONE discards a fill fetch that arrives after drain completion" {
  let subscriber = client_session_ready()
  let track = client_track(b"archive")
  let fill = fill_test_parameters()
  let (subscription_id, _) = subscriber
    .subscribe_track(track, parameters=fill)
    .unwrap()
  ignore(
    subscriber.receive(StreamOpened(Request(subscription_id), StreamId(20))),
  )
  ignore(subscriber.take_notices())
  let subscribe_ok = @protocol.SubscribeOkMessage::{
    track_alias: 1UL,
    parameters: [LargestObject(0UL, 1UL)],
    properties: b"",
  }
  ignore(
    subscriber.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_subscribe_ok(subscribe_ok).unwrap(),
      ),
    ),
  )
  ignore(subscriber.take_notices())
  let done = @protocol.PublishDoneMessage::{
    code: 0UL,
    stream_count: 0UL,
    reason: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(20), @protocol.encode_publish_done(done).unwrap()),
    ),
    Ok([SendFin(StreamId(20), b"")]),
  )
  assert_eq(subscriber.take_notices(), [
    Publish(PublishDoneNotice(subscription_id, done)),
  ])

  let object = fill_test_object()
  let wire = fill_test_wire(subscription_id.to_uint64(), object)
  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(30), Unidirectional)),
    Ok([]),
  )
  assert_eq(subscriber.receive(StreamData(StreamId(30), wire)), Ok([]))
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(30))), Ok([]))
  assert_eq(subscriber.take_notices(), [])
  assert_eq(subscriber.state(), Active)
}

///|
test "peer fill fetch exposes bounds and serves range end markers" {
  let publisher = fill_test_peer_initial_fill_subscription()
  assert_eq(
    publisher.fill_fetch_bounds(RequestId(3UL)),
    Some(({ group: 0UL, object: 0UL, }, { group: 0UL, object: 1UL, })),
  )
  assert_eq(publisher.fill_fetch_bounds(RequestId(1UL)), None)

  let header = @protocol.encode_fetch_header({ request_id: 3UL, })
  assert_eq(
    publisher.receive(StreamOpened(FetchData(3UL), StreamId(60))),
    Ok([SendChunk(StreamId(60), header)]),
  )
  let object = fill_test_object()
  assert_eq(
    publisher.send_fetch_object(RequestId(3UL), object),
    Ok([
      SendChunk(
        StreamId(60),
        @protocol.FetchDataEncoder::new(Ascending)
        .encode(FetchDataObject(object))
        .unwrap(),
      ),
    ]),
  )
  let marker = @protocol.FetchRangeEnd::{
    group_id: 0UL,
    object_id: 0UL,
    kind: EndOfUnknownRange,
  }
  assert_eq(
    publisher.send_fetch_range_end(RequestId(3UL), marker),
    Ok([
      SendChunk(
        StreamId(60),
        @protocol.FetchDataEncoder::new(Ascending)
        .encode(FetchDataRangeEnd(marker))
        .unwrap(),
      ),
    ]),
  )
  assert_eq(
    publisher.finish_fetch(RequestId(3UL)),
    Ok([SendFin(StreamId(60), b"")]),
  )
  assert_eq(
    publisher.send_fetch_range_end(RequestId(3UL), marker),
    Err(UnknownStream),
  )
  assert_eq(
    publisher.send_fetch_object(RequestId(3UL), object),
    Err(UnknownStream),
  )
}

///|
test "fill_fetch_bounds reports peer update fills but not local fills" {
  let publisher = fill_test_peer_update_fill_subscription()
  assert_eq(
    publisher.fill_fetch_bounds(RequestId(3UL)),
    Some(({ group: 0UL, object: 0UL, }, { group: 0UL, object: 1UL, })),
  )
  assert_eq(publisher.fill_fetch_bounds(RequestId(1UL)), None)

  let subscriber = client_session_ready()
  let fill = fill_test_parameters()
  let (subscription_id, _) = subscriber
    .subscribe_track(client_track(b"archive"), parameters=fill)
    .unwrap()
  assert_eq(subscriber.fill_fetch_bounds(subscription_id), None)
  assert_eq(subscriber.fill_fetch_bounds(RequestId(99UL)), None)
}

///|
test "FILL_PARAMETERS LOCATION_FILTER takes precedence over subscription LOCATION_FILTER" {
  let publisher = publisher_announced()
  ignore(
    publisher.set_largest_published_location(RequestId(0UL), 5UL, 3UL).unwrap(),
  )
  let subscription_filter = @protocol.LocationFilter(AbsoluteStart(0UL, 0UL))
  let fill_filter = @protocol.LocationFilter(AbsoluteStart(4UL, 2UL))
  let fill = @protocol.FillParameters([fill_filter])
  let actions = accept_peer_filter_subscription(publisher, 3UL, 42, [
    subscription_filter, fill,
  ])
  assert_true(
    actions.contains(OpenStream(Unidirectional, FetchData(RequestId(3UL)))),
  )
  assert_eq(
    publisher.fill_fetch_bounds(RequestId(3UL)),
    Some(({ group: 4UL, object: 2UL, }, { group: 5UL, object: 4UL, })),
  )
}

///|
test "local REQUEST_UPDATE fill stream opened before REQUEST_OK is accepted" {
  let subscriber = client_session_ready()
  let track = client_track(b"archive")
  let fill = fill_test_parameters()
  let (subscription_id, _) = subscriber.subscribe_track(track).unwrap()
  let subscribe = @protocol.encode_subscribe({
    request_id: subscription_id.to_uint64(),
    track,
    parameters: [],
  }).unwrap()
  assert_eq(
    subscriber.receive(StreamOpened(Request(subscription_id), StreamId(20))),
    Ok([SendChunk(StreamId(20), subscribe)]),
  )
  let subscribe_ok = @protocol.SubscribeOkMessage::{
    track_alias: 1UL,
    parameters: [LargestObject(0UL, 1UL)],
    properties: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_subscribe_ok(subscribe_ok).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscribeEstablishedNotice(subscription_id, 1UL)),
  ])
  let (update_id, actions) = subscriber
    .update_subscription(subscription_id, fill)
    .unwrap()
  assert_eq(actions, [
    SendChunk(StreamId(20), request_update_bytes(update_id, fill)),
  ])

  let object = fill_test_object()
  let wire = fill_test_wire(update_id.to_uint64(), object)
  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(30), Unidirectional)),
    Ok([]),
  )
  assert_eq(subscriber.receive(StreamData(StreamId(30), wire)), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Fetch(FetchObjectReceivedNotice(update_id, object)),
  ])
  assert_eq(subscriber.state(), Active)

  let update_ok = @protocol.RequestOkMessage::{
    parameters: [],
    properties: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_request_ok(update_ok, RequestUpdate).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(
      LocalSubscriptionUpdateAcceptedNotice(
        subscription_id, update_id, update_ok,
      ),
    ),
  ])
  assert_eq(subscriber.state(), Active)
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(30))), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Fetch(LocalFetchFinishedNotice(update_id)),
  ])
}

///|
test "local REQUEST_UPDATE fill range resolves from REQUEST_OK before stream open" {
  let subscriber = client_session_ready()
  let track = client_track(b"archive")
  let fill = fill_test_parameters()
  let (subscription_id, _) = subscriber.subscribe_track(track).unwrap()
  let subscribe = @protocol.encode_subscribe({
    request_id: subscription_id.to_uint64(),
    track,
    parameters: [],
  }).unwrap()
  assert_eq(
    subscriber.receive(StreamOpened(Request(subscription_id), StreamId(20))),
    Ok([SendChunk(StreamId(20), subscribe)]),
  )
  let subscribe_ok = @protocol.SubscribeOkMessage::{
    track_alias: 1UL,
    parameters: [LargestObject(0UL, 1UL)],
    properties: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_subscribe_ok(subscribe_ok).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(subscriber.take_notices())
  let (update_id, _) = subscriber
    .update_subscription(subscription_id, fill)
    .unwrap()
  let update_ok = @protocol.RequestOkMessage::{
    parameters: [LargestObject(0UL, 0UL)],
    properties: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_request_ok(update_ok, RequestUpdate).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(subscriber.take_notices())

  let outside = @protocol.FetchObject::{
    group_id: 0UL,
    subgroup_id: Some(0UL),
    object_id: 1UL,
    publisher_priority: 0,
    datagram_forwarding: false,
    properties: b"",
    payload: b"fill",
  }
  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(30), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(30), fill_test_wire(update_id.to_uint64(), outside)),
    ),
    Ok([CloseConnection(3UL, b"")]),
  )
  assert_eq(subscriber.state(), Closed)
}

///|
test "rejected local REQUEST_UPDATE drops only that fill fetch" {
  let subscriber = client_session_ready()
  let track = client_track(b"archive")
  let fill = fill_test_parameters()
  let (subscription_id, _) = subscriber
    .subscribe_track(track, parameters=fill)
    .unwrap()
  let subscribe = @protocol.encode_subscribe({
    request_id: subscription_id.to_uint64(),
    track,
    parameters: fill,
  }).unwrap()
  assert_eq(
    subscriber.receive(StreamOpened(Request(subscription_id), StreamId(20))),
    Ok([SendChunk(StreamId(20), subscribe)]),
  )
  let subscribe_ok = @protocol.SubscribeOkMessage::{
    track_alias: 1UL,
    parameters: [LargestObject(0UL, 1UL)],
    properties: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_subscribe_ok(subscribe_ok).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(subscriber.take_notices())
  let (update_id, _) = subscriber
    .update_subscription(subscription_id, fill)
    .unwrap()
  let object = fill_test_object()

  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(30), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(30), fill_test_wire(update_id.to_uint64(), object)),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Fetch(FetchObjectReceivedNotice(update_id, object)),
  ])

  let error = @protocol.RequestErrorMessage::{
    code: 0x20UL,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(20), @protocol.encode_request_error(error).unwrap()),
    ),
    Ok([StopReceiving(StreamId(30), 0x20UL)]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(
      LocalSubscriptionUpdateRejectedNotice(subscription_id, update_id, error),
    ),
  ])

  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(32), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(32), fill_test_wire(update_id.to_uint64(), object)),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [])
  assert_eq(subscriber.state(), Active)

  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(34), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(34),
        fill_test_wire(subscription_id.to_uint64(), object),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Fetch(FetchObjectReceivedNotice(subscription_id, object)),
  ])
  assert_eq(subscriber.state(), Active)
}

///|
test "cancelling subscription before REQUEST_OK drops provisional update fill fetch" {
  let subscriber = client_session_ready()
  let track = client_track(b"archive")
  let fill = fill_test_parameters()
  let (subscription_id, _) = subscriber.subscribe_track(track).unwrap()
  let subscribe = @protocol.encode_subscribe({
    request_id: subscription_id.to_uint64(),
    track,
    parameters: [],
  }).unwrap()
  assert_eq(
    subscriber.receive(StreamOpened(Request(subscription_id), StreamId(20))),
    Ok([SendChunk(StreamId(20), subscribe)]),
  )
  let subscribe_ok = @protocol.SubscribeOkMessage::{
    track_alias: 1UL,
    parameters: [LargestObject(0UL, 1UL)],
    properties: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_subscribe_ok(subscribe_ok).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(subscriber.take_notices())
  let (update_id, _) = subscriber
    .update_subscription(subscription_id, fill)
    .unwrap()

  assert_eq(
    subscriber.cancel_request(subscription_id),
    Ok([AbortSend(StreamId(20), 1UL), StopReceiving(StreamId(20), 1UL)]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscriptionEndedNotice(subscription_id, 20, track)),
  ])

  let object = fill_test_object()
  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(30), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(30), fill_test_wire(update_id.to_uint64(), object)),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [])
  assert_eq(subscriber.state(), Active)
}

///|
test "rejected local REQUEST_UPDATE before stream open drops only that fill fetch" {
  let subscriber = client_session_ready()
  let track = client_track(b"archive")
  let fill = fill_test_parameters()
  let (subscription_id, _) = subscriber
    .subscribe_track(track, parameters=fill)
    .unwrap()
  let subscribe = @protocol.encode_subscribe({
    request_id: subscription_id.to_uint64(),
    track,
    parameters: fill,
  }).unwrap()
  assert_eq(
    subscriber.receive(StreamOpened(Request(subscription_id), StreamId(20))),
    Ok([SendChunk(StreamId(20), subscribe)]),
  )
  let subscribe_ok = @protocol.SubscribeOkMessage::{
    track_alias: 1UL,
    parameters: [LargestObject(0UL, 1UL)],
    properties: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_subscribe_ok(subscribe_ok).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(subscriber.take_notices())
  let (update_id, _) = subscriber
    .update_subscription(subscription_id, fill)
    .unwrap()
  let error = @protocol.RequestErrorMessage::{
    code: 0x20UL,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(20), @protocol.encode_request_error(error).unwrap()),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(
      LocalSubscriptionUpdateRejectedNotice(subscription_id, update_id, error),
    ),
  ])

  let object = fill_test_object()
  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(32), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(32), fill_test_wire(update_id.to_uint64(), object)),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [])
  assert_eq(subscriber.state(), Active)

  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(34), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(34),
        fill_test_wire(subscription_id.to_uint64(), object),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Fetch(FetchObjectReceivedNotice(subscription_id, object)),
  ])
  assert_eq(subscriber.state(), Active)
}

///|
test "PUBLISH_DONE before REQUEST_OK discards unopened update fill fetch" {
  let subscriber = client_session_ready()
  let track = client_track(b"archive")
  let fill = fill_test_parameters()
  let (subscription_id, _) = subscriber.subscribe_track(track).unwrap()
  let subscribe = @protocol.encode_subscribe({
    request_id: subscription_id.to_uint64(),
    track,
    parameters: [],
  }).unwrap()
  assert_eq(
    subscriber.receive(StreamOpened(Request(subscription_id), StreamId(20))),
    Ok([SendChunk(StreamId(20), subscribe)]),
  )
  let subscribe_ok = @protocol.SubscribeOkMessage::{
    track_alias: 1UL,
    parameters: [LargestObject(0UL, 1UL)],
    properties: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_subscribe_ok(subscribe_ok).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(subscriber.take_notices())
  let (update_id, _) = subscriber
    .update_subscription(subscription_id, fill)
    .unwrap()
  let done = @protocol.PublishDoneMessage::{
    code: 0UL,
    stream_count: 0UL,
    reason: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(20), @protocol.encode_publish_done(done).unwrap()),
    ),
    Ok([SendFin(StreamId(20), b"")]),
  )
  assert_eq(subscriber.take_notices(), [
    Publish(PublishDoneNotice(subscription_id, done)),
  ])

  let object = fill_test_object()
  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(30), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(30), fill_test_wire(update_id.to_uint64(), object)),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [])
  assert_eq(subscriber.state(), Active)
}

///|
test "PUBLISH_DONE before REQUEST_OK stops open update fill stream" {
  let subscriber = client_session_ready()
  let track = client_track(b"archive")
  let fill = fill_test_parameters()
  let (subscription_id, _) = subscriber.subscribe_track(track).unwrap()
  let subscribe = @protocol.encode_subscribe({
    request_id: subscription_id.to_uint64(),
    track,
    parameters: [],
  }).unwrap()
  assert_eq(
    subscriber.receive(StreamOpened(Request(subscription_id), StreamId(20))),
    Ok([SendChunk(StreamId(20), subscribe)]),
  )
  let subscribe_ok = @protocol.SubscribeOkMessage::{
    track_alias: 1UL,
    parameters: [LargestObject(0UL, 1UL)],
    properties: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_subscribe_ok(subscribe_ok).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(subscriber.take_notices())
  let (update_id, _) = subscriber
    .update_subscription(subscription_id, fill)
    .unwrap()
  let object = fill_test_object()
  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(30), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(30), fill_test_wire(update_id.to_uint64(), object)),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Fetch(FetchObjectReceivedNotice(update_id, object)),
  ])

  let done = @protocol.PublishDoneMessage::{
    code: 0UL,
    stream_count: 1UL,
    reason: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(20), @protocol.encode_publish_done(done).unwrap()),
    ),
    Ok([SendFin(StreamId(20), b"")]),
  )
  assert_eq(subscriber.take_notices(), [])
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(30))), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Fetch(LocalFetchFinishedNotice(update_id)),
    Publish(PublishDoneNotice(subscription_id, done)),
  ])
  assert_eq(subscriber.state(), Active)
}

///|
test "SUBSCRIBE_OK without LARGEST_OBJECT keeps the fill fetch and accepts a fill stream" {
  let client = client_session_ready()
  let track = client_track(b"archive")
  let fill = @protocol.FillParameters([LocationFilter(AbsoluteStart(0UL, 0UL))])
  let (subscription_id, _) = client
    .subscribe_track(track, parameters=[fill])
    .unwrap()
  ignore(
    client
    .receive(StreamOpened(Request(subscription_id), StreamId(20)))
    .unwrap(),
  )
  let response = @protocol.SubscribeOkMessage::{
    track_alias: 1UL,
    parameters: [],
    properties: b"",
  }
  assert_eq(
    client.receive(
      StreamData(StreamId(20), @protocol.encode_subscribe_ok(response).unwrap()),
    ),
    Ok([]),
  )
  ignore(client.take_notices())
  assert_eq(client.state(), Active)

  let object = @protocol.FetchObject::{
    group_id: 0UL,
    subgroup_id: Some(0UL),
    object_id: 0UL,
    publisher_priority: 0,
    datagram_forwarding: false,
    properties: b"",
    payload: b"fill",
  }
  let wire = @protocol.encode_fetch_header({
      request_id: subscription_id.to_uint64(),
    }) +
    @protocol.FetchDataEncoder::new(Ascending)
    .encode(FetchDataObject(object))
    .unwrap()
  assert_eq(
    client.receive(InboundStreamStarted(StreamId(30), Unidirectional)),
    Ok([]),
  )
  assert_eq(client.receive(StreamData(StreamId(30), wire)), Ok([]))
  assert_eq(client.take_notices(), [
    Fetch(FetchObjectReceivedNotice(subscription_id, object)),
  ])
  assert_eq(client.receive(InboundStreamFinished(StreamId(30))), Ok([]))
  assert_eq(client.take_notices(), [
    Fetch(LocalFetchFinishedNotice(subscription_id)),
  ])
}

///|
test "a fill stream restores the subscription fill fetch when it was discarded" {
  let client = client_session_ready()
  let track = client_track(b"archive")
  let fill = @protocol.FillParameters([LocationFilter(AbsoluteStart(0UL, 0UL))])
  let (subscription_id, _) = client
    .subscribe_track(track, parameters=[fill])
    .unwrap()
  ignore(
    client
    .receive(StreamOpened(Request(subscription_id), StreamId(20)))
    .unwrap(),
  )
  let response = @protocol.SubscribeOkMessage::{
    track_alias: 1UL,
    parameters: [],
    properties: b"",
  }
  assert_eq(
    client.receive(
      StreamData(StreamId(20), @protocol.encode_subscribe_ok(response).unwrap()),
    ),
    Ok([]),
  )
  ignore(client.take_notices())
  ignore(
    client.requests.remove_record(
      FetchRecord(subscription_id),
      client.config.max_completed_requests,
    ),
  )

  let object = @protocol.FetchObject::{
    group_id: 0UL,
    subgroup_id: Some(0UL),
    object_id: 0UL,
    publisher_priority: 0,
    datagram_forwarding: false,
    properties: b"",
    payload: b"fill",
  }
  let wire = @protocol.encode_fetch_header({
      request_id: subscription_id.to_uint64(),
    }) +
    @protocol.FetchDataEncoder::new(Ascending)
    .encode(FetchDataObject(object))
    .unwrap()
  assert_eq(
    client.receive(InboundStreamStarted(StreamId(30), Unidirectional)),
    Ok([]),
  )
  assert_eq(client.receive(StreamData(StreamId(30), wire)), Ok([]))
  assert_eq(client.take_notices(), [
    Fetch(FetchObjectReceivedNotice(subscription_id, object)),
  ])
  assert_eq(client.receive(InboundStreamFinished(StreamId(30))), Ok([]))
  assert_eq(client.take_notices(), [
    Fetch(LocalFetchFinishedNotice(subscription_id)),
  ])
}

///|
test "REQUEST_UPDATE_OK without LARGEST_OBJECT keeps its fill fetch" {
  let subscriber = client_session_ready()
  let track = client_track(b"archive")
  let (subscription_id, _) = subscriber.subscribe_track(track).unwrap()
  ignore(
    subscriber
    .receive(StreamOpened(Request(subscription_id), StreamId(20)))
    .unwrap(),
  )
  let subscribe_ok = @protocol.SubscribeOkMessage::{
    track_alias: 1UL,
    parameters: [],
    properties: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_subscribe_ok(subscribe_ok).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(subscriber.take_notices())
  let (update_id, _) = subscriber
    .update_subscription(subscription_id, fill_test_parameters())
    .unwrap()
  let update_ok = @protocol.RequestOkMessage::{
    parameters: [],
    properties: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_request_ok(update_ok, RequestUpdate).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(subscriber.take_notices())
  let object = @protocol.FetchObject::{
    group_id: 0UL,
    subgroup_id: Some(0UL),
    object_id: 0UL,
    publisher_priority: 0,
    datagram_forwarding: false,
    properties: b"",
    payload: b"fill",
  }
  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(30), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(30), fill_test_wire(update_id.to_uint64(), object)),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Fetch(FetchObjectReceivedNotice(update_id, object)),
  ])
}

///|
fn fill_group_order_publisher(
  parameters : Array[@protocol.MessageParameter],
) -> Session raise {
  let publisher = publisher_announced()
  ignore(
    publisher.set_largest_published_location(RequestId(0UL), 1UL, 0UL).unwrap(),
  )
  let actions = accept_peer_filter_subscription(publisher, 3UL, 42, parameters)
  assert_true(
    actions.contains(OpenStream(Unidirectional, FetchData(RequestId(3UL)))),
  )
  ignore(
    publisher
    .receive(StreamOpened(FetchData(RequestId(3UL)), StreamId(60)))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  publisher
}

///|
fn fill_fetch_object(group_id : UInt64) -> @protocol.FetchObject {
  { ..fill_test_object(), group_id, }
}

///|
test "fill fetch inherits GroupOrder from its subscription" {
  let publisher = fill_group_order_publisher([
    GroupOrder(Descending),
    FillParameters([LocationFilter(AbsoluteStart(0UL, 0UL))]),
  ])
  assert_true(
    publisher.send_fetch_object(RequestId(3UL), fill_fetch_object(1UL)) is Ok(_),
  )
  assert_true(
    publisher.send_fetch_object(RequestId(3UL), fill_fetch_object(0UL)) is Ok(_),
  )
}

///|
test "fill fetch encodes ascending when the subscription has no GroupOrder" {
  let publisher = fill_group_order_publisher([
    FillParameters([LocationFilter(AbsoluteStart(0UL, 0UL))]),
  ])
  assert_true(
    publisher.send_fetch_object(RequestId(3UL), fill_fetch_object(1UL)) is Ok(_),
  )
  assert_true(
    publisher.send_fetch_object(RequestId(3UL), fill_fetch_object(0UL))
    is Err(Encoding(_)),
  )
}

///|
test "inner FILL_PARAMETERS GroupOrder overrides the subscription order" {
  let publisher = fill_group_order_publisher([
    GroupOrder(Ascending),
    FillParameters([
      LocationFilter(AbsoluteStart(0UL, 0UL)),
      GroupOrder(Descending),
    ]),
  ])
  assert_true(
    publisher.send_fetch_object(RequestId(3UL), fill_fetch_object(1UL)) is Ok(_),
  )
  assert_true(
    publisher.send_fetch_object(RequestId(3UL), fill_fetch_object(0UL)) is Ok(_),
  )
}
