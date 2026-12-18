///|
test "SUBSCRIBE with FILL_PARAMETERS accepts a fill fetch stream" {
  let client = client_session_ready()
  let track = client_track(b"archive")
  let fill = @protocol.MessageParameter::{
    kind: 0x23UL,
    value: FillParameters([
      { kind: 0x21UL, value: LocationFilter(AbsoluteStart(0UL, 0UL)), },
    ]),
  }
  let (subscription_id, actions) = client
    .subscribe_track(track, parameters=[fill])
    .unwrap()
  assert_eq(actions, [OpenStream(Bidirectional, Request(subscription_id))])
  assert_eq(
    client.receive(StreamOpened(Request(subscription_id), 20)),
    Ok([
      SendChunk(
        20,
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
    parameters: [{ kind: 0x09UL, value: Location(0UL, 1UL), }],
    properties: b"",
  }
  assert_eq(
    client.receive(
      StreamData(20, @protocol.encode_subscribe_ok(response).unwrap()),
    ),
    Ok([]),
  )
  assert_eq(client.take_notices(), [
    LocalSubscribeEstablished(subscription_id, 1UL),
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
  assert_eq(client.receive(InboundStreamStarted(30, Unidirectional)), Ok([]))
  assert_eq(client.receive(StreamData(30, wire)), Ok([]))
  assert_eq(client.take_notices(), [
    FetchObjectReceived(subscription_id, object),
  ])

  assert_eq(client.receive(InboundStreamFinished(30)), Ok([]))
  assert_eq(client.take_notices(), [LocalFetchFinished(subscription_id)])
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

  let fill = @protocol.MessageParameter::{
    kind: 0x23UL,
    value: FillParameters([
      { kind: 0x21UL, value: LocationFilter(AbsoluteStart(0UL, 0UL)), },
    ]),
  }
  let subscribe = @protocol.encode_subscribe({
    request_id: 3UL,
    track: publisher_track(),
    parameters: [fill],
  }).unwrap()
  ignore(publisher.receive(InboundStreamStarted(42, Bidirectional)).unwrap())
  ignore(publisher.take_notices())
  assert_eq(publisher.receive(StreamData(42, subscribe)), Ok([]))
  assert_eq(publisher.take_notices(), [
    PeerSubscriptionRequested(
      @session.InboundRequest::new(3UL, 42),
      publisher_track(),
    ),
  ])

  let response = @protocol.encode_subscribe_ok({
    track_alias: 1UL,
    parameters: [{ kind: 0x09UL, value: Location(0UL, 0UL), }],
    properties: b"",
  }).unwrap()
  assert_eq(
    publisher.accept_subscription(@session.InboundRequest::new(3UL, 42)),
    Ok([SendChunk(42, response), OpenStream(Unidirectional, FetchData(3UL))]),
  )
  assert_eq(publisher.take_notices(), [
    PeerSubscriptionAccepted(@session.InboundRequest::new(3UL, 42), 1UL),
  ])

  assert_eq(
    publisher.receive(StreamOpened(FetchData(3UL), 60)),
    Ok([SendChunk(60, @protocol.encode_fetch_header({ request_id: 3UL, }))]),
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
  assert_eq(publisher.finish_fetch(3UL), Ok([SendFin(60, b"")]))
}
