///|
fn test_reserved_error() -> @protocol.RequestErrorMessage {
  @protocol.RequestErrorMessage::does_not_exist()
}

///|
fn reserved_track_for_test() -> @protocol.TrackName {
  { namespace_fields: [b"."], name: b"video", }
}

///|
fn session_track_for_test() -> @protocol.TrackName {
  { namespace_fields: [b".session"], name: b"video", }
}

///|
fn reserved_namespace_for_test() -> @protocol.TrackNamespace {
  { fields: [b"."], }
}

///|
fn session_namespace_for_test() -> @protocol.TrackNamespace {
  { fields: [b".session"], }
}

///|
fn expect_does_not_exist_fin(
  actions : Array[SessionAction],
  stream : Int64,
) -> Unit raise {
  assert_eq(actions, [
    SendFin(
      StreamId(stream),
      @protocol.encode_request_error(test_reserved_error()).unwrap(),
    ),
  ])
}

///|
test "inbound SUBSCRIBE referencing a reserved namespace is rejected with DOES_NOT_EXIST" {
  let server = server_session_ready()
  ignore(server.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  let actions = server
    .receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe({
          request_id: 2UL,
          track: reserved_track_for_test(),
          parameters: [],
        }).unwrap(),
      ),
    )
    .unwrap()
  expect_does_not_exist_fin(actions, 40)
  assert_eq(server.take_notices(), [
    Subscribe(PeerSubscriptionRejectedNotice(InboundRequest::new(2UL, 40))),
  ])
}

///|
test "inbound FETCH referencing a reserved namespace is rejected with DOES_NOT_EXIST" {
  let server = server_session_ready()
  ignore(server.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  let actions = server
    .receive(
      StreamData(
        StreamId(40),
        @protocol.encode_fetch({
          request_id: 2UL,
          track: session_track_for_test(),
          parameters: [],
        }).unwrap(),
      ),
    )
    .unwrap()
  expect_does_not_exist_fin(actions, 40)
  assert_eq(server.take_notices(), [
    Fetch(
      PeerFetchRejectedNotice(
        InboundRequest::new(2UL, 40),
        test_reserved_error(),
      ),
    ),
  ])
}

///|
test "inbound SUBSCRIBE_TRACKS referencing a reserved prefix is rejected with DOES_NOT_EXIST" {
  let server = server_session_ready()
  ignore(server.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  let actions = server
    .receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe_tracks({
          request_id: 2UL,
          track_namespace: reserved_namespace_for_test(),
          parameters: [],
        }).unwrap(),
      ),
    )
    .unwrap()
  expect_does_not_exist_fin(actions, 40)
  assert_eq(server.take_notices(), [
    SubscribeTracks(
      PeerSubscribeTracksRejectedNotice(
        InboundRequest::new(2UL, 40),
        test_reserved_error(),
      ),
    ),
  ])
}

///|
test "inbound SUBSCRIBE_NAMESPACE referencing a reserved prefix is rejected with DOES_NOT_EXIST" {
  let server = server_session_ready()
  ignore(server.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  let actions = server
    .receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe_namespace({
          request_id: 2UL,
          track_namespace: session_namespace_for_test(),
          parameters: [],
        }).unwrap(),
      ),
    )
    .unwrap()
  expect_does_not_exist_fin(actions, 40)
  assert_eq(server.take_notices(), [
    Namespace(
      PeerNamespaceSubscriptionRejectedNotice(
        InboundRequest::new(2UL, 40),
        test_reserved_error(),
      ),
    ),
  ])
}

///|
test "inbound PUBLISH referencing a reserved namespace is rejected with DOES_NOT_EXIST" {
  let server = server_session_ready()
  ignore(server.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  let actions = server
    .receive(
      StreamData(
        StreamId(40),
        @protocol.encode_publish({
          request_id: 2UL,
          track: reserved_track_for_test(),
          track_alias: 1UL,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    )
    .unwrap()
  expect_does_not_exist_fin(actions, 40)
  assert_eq(server.take_notices(), [
    Publish(
      PeerPublicationRejectedNotice(
        InboundRequest::new(2UL, 40),
        test_reserved_error(),
      ),
    ),
  ])
}

///|
test "inbound TRACK_STATUS referencing a reserved namespace is rejected with DOES_NOT_EXIST" {
  let server = server_session_ready()
  ignore(server.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  let actions = server
    .receive(
      StreamData(
        StreamId(40),
        @protocol.encode_track_status({
          request_id: 2UL,
          track: reserved_track_for_test(),
          parameters: [],
        }).unwrap(),
      ),
    )
    .unwrap()
  expect_does_not_exist_fin(actions, 40)
  assert_eq(server.take_notices(), [
    TrackStatus(
      PeerTrackStatusRejectedNotice(
        InboundRequest::new(2UL, 40),
        test_reserved_error(),
      ),
    ),
  ])
}

///|
test "inbound PUBLISH_NAMESPACE referencing a reserved namespace is rejected with DOES_NOT_EXIST" {
  let server = server_session_ready()
  ignore(server.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  let actions = server
    .receive(
      StreamData(
        StreamId(40),
        @protocol.encode_publish_namespace({
          request_id: 2UL,
          track_namespace: reserved_namespace_for_test(),
          parameters: [],
        }).unwrap(),
      ),
    )
    .unwrap()
  expect_does_not_exist_fin(actions, 40)
  assert_eq(server.take_notices(), [
    Namespace(
      PeerNamespacePublicationRejectedNotice(
        InboundRequest::new(2UL, 40),
        test_reserved_error(),
      ),
    ),
  ])
}

///|
test "inbound request update with a reserved TrackNamespacePrefix is rejected" {
  let server = server_session_ready()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  ignore(server.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  ignore(
    server.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe_namespace({
          request_id: 2UL,
          track_namespace: prefix,
          parameters: [],
        }).unwrap(),
      ),
    ),
  )
  ignore(server.accept_namespace_subscription(InboundRequest::new(2UL, 40), []))
  ignore(server.take_notices())
  let update_id = 4UL
  let actions = server
    .receive(
      StreamData(
        StreamId(40),
        @protocol.encode_request_update(
          {
            request_id: update_id,
            parameters: [TrackNamespacePrefix(reserved_namespace_for_test())],
          },
          RequestStream,
        ).unwrap(),
      ),
    )
    .unwrap()
  assert_true(
    actions.contains(
      SendFin(
        StreamId(40),
        @protocol.encode_request_error(test_reserved_error()).unwrap(),
      ),
    ),
  )
}

///|
test "outbound local request APIs reject reserved namespaces" {
  let session = client_session_ready()
  let track = reserved_track_for_test()
  let ns = reserved_namespace_for_test()
  let start = @protocol.FetchLocation::{ group: 0UL, object: 0UL, }
  assert_eq(
    session.fetch_track(track, start, start, []),
    Err(ReservedNamespace),
  )
  assert_eq(session.subscribe_track(track), Err(ReservedNamespace))
  assert_eq(
    session.publish_track(track, TrackAlias(1UL)),
    Err(ReservedNamespace),
  )
  assert_eq(session.register_published_track(track), Err(ReservedNamespace))
  assert_eq(session.publish_namespace(ns, []), Err(ReservedNamespace))
  assert_eq(session.subscribe_namespace(ns), Err(ReservedNamespace))
  assert_eq(session.publish_application_namespace(ns), Err(ReservedNamespace))
  assert_eq(session.subscribe_tracks(ns), Err(ReservedNamespace))
  assert_eq(session.track_status(track), Err(ReservedNamespace))
  assert_eq(
    session.subscribe_track(session_track_for_test()),
    Err(ReservedNamespace),
  )
  assert_eq(
    session.publish_namespace(session_namespace_for_test(), []),
    Err(ReservedNamespace),
  )
}

///|
test "NAMESPACE and NAMESPACE_DONE for a reserved namespace are silently ignored" {
  let client = client_session_ready()
  let prefix = @protocol.TrackNamespace::{ fields: [], }
  let (request_id, opened) = client.subscribe_namespace(prefix).unwrap()
  assert_eq(opened, [OpenStream(Bidirectional, Request(request_id))])
  ignore(client.receive(StreamOpened(Request(request_id), StreamId(30))))
  ignore(
    client.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_request_ok(
          { parameters: [], properties: b"", },
          Namespace,
        ).unwrap(),
      ),
    ),
  )
  ignore(client.take_notices())
  let ns = @protocol.TrackNamespace::{ fields: [b"."], }
  assert_eq(
    client.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_namespace({ track_namespace: ns, }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(client.take_notices(), [])
  let session_ns = @protocol.TrackNamespace::{ fields: [b".session"], }
  assert_eq(
    client.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_namespace_done({ track_namespace: session_ns, }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(client.take_notices(), [])
}

///|
test "reserved prefix in a PUBLISH_NAMESPACE update rejects all pending updates with CANCELLED" {
  let subscriber = client_session_ready()
  let request = @protocol.NamespaceRequestMessage::{
    request_id: 1UL,
    track_namespace: { fields: [b"demo"], },
    parameters: [],
  }
  ignore(subscriber.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  ignore(subscriber.take_notices())
  ignore(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_publish_namespace(request).unwrap(),
      ),
    ),
  )
  ignore(subscriber.take_notices())
  ignore(subscriber.accept_namespace_publication(InboundRequest::new(1UL, 40)))
  ignore(subscriber.take_notices())
  let first = @protocol.RequestUpdateMessage::{
    request_id: 3UL,
    parameters: [TrackNamespacePrefix({ fields: [b"new"], })],
  }
  ignore(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_request_update(first, RequestStream).unwrap(),
      ),
    ),
  )
  ignore(subscriber.take_notices())
  let second = @protocol.RequestUpdateMessage::{
    request_id: 5UL,
    parameters: [TrackNamespacePrefix(reserved_namespace_for_test())],
  }
  let actions = subscriber
    .receive(
      StreamData(
        StreamId(40),
        @protocol.encode_request_update(second, RequestStream).unwrap(),
      ),
    )
    .unwrap()
  assert_true(
    actions.contains(
      SendFin(
        StreamId(40),
        @protocol.encode_request_error(test_reserved_error()).unwrap(),
      ),
    ),
  )
  assert_true(actions.contains(StopReceiving(StreamId(40), 1UL)))
  assert_false(actions.contains(StopReceiving(StreamId(40), 4UL)))
  let notices = subscriber.take_notices()
  assert_true(
    notices.contains(
      Namespace(
        PeerNamespaceUpdateRejectedNotice(
          InboundRequestUpdate::new(1UL, 3UL, 40),
          test_reserved_error(),
        ),
      ),
    ),
  )
  assert_true(
    notices.contains(
      Namespace(
        PeerNamespaceUpdateRejectedNotice(
          InboundRequestUpdate::new(1UL, 5UL, 40),
          test_reserved_error(),
        ),
      ),
    ),
  )
}

///|
test "local update_subscription rejects a reserved TrackNamespacePrefix" {
  let subscriber = subscriber_started()
  assert_eq(
    subscriber.update_subscription(RequestId(0), [
      TrackNamespacePrefix(reserved_namespace_for_test()),
    ]),
    Err(ReservedNamespace),
  )
}
