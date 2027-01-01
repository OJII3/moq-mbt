///|
fn tracks_prefix(fields : Array[Bytes]) -> @protocol.TrackNamespace {
  { fields, }
}

///|
fn tracks_error(code : UInt64) -> @protocol.RequestErrorMessage {
  { code, retry_interval: 0UL, reason: b"", redirect: b"", }
}

///|
fn tracks_ok() -> @protocol.RequestOkMessage {
  { parameters: [], properties: b"", }
}

///|
fn tracks_accept(
  session : Session,
  request_id : UInt64,
  stream : Int64,
  prefix : @protocol.TrackNamespace,
) -> Unit raise {
  ignore(session.receive(InboundStreamStarted(StreamId(stream), Bidirectional)))
  ignore(session.take_notices())
  assert_eq(
    session.receive(
      StreamData(
        StreamId(stream),
        @protocol.encode_subscribe_tracks({
          request_id,
          track_namespace: prefix,
          parameters: [],
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(session.take_notices())
  ignore(
    session
    .accept_subscribe_tracks(InboundRequest::new(request_id, stream))
    .unwrap(),
  )
  ignore(session.take_notices())
}

///|
fn tracks_send_update(
  session : Session,
  stream : Int64,
  request_id : UInt64,
  prefix : @protocol.TrackNamespace,
) -> InboundRequestUpdate raise {
  assert_eq(
    session.receive(
      StreamData(
        StreamId(stream),
        @protocol.encode_request_update(
          { request_id, parameters: [TrackNamespacePrefix(prefix)], },
          RequestStream,
        ).unwrap(),
      ),
    ),
    Ok([]),
  )
  match session.take_notices() {
    [
      SubscribeTracks(
        PeerSubscribeTracksUpdateRequestedNotice(token, actual, _parameters),
      ),
    ] => {
      assert_eq(actual, prefix)
      token
    }
    _ => fail("expected peer SUBSCRIBE_TRACKS update request")
  }
}

///|
test "local SUBSCRIBE_TRACKS update switches to REQUEST_UPDATE context and prefix" {
  let client = client_session_ready()
  let old_prefix = tracks_prefix([b"old"])
  let new_prefix = tracks_prefix([b"new"])
  let (request_id, _) = client.subscribe_tracks(old_prefix).unwrap()
  assert_eq(request_id, RequestId(0UL))
  assert_eq(
    client.receive(StreamOpened(Request(request_id), StreamId(30))),
    Ok([
      SendChunk(
        StreamId(30),
        @protocol.encode_subscribe_tracks({
          request_id: 0UL,
          track_namespace: old_prefix,
          parameters: [],
        }).unwrap(),
      ),
    ]),
  )
  ignore(client.take_notices())
  assert_eq(
    client.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_request_ok(tracks_ok(), SubscribeTracks).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(client.take_notices(), [
    SubscribeTracks(LocalSubscribeTracksEstablishedNotice(request_id)),
  ])

  let (update_id, update_actions) = client
    .update_subscribe_tracks(request_id, new_prefix)
    .unwrap()
  assert_eq(update_id, RequestId(2UL))
  assert_eq(update_actions, [
    SendChunk(
      StreamId(30),
      @protocol.encode_request_update(
        { request_id: 2UL, parameters: [TrackNamespacePrefix(new_prefix)], },
        RequestStream,
      ).unwrap(),
    ),
  ])
  assert_eq(
    client.update_subscribe_tracks(request_id, new_prefix),
    Err(RequestUpdatePending),
  )

  let update_ok = @protocol.RequestOkMessage::{
    parameters: [LargestObject(5UL, 6UL)],
    properties: b"",
  }
  let update_ok_bytes = @protocol.encode_request_ok(update_ok, RequestUpdate).unwrap()
  let split = update_ok_bytes.length() / 2
  assert_eq(
    client.receive(StreamData(StreamId(30), update_ok_bytes[:split].to_owned())),
    Ok([]),
  )
  let skipped = @protocol.PublishSkippedMessage::{
    track_namespace_suffix: tracks_prefix([b"extra"]),
    track_name: b"cam",
  }
  assert_eq(
    client.receive(
      StreamData(
        StreamId(30),
        update_ok_bytes[split:].to_owned() +
        @protocol.encode_publish_skipped(skipped).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(client.take_notices(), [
    SubscribeTracks(
      LocalSubscribeTracksUpdateAcceptedNotice(request_id, update_id, update_ok),
    ),
    Publish(
      LocalPublishSkippedReceivedNotice(request_id, {
        namespace_fields: [b"new", b"extra"],
        name: b"cam",
      }),
    ),
  ])

  assert_eq(
    client.receive(InboundStreamFinished(StreamId(30))),
    Ok([SendFin(StreamId(30), b"")]),
  )
  assert_eq(client.take_notices(), [])
  assert_eq(
    client.update_subscribe_tracks(request_id, old_prefix),
    Err(SubscriptionNotAccepted),
  )
  assert_eq(
    client.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_request_ok(tracks_ok(), RequestUpdate).unwrap(),
      ),
    ),
    Ok([]),
  )
}

///|
test "local SUBSCRIBE_TRACKS update rejection, cancel, and reset end the request" {
  let rejected = client_session_ready()
  let prefix = tracks_prefix([b"demo"])
  let (request_id, _) = rejected.subscribe_tracks(prefix).unwrap()
  ignore(rejected.receive(StreamOpened(Request(request_id), StreamId(30))))
  ignore(rejected.take_notices())
  ignore(
    rejected.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_request_ok(tracks_ok(), SubscribeTracks).unwrap(),
      ),
    ),
  )
  ignore(rejected.take_notices())
  let (update_id, _) = rejected
    .update_subscribe_tracks(request_id, tracks_prefix([b"other"]))
    .unwrap()
  let error = tracks_error(0x30UL)
  assert_eq(
    rejected.receive(
      StreamData(StreamId(30), @protocol.encode_request_error(error).unwrap()),
    ),
    Ok([SendFin(StreamId(30), b"")]),
  )
  assert_eq(rejected.take_notices(), [
    SubscribeTracks(
      LocalSubscribeTracksUpdateRejectedNotice(request_id, update_id, error),
    ),
  ])
  assert_eq(rejected.receive(InboundStreamFinished(StreamId(30))), Ok([]))

  let cancelled = client_session_ready()
  let (cancel_id, _) = cancelled.subscribe_tracks(prefix).unwrap()
  ignore(cancelled.receive(StreamOpened(Request(cancel_id), StreamId(32))))
  ignore(cancelled.take_notices())
  ignore(
    cancelled.receive(
      StreamData(
        StreamId(32),
        @protocol.encode_request_ok(tracks_ok(), SubscribeTracks).unwrap(),
      ),
    ),
  )
  ignore(cancelled.take_notices())
  ignore(
    cancelled
    .update_subscribe_tracks(cancel_id, tracks_prefix([b"next"]))
    .unwrap(),
  )
  assert_eq(
    cancelled.cancel_request(cancel_id),
    Ok([AbortSend(StreamId(32), 1UL), StopReceiving(StreamId(32), 1UL)]),
  )
  assert_eq(cancelled.take_notices(), [])
  assert_eq(cancelled.cancel_request(cancel_id), Ok([]))
  assert_eq(
    cancelled.update_subscribe_tracks(cancel_id, prefix),
    Err(SubscriptionNotAccepted),
  )
  assert_eq(
    cancelled.receive(
      StreamData(
        StreamId(32),
        @protocol.encode_request_ok(tracks_ok(), RequestUpdate).unwrap(),
      ),
    ),
    Ok([]),
  )

  let reset = client_session_ready()
  let (reset_id, _) = reset.subscribe_tracks(prefix).unwrap()
  ignore(reset.receive(StreamOpened(Request(reset_id), StreamId(34))))
  ignore(reset.take_notices())
  ignore(
    reset.receive(
      StreamData(
        StreamId(34),
        @protocol.encode_request_ok(tracks_ok(), SubscribeTracks).unwrap(),
      ),
    ),
  )
  ignore(reset.take_notices())
  ignore(reset.update_subscribe_tracks(reset_id, prefix).unwrap())
  assert_eq(
    reset.receive(StreamReset(StreamId(34), 7UL)),
    Ok([AbortSend(StreamId(34), 7UL)]),
  )
  assert_eq(reset.take_notices(), [])
  assert_eq(reset.receive(InboundStreamFinished(StreamId(34))), Ok([]))
  assert_eq(
    reset.update_subscribe_tracks(reset_id, prefix),
    Err(SubscriptionNotAccepted),
  )
}

///|
test "publisher accepts and rejects inbound SUBSCRIBE_TRACKS updates and rejects all pending" {
  let publisher = client_session_ready()
  let prefix = tracks_prefix([b"root"])
  ignore(publisher.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe_tracks({
          request_id: 1UL,
          track_namespace: prefix,
          parameters: [],
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    SubscribeTracks(
      PeerSubscribeTracksRequestedNotice(InboundRequest::new(1UL, 40), prefix, []),
    ),
  ])
  let response = @protocol.RequestOkMessage::{
    parameters: [Expires(60UL)],
    properties: b"",
  }
  assert_eq(
    publisher.accept_subscribe_tracks(InboundRequest::new(1UL, 40), response~),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_request_ok(response, SubscribeTracks).unwrap(),
      ),
    ]),
  )
  assert_eq(publisher.take_notices(), [
    SubscribeTracks(
      PeerSubscribeTracksAcceptedNotice(InboundRequest::new(1UL, 40)),
    ),
  ])

  let updated_prefix = tracks_prefix([b"root", b"child"])
  let update = tracks_send_update(publisher, 40, 3UL, updated_prefix)
  let update_ok = @protocol.RequestOkMessage::{
    parameters: [LargestObject(1UL, 2UL)],
    properties: b"",
  }
  assert_eq(
    publisher.accept_subscribe_tracks_update(update, update_ok),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_request_ok(update_ok, RequestUpdate).unwrap(),
      ),
    ]),
  )
  assert_eq(publisher.take_notices(), [
    SubscribeTracks(PeerSubscribeTracksUpdateAcceptedNotice(update, update_ok)),
  ])
  assert_eq(
    publisher.publish_skipped(RequestId(1UL), {
      namespace_fields: [b"root", b"child", b"leaf"],
      name: b"cam",
    }),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_publish_skipped({
          track_namespace_suffix: tracks_prefix([b"leaf"]),
          track_name: b"cam",
        }).unwrap(),
      ),
    ]),
  )
  ignore(publisher.take_notices())

  let first = tracks_send_update(publisher, 40, 5UL, tracks_prefix([b"z"]))
  let second = tracks_send_update(publisher, 40, 7UL, tracks_prefix([b"y"]))
  let error = tracks_error(0x20UL)
  assert_eq(
    publisher.reject_subscribe_tracks_update(first, error),
    Ok([SendFin(StreamId(40), @protocol.encode_request_error(error).unwrap())]),
  )
  assert_eq(publisher.take_notices(), [
    SubscribeTracks(PeerSubscribeTracksUpdateRejectedNotice(first, error)),
    SubscribeTracks(PeerSubscribeTracksUpdateRejectedNotice(second, error)),
    SubscribeTracks(
      PeerSubscribeTracksEndedNotice(InboundRequest::new(1UL, 40)),
    ),
  ])
  assert_eq(
    publisher.publish_skipped(RequestId(1UL), {
      namespace_fields: [b"root", b"child"],
      name: b"late",
    }),
    Err(SubscriptionNotAccepted),
  )
  assert_eq(publisher.receive(InboundStreamFinished(StreamId(40))), Ok([]))
}

///|
test "accepting an inbound SUBSCRIBE_TRACKS update rejects prefix overlap and all pending" {
  let publisher = client_session_ready()
  tracks_accept(publisher, 1UL, 40, tracks_prefix([b"a"]))
  tracks_accept(publisher, 3UL, 42, tracks_prefix([b"b"]))
  let first = tracks_send_update(publisher, 42, 5UL, tracks_prefix([b"c"]))
  let second = tracks_send_update(publisher, 42, 7UL, tracks_prefix([b"d"]))
  tracks_accept(publisher, 9UL, 44, tracks_prefix([b"c"]))

  let overlap = tracks_error(0x30UL)
  assert_eq(
    publisher.accept_subscribe_tracks_update(first, tracks_ok()),
    Ok([SendFin(StreamId(42), @protocol.encode_request_error(overlap).unwrap())]),
  )
  assert_eq(publisher.take_notices(), [
    SubscribeTracks(PeerSubscribeTracksUpdateRejectedNotice(first, overlap)),
    SubscribeTracks(PeerSubscribeTracksUpdateRejectedNotice(second, overlap)),
    SubscribeTracks(
      PeerSubscribeTracksEndedNotice(InboundRequest::new(3UL, 42)),
    ),
  ])
  assert_eq(
    publisher.accept_subscribe_tracks_update(second, tracks_ok()),
    Err(RequestUpdatePending),
  )
  assert_eq(
    publisher.publish_skipped(RequestId(3UL), {
      namespace_fields: [b"c"],
      name: b"late",
    }),
    Err(SubscriptionNotAccepted),
  )
  assert_eq(
    publisher.publish_skipped(RequestId(9UL), {
      namespace_fields: [b"c", b"x"],
      name: b"ok",
    }),
    Ok([
      SendChunk(
        StreamId(44),
        @protocol.encode_publish_skipped({
          track_namespace_suffix: tracks_prefix([b"x"]),
          track_name: b"ok",
        }).unwrap(),
      ),
    ]),
  )
}

///|
test "inbound SUBSCRIBE_TRACKS answers pending update after peer FIN and rejects update after GOAWAY" {
  let publisher = client_session_ready()
  tracks_accept(publisher, 1UL, 40, tracks_prefix([b"a"]))
  let update = tracks_send_update(publisher, 40, 3UL, tracks_prefix([b"b"]))
  assert_eq(publisher.receive(InboundStreamFinished(StreamId(40))), Ok([]))
  assert_eq(
    publisher.accept_subscribe_tracks_update(update, tracks_ok()),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_request_ok(tracks_ok(), RequestUpdate).unwrap(),
      ),
    ]),
  )
  assert_eq(publisher.take_notices(), [
    SubscribeTracks(
      PeerSubscribeTracksUpdateAcceptedNotice(update, tracks_ok()),
    ),
  ])
  assert_eq(
    publisher.cancel_request(RequestId(1UL)),
    Ok([AbortSend(StreamId(40), 1UL)]),
  )
  assert_eq(publisher.take_notices(), [
    SubscribeTracks(
      PeerSubscribeTracksEndedNotice(InboundRequest::new(1UL, 40)),
    ),
  ])

  let goaway = client_session_ready()
  tracks_accept(goaway, 1UL, 42, tracks_prefix([b"a"]))
  ignore(goaway.send_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap())
  ignore(goaway.take_notices())
  let error = tracks_error(6UL)
  assert_eq(
    goaway.receive(
      StreamData(
        StreamId(42),
        @protocol.encode_request_update(
          {
            request_id: 3UL,
            parameters: [TrackNamespacePrefix(tracks_prefix([b"b"]))],
          },
          RequestStream,
        ).unwrap(),
      ),
    ),
    Ok([SendFin(StreamId(42), @protocol.encode_request_error(error).unwrap())]),
  )
  assert_eq(goaway.take_notices(), [
    SubscribeTracks(
      PeerSubscribeTracksUpdateRejectedNotice(
        InboundRequestUpdate::new(1UL, 3UL, 42),
        error,
      ),
    ),
    SubscribeTracks(
      PeerSubscribeTracksEndedNotice(InboundRequest::new(1UL, 42)),
    ),
  ])
}

///|
test "GOAWAY rejects a new inbound SUBSCRIBE_TRACKS update with earlier pending updates" {
  let publisher = client_session_ready()
  tracks_accept(publisher, 1UL, 40, tracks_prefix([b"a"]))
  let first = tracks_send_update(publisher, 40, 3UL, tracks_prefix([b"b"]))
  ignore(publisher.send_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap())
  ignore(publisher.take_notices())
  let error = tracks_error(6UL)
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_request_update(
          {
            request_id: 5UL,
            parameters: [TrackNamespacePrefix(tracks_prefix([b"c"]))],
          },
          RequestStream,
        ).unwrap(),
      ),
    ),
    Ok([SendFin(StreamId(40), @protocol.encode_request_error(error).unwrap())]),
  )
  assert_eq(publisher.take_notices(), [
    SubscribeTracks(PeerSubscribeTracksUpdateRejectedNotice(first, error)),
    SubscribeTracks(
      PeerSubscribeTracksUpdateRejectedNotice(
        InboundRequestUpdate::new(1UL, 5UL, 40),
        error,
      ),
    ),
    SubscribeTracks(
      PeerSubscribeTracksEndedNotice(InboundRequest::new(1UL, 40)),
    ),
  ])
  assert_eq(publisher.receive(InboundStreamFinished(StreamId(40))), Ok([]))
}

///|
test "peer reset of inbound SUBSCRIBE_TRACKS emits ended notice once" {
  let publisher = client_session_ready()
  let prefix = tracks_prefix([b"root"])
  tracks_accept(publisher, 1UL, 40, prefix)
  assert_eq(
    publisher.receive(StreamReset(StreamId(40), 7UL)),
    Ok([AbortSend(StreamId(40), 7UL)]),
  )
  assert_eq(publisher.take_notices(), [
    SubscribeTracks(
      PeerSubscribeTracksEndedNotice(InboundRequest::new(1UL, 40)),
    ),
  ])
  assert_eq(publisher.receive(StreamReset(StreamId(40), 7UL)), Ok([]))
  assert_eq(publisher.take_notices(), [])
}

///|
test "local SUBSCRIBE_TRACKS reports establishment and PUBLISH_SKIPPED" {
  let client = client_session_with_filter_budget()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let filter = range_filter(0x29, 1, Some(0x0e), [filter_range(1, Some(10))])
  let (request_id, actions) = client
    .subscribe_tracks(prefix, parameters=[filter])
    .unwrap()
  assert_eq(request_id, RequestId(0))
  assert_eq(actions, [OpenStream(Bidirectional, Request(0))])
  let wire = client_send_bytes(
    client.receive(StreamOpened(Request(0), StreamId(30))).unwrap(),
  )
  match @protocol.decode_control_with_context(wire, RequestStream) {
    Complete(SubscribeTracks(request), _) => {
      assert_eq(request.request_id, 0UL)
      assert_eq(request.track_namespace, prefix)
      assert_eq(request.parameters, [filter])
    }
    _ => fail("expected SUBSCRIBE_TRACKS")
  }
  let ok = @protocol.RequestOkMessage::{
    parameters: [Expires(60)],
    properties: b"",
  }
  assert_eq(
    client.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_request_ok(ok, SubscribeTracks).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(client.take_notices(), [
    SubscribeTracks(LocalSubscribeTracksEstablishedNotice(RequestId(0))),
  ])

  let skipped = @protocol.PublishSkippedMessage::{
    track_namespace_suffix: { fields: [b"extra"], },
    track_name: b"cam",
  }
  assert_eq(
    client.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_publish_skipped(skipped).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(client.take_notices(), [
    Publish(
      LocalPublishSkippedReceivedNotice(RequestId(0), {
        namespace_fields: [b"demo", b"extra"],
        name: b"cam",
      }),
    ),
  ])
}

///|
test "publisher accepts SUBSCRIBE_TRACKS, filters tracks, and reports skipped" {
  let publisher = client_session_with_filter_budget()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let filter = range_filter(0x29, 4, Some(0x0e), [filter_range(100, Some(200))])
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
        @protocol.encode_subscribe_tracks({
          request_id: 1,
          track_namespace: prefix,
          parameters: [filter],
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    SubscribeTracks(
      PeerSubscribeTracksRequestedNotice(InboundRequest::new(1, 40), prefix, [
        filter,
      ]),
    ),
  ])

  let ok = @protocol.RequestOkMessage::{
    parameters: [Expires(30)],
    properties: b"",
  }
  let encoded = @protocol.encode_request_ok(ok, SubscribeTracks).unwrap()
  assert_eq(
    publisher.accept_subscribe_tracks(InboundRequest::new(1, 40), response=ok),
    Ok([SendChunk(StreamId(40), encoded)]),
  )
  assert_eq(publisher.take_notices(), [
    SubscribeTracks(
      PeerSubscribeTracksAcceptedNotice(InboundRequest::new(1, 40)),
    ),
  ])

  let tracked = @protocol.TrackName::{
    namespace_fields: [b"demo", b"news"],
    name: b"cam",
  }
  assert_eq(
    publisher.publish_skipped(RequestId(1), tracked),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_publish_skipped({
          track_namespace_suffix: { fields: [b"news"], },
          track_name: b"cam",
        }).unwrap(),
      ),
    ]),
  )
  assert_eq(
    publisher.publish_skipped(RequestId(1), tracked),
    Err(UnexpectedMessage),
  )
}

///|
test "SUBSCRIBE_TRACKS rejects overlapping namespace prefixes" {
  let publisher = client_session_with_filter_budget()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  ignore(
    publisher
    .receive(InboundStreamStarted(StreamId(40), Bidirectional))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe_tracks({
          request_id: 1,
          track_namespace: prefix,
          parameters: [],
        }).unwrap(),
      ),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(publisher.accept_subscribe_tracks(InboundRequest::new(1, 40)).unwrap())
  ignore(publisher.take_notices())
  ignore(
    publisher
    .receive(InboundStreamStarted(StreamId(42), Bidirectional))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  let actions = publisher
    .receive(
      StreamData(
        StreamId(42),
        @protocol.encode_subscribe_tracks({
          request_id: 3,
          track_namespace: { fields: [b"demo", b"nested"], },
          parameters: [],
        }).unwrap(),
      ),
    )
    .unwrap()
  assert_eq(actions.length(), 1)
  match actions[0] {
    SendFin(StreamId(42), bytes) =>
      match @protocol.decode_control(bytes) {
        Complete(RequestError(error), _) => assert_eq(error.code, 0x30UL)
        _ => fail("expected PREFIX_OVERLAP")
      }
    _ => fail("expected REQUEST_ERROR and FIN")
  }
  assert_eq(publisher.take_notices(), [
    SubscribeTracks(
      PeerSubscribeTracksRejectedNotice(
        InboundRequest::new(3, 42),
        @protocol.RequestErrorMessage::prefix_overlap(),
      ),
    ),
  ])
}

///|
test "SUBSCRIBE_TRACKS updates beyond MAX_REQUEST_UPDATES close the session" {
  let session = client_session_ready(config={
    ..SessionConfig::default(),
    max_request_updates: 1UL,
  })
  let prefix = tracks_prefix([b"p"])
  tracks_accept(session, 1UL, 72, prefix)
  let first = @protocol.encode_request_update(
    { request_id: 3UL, parameters: [TrackNamespacePrefix(prefix)], },
    RequestStream,
  ).unwrap()
  let second = @protocol.encode_request_update(
    { request_id: 5UL, parameters: [TrackNamespacePrefix(prefix)], },
    RequestStream,
  ).unwrap()
  assert_eq(session.receive(StreamData(StreamId(72), first)), Ok([]))
  ignore(session.take_notices())
  assert_eq(
    session.receive(StreamData(StreamId(72), second)),
    Ok([CloseConnection(0x1BUL, b"")]),
  )
  assert_eq(session.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(0x1BUL, b""))),
  ])
  assert_eq(session.state(), Closed)
}
