///|
fn namespace_request() -> @protocol.TrackNamespace {
  { fields: [b"example", b"room"], }
}

///|
test "local PUBLISH_NAMESPACE accepts and withdraws independently of tracks" {
  let publisher = client_session_ready()
  let (request_id, actions) = publisher
    .publish_namespace(namespace_request(), [])
    .unwrap()
  assert_eq(request_id, RequestId(0UL))
  assert_eq(actions, [OpenStream(Bidirectional, Request(0UL))])
  assert_eq(
    publisher.receive(StreamOpened(Request(request_id), StreamId(30))),
    Ok([
      SendChunk(
        StreamId(30),
        @protocol.encode_publish_namespace({
          request_id: request_id.to_uint64(),
          track_namespace: namespace_request(),
          parameters: [],
        }).unwrap(),
      ),
    ]),
  )
  let accepted = @protocol.encode_request_ok_for(
    { parameters: [], properties: b"", },
    Namespace,
  ).unwrap()
  assert_eq(publisher.receive(StreamData(StreamId(30), accepted)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Namespace(LocalNamespacePublicationAcceptedNotice(request_id, 30)),
  ])

  assert_eq(
    publisher.cancel_request(request_id),
    Ok([AbortSend(StreamId(30), 1UL), StopReceiving(StreamId(30), 1UL)]),
  )
  assert_eq(publisher.take_notices(), [
    Namespace(LocalNamespaceWithdrawnNotice(request_id, 30)),
  ])

  assert_eq(publisher.receive(StreamData(StreamId(30), accepted)), Ok([]))
}

///|
test "peer PUBLISH_NAMESPACE requires explicit application acceptance and can be revoked" {
  let subscriber = client_session_ready()
  let request = @protocol.NamespaceRequestMessage::{
    request_id: 1UL,
    track_namespace: namespace_request(),
    parameters: [],
  }
  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(40), Bidirectional)),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_publish_namespace(request).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Namespace(
      PeerNamespacePublicationRequestedNotice(
        @session.InboundRequest::new(1UL, 40),
        namespace_request(),
        [],
      ),
    ),
  ])

  assert_eq(
    subscriber.accept_namespace_publication(
      @session.InboundRequest::new(1UL, 40),
    ),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_request_ok_for(
          { parameters: [], properties: b"", },
          Namespace,
        ).unwrap(),
      ),
    ]),
  )
  assert_eq(subscriber.take_notices(), [
    Namespace(
      PeerNamespacePublicationAcceptedNotice(
        @session.InboundRequest::new(1UL, 40),
      ),
    ),
  ])

  assert_eq(
    subscriber.cancel_request(1UL),
    Ok([AbortSend(StreamId(40), 1UL), StopReceiving(StreamId(40), 1UL)]),
  )
  assert_eq(subscriber.take_notices(), [
    Namespace(
      PeerNamespaceAcceptanceRevokedNotice(
        @session.InboundRequest::new(1UL, 40),
      ),
    ),
  ])
}

///|
test "peer PUBLISH_NAMESPACE can be rejected with REQUEST_ERROR and FIN" {
  let subscriber = client_session_ready()
  let request = @protocol.NamespaceRequestMessage::{
    request_id: 1UL,
    track_namespace: namespace_request(),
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
  let error = @protocol.RequestErrorMessage::{
    code: 3UL,
    retry_interval: 0UL,
    reason: b"denied",
    redirect: b"",
  }
  assert_eq(
    subscriber.reject_namespace_publication(
      @session.InboundRequest::new(1UL, 40),
      error,
    ),
    Ok([SendFin(StreamId(40), @protocol.encode_request_error(error).unwrap())]),
  )
  assert_eq(subscriber.take_notices(), [
    Namespace(
      PeerNamespacePublicationRejectedNotice(
        @session.InboundRequest::new(1UL, 40),
        error,
      ),
    ),
  ])
}

///|
test "namespace request updates are surfaced before and after acceptance" {
  let subscriber = client_session_ready()
  let request = @protocol.NamespaceRequestMessage::{
    request_id: 1UL,
    track_namespace: namespace_request(),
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

  let first_update = @protocol.RequestUpdateMessage::{
    request_id: 3UL,
    parameters: [{ kind: 0x03UL, value: Data(b"token-a"), }],
  }
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_request_update(first_update).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Namespace(
      PeerNamespaceUpdateRequestedNotice(
        @session.InboundRequestUpdate::new(1UL, 3UL, 40),
        first_update.parameters,
      ),
    ),
  ])

  let queued_update = @protocol.RequestUpdateMessage::{
    request_id: 5UL,
    parameters: [{ kind: 0x03UL, value: Data(b"token-b"), }],
  }
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_request_update(queued_update).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Namespace(
      PeerNamespaceUpdateRequestedNotice(
        @session.InboundRequestUpdate::new(1UL, 5UL, 40),
        queued_update.parameters,
      ),
    ),
  ])

  let update_ok = @protocol.RequestOkMessage::{
    parameters: [],
    properties: b"",
  }
  assert_eq(
    subscriber.accept_namespace_update(
      @session.InboundRequestUpdate::new(1UL, 3UL, 40),
      update_ok,
    ),
    Err(UnexpectedMessage),
  )
  assert_eq(
    subscriber.accept_namespace_publication(
      @session.InboundRequest::new(1UL, 40),
    ),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_request_ok_for(update_ok, Namespace).unwrap(),
      ),
    ]),
  )
  assert_eq(subscriber.take_notices(), [
    Namespace(
      PeerNamespacePublicationAcceptedNotice(
        @session.InboundRequest::new(1UL, 40),
      ),
    ),
  ])

  assert_eq(
    subscriber.accept_namespace_update(
      @session.InboundRequestUpdate::new(1UL, 3UL, 40),
      update_ok,
    ),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_request_ok_for(update_ok, RequestUpdate).unwrap(),
      ),
    ]),
  )
  assert_eq(subscriber.take_notices(), [
    Namespace(
      PeerNamespaceUpdateAcceptedNotice(
        @session.InboundRequestUpdate::new(1UL, 3UL, 40),
        update_ok,
      ),
    ),
  ])

  assert_eq(
    subscriber.accept_namespace_update(
      @session.InboundRequestUpdate::new(1UL, 5UL, 40),
      update_ok,
    ),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_request_ok_for(update_ok, RequestUpdate).unwrap(),
      ),
    ]),
  )
  assert_eq(subscriber.take_notices(), [
    Namespace(
      PeerNamespaceUpdateAcceptedNotice(
        @session.InboundRequestUpdate::new(1UL, 5UL, 40),
        update_ok,
      ),
    ),
  ])

  let second_update = @protocol.RequestUpdateMessage::{
    request_id: 7UL,
    parameters: [
      { kind: 0x34UL, value: NamespacePrefix({ fields: [b"new"], }), },
    ],
  }
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_request_update(second_update).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Namespace(
      PeerNamespaceUpdateRequestedNotice(
        @session.InboundRequestUpdate::new(1UL, 7UL, 40),
        second_update.parameters,
      ),
    ),
  ])

  let error = @protocol.RequestErrorMessage::{
    code: 3UL,
    retry_interval: 0UL,
    reason: b"unsupported update",
    redirect: b"",
  }
  assert_eq(
    subscriber.accept_namespace_update(
      @session.InboundRequestUpdate::new(1UL, 7UL, 40),
      update_ok,
    ),
    Err(UnexpectedMessage),
  )
  assert_eq(
    subscriber.reject_namespace_update(
      @session.InboundRequestUpdate::new(1UL, 7UL, 40),
      error,
    ),
    Ok([
      SendFin(StreamId(40), @protocol.encode_request_error(error).unwrap()),
      StopReceiving(StreamId(40), 1UL),
    ]),
  )
  assert_eq(subscriber.take_notices(), [
    Namespace(
      PeerNamespaceUpdateRejectedNotice(
        @session.InboundRequestUpdate::new(1UL, 7UL, 40),
        error,
      ),
    ),
    Namespace(
      PeerNamespaceAcceptanceRevokedNotice(
        @session.InboundRequest::new(1UL, 40),
      ),
    ),
  ])
}

///|
test "cancel while opening a namespace request ignores the delayed open without a withdrawal notice" {
  let publisher = client_session_ready()
  let (request_id, _) = publisher
    .publish_namespace(namespace_request(), [])
    .unwrap()
  assert_eq(publisher.cancel_request(request_id), Ok([]))
  assert_eq(
    publisher.receive(StreamOpened(Request(request_id), StreamId(30))),
    Ok([AbortSend(StreamId(30), 1UL), StopReceiving(StreamId(30), 1UL)]),
  )
  assert_eq(publisher.receive(StreamData(StreamId(30), b"late")), Ok([]))
}

///|
test "outgoing namespace update is matched to its REQUEST_OK response" {
  let publisher = client_session_ready()
  let (request_id, _) = publisher
    .publish_namespace(namespace_request(), [])
    .unwrap()
  ignore(publisher.receive(StreamOpened(Request(request_id), StreamId(30))))
  ignore(publisher.take_notices())
  let namespace_ok = @protocol.encode_request_ok_for(
    { parameters: [], properties: b"", },
    Namespace,
  ).unwrap()
  ignore(publisher.receive(StreamData(StreamId(30), namespace_ok)))
  ignore(publisher.take_notices())
  let token : Array[@protocol.MessageParameter] = [
    { kind: 0x03UL, value: Data(b"token-b"), },
  ]
  let (update_id, actions) = publisher
    .update_published_namespace(request_id, token)
    .unwrap()
  assert_eq(update_id, RequestId(2UL))
  assert_eq(actions, [
    SendChunk(
      StreamId(30),
      @protocol.encode_request_update_for(
        { request_id: update_id.to_uint64(), parameters: token, },
        RequestStreamFor(Namespace),
      ).unwrap(),
    ),
  ])
  let update_ok = @protocol.encode_request_ok_for(
    { parameters: [], properties: b"", },
    RequestUpdate,
  ).unwrap()
  assert_eq(publisher.receive(StreamData(StreamId(30), update_ok)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Namespace(
      LocalNamespaceUpdateAcceptedNotice(request_id, update_id, {
        parameters: [],
        properties: b"",
      }),
    ),
  ])
}

///|
test "invalid first response to PUBLISH_NAMESPACE closes the session" {
  let publisher = client_session_ready()
  let (request_id, _) = publisher
    .publish_namespace(namespace_request(), [])
    .unwrap()
  ignore(publisher.receive(StreamOpened(Request(request_id), StreamId(30))))
  ignore(publisher.take_notices())
  let invalid = @protocol.encode_publish_done({
    code: 0UL,
    stream_count: 0UL,
    reason: b"",
  }).unwrap()
  assert_eq(
    publisher.receive(StreamData(StreamId(30), invalid)),
    Ok([CloseConnection(3UL, b"")]),
  )
  assert_eq(publisher.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(3UL, b""))),
  ])

  assert_eq(publisher.state(), Closed)
}

///|
test "duplicate initial PUBLISH_NAMESPACE response is a protocol violation" {
  let publisher = client_session_ready()
  let (request_id, _) = publisher
    .publish_namespace(namespace_request(), [])
    .unwrap()
  ignore(publisher.receive(StreamOpened(Request(request_id), StreamId(30))))
  ignore(publisher.take_notices())
  let accepted = @protocol.encode_request_ok_for(
    { parameters: [], properties: b"", },
    Namespace,
  ).unwrap()
  assert_eq(publisher.receive(StreamData(StreamId(30), accepted)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Namespace(LocalNamespacePublicationAcceptedNotice(request_id, 30)),
  ])

  assert_eq(
    publisher.receive(StreamData(StreamId(30), accepted)),
    Ok([CloseConnection(3UL, b"")]),
  )
  assert_eq(publisher.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(3UL, b""))),
  ])
}

///|
test "PUBLISH_NAMESPACE reset and cancellation crossed events notify only once" {
  let publisher = client_session_ready()
  let (request_id, _) = publisher
    .publish_namespace(namespace_request(), [])
    .unwrap()
  ignore(publisher.receive(StreamOpened(Request(request_id), StreamId(30))))
  ignore(publisher.take_notices())
  let accepted = @protocol.encode_request_ok_for(
    { parameters: [], properties: b"", },
    Namespace,
  ).unwrap()
  ignore(publisher.receive(StreamData(StreamId(30), accepted)))
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(StreamReset(StreamId(30), 7UL)),
    Ok([AbortSend(StreamId(30), 7UL)]),
  )
  assert_eq(publisher.take_notices(), [
    Namespace(LocalNamespaceAcceptanceRevokedNotice(request_id, 30)),
  ])

  assert_eq(publisher.cancel_request(request_id), Ok([]))
  assert_eq(publisher.receive(SendStopped(StreamId(30), 7UL)), Ok([]))
  assert_eq(publisher.receive(StreamReset(StreamId(30), 7UL)), Ok([]))
  assert_eq(publisher.receive(StreamData(StreamId(30), b"late")), Ok([]))
}

///|
test "FIN before the initial namespace response is a protocol violation" {
  let publisher = client_session_ready()
  let (request_id, _) = publisher
    .publish_namespace(namespace_request(), [])
    .unwrap()
  ignore(publisher.receive(StreamOpened(Request(request_id), StreamId(30))))
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(InboundStreamFinished(StreamId(30))),
    Ok([CloseConnection(3UL, b"")]),
  )
  assert_eq(publisher.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(3UL, b""))),
  ])
}

///|
test "withdrawing a namespace leaves established track subscriptions active" {
  let publisher = client_session_ready()
  let track = client_track(b"video")
  let (publish_id, _) = publisher.publish_track(track, 9UL).unwrap()
  ignore(publisher.receive(StreamOpened(Request(publish_id), StreamId(20))))
  ignore(publisher.take_notices())
  let publish_ok = @protocol.encode_request_ok_for(
    { parameters: [], properties: b"", },
    Publish,
  ).unwrap()
  ignore(publisher.receive(StreamData(StreamId(20), publish_ok)))
  ignore(publisher.take_notices())
  let peer_subscribe = @protocol.SubscribeMessage::{
    request_id: 1UL,
    track,
    parameters: [],
  }
  ignore(publisher.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  ignore(publisher.take_notices())
  ignore(
    publisher.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe(peer_subscribe).unwrap(),
      ),
    ),
  )
  ignore(publisher.take_notices())
  ignore(publisher.accept_subscription(@session.InboundRequest::new(1, 40)))
  ignore(publisher.take_notices())

  let (namespace_id, _) = publisher
    .publish_namespace(namespace_request(), [])
    .unwrap()
  ignore(publisher.receive(StreamOpened(Request(namespace_id), StreamId(30))))
  ignore(publisher.take_notices())
  ignore(
    publisher.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_request_ok_for(
          { parameters: [], properties: b"", },
          Namespace,
        ).unwrap(),
      ),
    ),
  )
  ignore(publisher.take_notices())
  assert_true(publisher.cancel_request(namespace_id) is Ok(_))

  assert_true(
    publisher.open_object_stream(StreamId(40), client_subgroup_header(9UL, 1UL))
    is Ok(_),
  )
}

///|
test "request GOAWAY timeout terminates a namespace request through its lifetime" {
  let publisher = client_session_ready()
  ignore(publisher.receive(Clock(0UL)))
  let (request_id, _) = publisher
    .publish_namespace(namespace_request(), [])
    .unwrap()
  ignore(publisher.receive(StreamOpened(Request(request_id), StreamId(30))))
  ignore(publisher.take_notices())
  ignore(
    publisher.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_request_ok_for(
          { parameters: [], properties: b"", },
          Namespace,
        ).unwrap(),
      ),
    ),
  )
  ignore(publisher.take_notices())
  let goaway = @protocol.encode_goaway({ uri: b"", timeout_ms: 5UL, }).unwrap()
  assert_eq(publisher.receive(StreamData(StreamId(30), goaway)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Lifecycle(RequestGoAwayReceivedNotice(request_id, 30, b"", 5UL)),
  ])

  assert_eq(
    publisher.receive(Clock(5UL)),
    Ok([AbortSend(StreamId(30), 4UL), StopReceiving(StreamId(30), 4UL)]),
  )
  assert_eq(publisher.take_notices(), [
    Namespace(LocalNamespaceWithdrawnNotice(request_id, 30)),
  ])
}

///|
test "PUBLISH_NAMESPACE must be the only initial request on its bidi" {
  let subscriber = client_session_ready()
  ignore(subscriber.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  ignore(subscriber.take_notices())
  let first = @protocol.NamespaceRequestMessage::{
    request_id: 1UL,
    track_namespace: namespace_request(),
    parameters: [],
  }
  let second = @protocol.NamespaceRequestMessage::{
    request_id: 3UL,
    track_namespace: namespace_request(),
    parameters: [],
  }
  ignore(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_publish_namespace(first).unwrap(),
      ),
    ),
  )
  ignore(subscriber.take_notices())
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_publish_namespace(second).unwrap(),
      ),
    ),
    Ok([AbortSend(StreamId(40), 3UL), StopReceiving(StreamId(40), 3UL)]),
  )
  assert_eq(subscriber.take_notices(), [
    Namespace(
      PeerNamespaceAcceptanceRevokedNotice(
        @session.InboundRequest::new(1UL, 40),
      ),
    ),
  ])
}

///|
test "GOAWAY leaves an opening namespace request alone" {
  let publisher = client_session_ready()
  let (request_id, _) = publisher
    .publish_namespace(namespace_request(), [])
    .unwrap()
  let (accepted_id, _) = publisher
    .publish_namespace(namespace_request(), [])
    .unwrap()
  ignore(publisher.receive(StreamOpened(Request(accepted_id), StreamId(32))))
  ignore(publisher.take_notices())
  ignore(
    publisher.receive(
      StreamData(
        StreamId(32),
        @protocol.encode_request_ok_for(
          { parameters: [], properties: b"", },
          Namespace,
        ).unwrap(),
      ),
    ),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(
      StreamData(StreamId(11), client_goaway_control(0UL, 0UL, b"")),
    ),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    Control(
      ControlMessageReceivedNotice(GoAway({ uri: b"", timeout_ms: 0UL, })),
    ),
    Control(ControlGoAwayReceivedNotice(b"", 0UL)),
  ])

  assert_eq(
    publisher.receive(StreamOpened(Request(request_id), StreamId(30))),
    Ok([
      SendChunk(
        StreamId(30),
        @protocol.encode_publish_namespace({
          request_id: request_id.to_uint64(),
          track_namespace: { fields: [b"example", b"room"], },
          parameters: [],
        }).unwrap(),
      ),
    ]),
  )
}

///|
test "GOAWAY rejects a namespace REQUEST_UPDATE and closes its bidi" {
  let subscriber = client_session_ready()
  let request = @protocol.NamespaceRequestMessage::{
    request_id: 1UL,
    track_namespace: namespace_request(),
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
  ignore(
    subscriber.accept_namespace_publication(
      @session.InboundRequest::new(1UL, 40),
    ),
  )
  ignore(subscriber.take_notices())
  ignore(subscriber.send_goaway(0UL))
  ignore(subscriber.take_notices())
  let update = @protocol.RequestUpdateMessage::{
    request_id: 3UL,
    parameters: [{ kind: 0x03UL, value: Data(b"new-token"), }],
  }
  let error = @protocol.RequestErrorMessage::{
    code: 6UL,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(40), @protocol.encode_request_update(update).unwrap()),
    ),
    Ok([
      SendFin(StreamId(40), @protocol.encode_request_error(error).unwrap()),
      StopReceiving(StreamId(40), 4UL),
    ]),
  )
  assert_eq(subscriber.take_notices(), [
    Namespace(
      PeerNamespaceUpdateRejectedNotice(
        @session.InboundRequestUpdate::new(1UL, 3UL, 40),
        error,
      ),
    ),
    Namespace(
      PeerNamespaceAcceptanceRevokedNotice(
        @session.InboundRequest::new(1UL, 40),
      ),
    ),
  ])
}

///|
test "GOAWAY cannot be the initial PUBLISH_NAMESPACE response" {
  let publisher = client_session_ready()
  let (request_id, _) = publisher
    .publish_namespace(namespace_request(), [])
    .unwrap()
  ignore(publisher.receive(StreamOpened(Request(request_id), StreamId(30))))
  ignore(publisher.take_notices())
  let goaway = @protocol.encode_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap()
  assert_eq(
    publisher.receive(StreamData(StreamId(30), goaway)),
    Ok([CloseConnection(3UL, b"")]),
  )
  assert_eq(publisher.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(3UL, b""))),
  ])
}

///|
test "FIN during a namespace REQUEST_UPDATE response is a protocol violation" {
  let publisher = client_session_ready()
  let (request_id, _) = publisher
    .publish_namespace(namespace_request(), [])
    .unwrap()
  ignore(publisher.receive(StreamOpened(Request(request_id), StreamId(30))))
  ignore(publisher.take_notices())
  ignore(
    publisher.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_request_ok_for(
          { parameters: [], properties: b"", },
          Namespace,
        ).unwrap(),
      ),
    ),
  )
  ignore(publisher.take_notices())
  ignore(publisher.update_published_namespace(request_id, []).unwrap())
  ignore(publisher.take_notices())
  let response = @protocol.encode_request_ok_for(
    { parameters: [], properties: b"", },
    RequestUpdate,
  ).unwrap()
  assert_eq(
    publisher.receive(StreamData(StreamId(30), response[:1].to_owned())),
    Ok([]),
  )
  assert_eq(
    publisher.receive(InboundStreamFinished(StreamId(30))),
    Ok([CloseConnection(3UL, b"")]),
  )
  assert_eq(publisher.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(3UL, b""))),
  ])
}
