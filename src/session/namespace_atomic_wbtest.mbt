///|
fn namespace_atomic_server(config : SessionConfig) -> Session {
  let server = Session::new(Server, Draft22, { options: [], }, config~).unwrap()
  server.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  ignore(
    server.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=65535),
    ),
  )
  ignore(server.start())
  ignore(server.receive(StreamOpened(Control, StreamId(10))))
  ignore(server.receive(InboundStreamStarted(StreamId(11), Unidirectional)))
  ignore(server.receive(StreamData(StreamId(11), b"\xaf\x00\x00\x00")))
  ignore(server.receive(SendCompleted(StreamId(10), Sent)))
  ignore(server.take_notices())
  server
}

///|
fn namespace_atomic_request(
  server : Session,
  stream : StreamId,
  request_id : UInt64,
  prefix : @protocol.TrackNamespace,
) -> InboundRequest {
  ignore(server.receive(InboundStreamStarted(stream, Bidirectional)))
  ignore(server.take_notices())
  ignore(
    server.receive(
      StreamData(
        stream,
        @protocol.encode_subscribe_namespace({
          request_id,
          track_namespace: prefix,
          parameters: [],
        }).unwrap(),
      ),
    ),
  )
  ignore(server.take_notices())
  InboundRequest::new(request_id, stream)
}

///|
test "accept_namespace_subscription rolls back on max_active_namespaces overflow" {
  let server = namespace_atomic_server({
    ..SessionConfig::default(),
    max_active_namespaces: 1UL,
  })
  let prefix = @protocol.TrackNamespace::{ fields: [b"root"], }
  let ns1 = @protocol.TrackNamespace::{ fields: [b"root", b"a"], }
  let ns2 = @protocol.TrackNamespace::{ fields: [b"root", b"b"], }
  let request = namespace_atomic_request(server, StreamId(40), 2UL, prefix)
  assert_eq(
    server.accept_namespace_subscription(request, [ns1, ns2]),
    Err(BufferLimitExceeded),
  )
  let inbound = server.namespaces.inbound_namespace_subscriptions
    .get(StreamId(40))
    .unwrap()
  assert_true(inbound.state.is_pending())
  assert_true(inbound.active_namespaces.is_empty())
  assert_true(server.namespaces.application_namespaces.is_empty())
  assert_eq(server.take_notices(), [])

  let actions = server.accept_namespace_subscription(request, [ns1]).unwrap()
  let inbound = server.namespaces.inbound_namespace_subscriptions
    .get(StreamId(40))
    .unwrap()
  assert_true(inbound.state.is_accepted())
  assert_eq(inbound.active_namespaces, [ns1])
  assert_eq(server.namespaces.application_namespaces, [ns1])
  assert_eq(actions, [
    SendChunk(
      StreamId(40),
      @protocol.encode_request_ok_for(
        { parameters: [], properties: b"", },
        Namespace,
      ).unwrap(),
    ),
    SendChunk(
      StreamId(40),
      @protocol.encode_namespace({ track_namespace: { fields: [b"a"], }, }).unwrap(),
    ),
  ])
  assert_eq(server.take_notices(), [
    Namespace(PeerNamespaceSubscriptionAcceptedNotice(request)),
    Namespace(
      PeerNamespaceDiscoveredNotice(InboundRequest::new(2UL, StreamId(40)), ns1),
    ),
  ])
}

///|
test "accept_namespace_subscription_update rolls back on max_active_namespaces overflow" {
  let server = namespace_atomic_server({
    ..SessionConfig::default(),
    max_active_namespaces: 1UL,
  })
  let old_prefix = @protocol.TrackNamespace::{ fields: [b"old"], }
  let new_prefix = @protocol.TrackNamespace::{ fields: [b"root"], }
  let ns1 = @protocol.TrackNamespace::{ fields: [b"root", b"a"], }
  let ns2 = @protocol.TrackNamespace::{ fields: [b"root", b"b"], }
  let request = namespace_atomic_request(server, StreamId(40), 2UL, old_prefix)
  ignore(server.accept_namespace_subscription(request, []).unwrap())
  ignore(server.take_notices())
  ignore(server.publish_application_namespace(ns1).unwrap())
  ignore(server.publish_application_namespace(ns2).unwrap())
  ignore(server.take_notices())

  ignore(
    server.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_request_update({
          request_id: 4UL,
          parameters: [{ kind: 0x34UL, value: NamespacePrefix(new_prefix), }],
        }).unwrap(),
      ),
    ),
  )
  ignore(server.take_notices())
  let update = InboundRequestUpdate::new(2UL, 4UL, StreamId(40))
  let response = @protocol.RequestOkMessage::{
    parameters: [],
    properties: b"",
  }
  assert_eq(
    server.accept_namespace_subscription_update(update, response),
    Err(BufferLimitExceeded),
  )
  let inbound = server.namespaces.inbound_namespace_subscriptions
    .get(StreamId(40))
    .unwrap()
  assert_eq(inbound.prefix, old_prefix)
  assert_eq(inbound.pending_updates.length(), 1)
  assert_eq(inbound.pending_updates[0].request_id, RequestId(4UL))
  assert_true(inbound.active_namespaces.is_empty())
  assert_eq(server.take_notices(), [])
  // The pending update and its ID are still intact, so rejecting it succeeds.
  let error = @protocol.RequestErrorMessage::{
    code: 1UL,
    retry_interval: 0UL,
    reason: b"no",
    redirect: b"",
  }
  assert_true(
    server.reject_namespace_subscription_update(update, error) is Ok(_),
  )
}

///|
test "publish_application_namespace is atomic across subscriptions" {
  let server = namespace_atomic_server({
    ..SessionConfig::default(),
    max_active_namespaces: 1UL,
  })
  let prefix = @protocol.TrackNamespace::{ fields: [b"root"], }
  let ns1 = @protocol.TrackNamespace::{ fields: [b"root", b"a"], }
  let ns2 = @protocol.TrackNamespace::{ fields: [b"root", b"b"], }
  let request = namespace_atomic_request(server, StreamId(40), 2UL, prefix)
  ignore(server.accept_namespace_subscription(request, [ns1]).unwrap())
  ignore(server.take_notices())

  assert_eq(server.publish_application_namespace(ns2), Err(BufferLimitExceeded))
  let inbound = server.namespaces.inbound_namespace_subscriptions
    .get(StreamId(40))
    .unwrap()
  assert_eq(inbound.active_namespaces, [ns1])
  assert_eq(server.namespaces.application_namespaces, [ns1])
  assert_eq(server.take_notices(), [])

  // The rejected namespace was not added, so it can be published once the
  // active slot is released.
  ignore(server.withdraw_application_namespace(ns1).unwrap())
  ignore(server.take_notices())
  let actions = server.publish_application_namespace(ns2).unwrap()
  assert_eq(actions.length(), 1)
}

///|
test "zero max_active_namespaces disables the per-subscription limit" {
  let server = namespace_atomic_server({
    ..SessionConfig::default(),
    max_active_namespaces: 0UL,
  })
  let prefix = @protocol.TrackNamespace::{ fields: [b"root"], }
  let ns1 = @protocol.TrackNamespace::{ fields: [b"root", b"a"], }
  let ns2 = @protocol.TrackNamespace::{ fields: [b"root", b"b"], }
  let request = namespace_atomic_request(server, StreamId(40), 2UL, prefix)
  let actions = server
    .accept_namespace_subscription(request, [ns1, ns2])
    .unwrap()
  assert_eq(actions.length(), 3)
  let inbound = server.namespaces.inbound_namespace_subscriptions
    .get(StreamId(40))
    .unwrap()
  assert_eq(inbound.active_namespaces.length(), 2)
  assert_eq(server.take_notices().length(), 3)
}
