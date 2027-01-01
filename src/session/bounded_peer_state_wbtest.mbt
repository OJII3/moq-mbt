///|
test "pending peer updates beyond MAX_REQUEST_UPDATES close the session" {
  let config = SessionConfig::{
    ..SessionConfig::default(),
    max_request_updates: 2UL,
  }
  let publisher = publisher_started(config~)
  let forward_on = [forward_parameter(1)]
  assert_eq(
    publisher.receive(
      StreamData(StreamId(40), request_update_bytes(3, forward_on)),
    ),
    Ok([]),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(
      StreamData(StreamId(40), request_update_bytes(5, forward_on)),
    ),
    Ok([]),
  )
  ignore(publisher.take_notices())
  let actions = publisher
    .receive(StreamData(StreamId(40), request_update_bytes(7, forward_on)))
    .unwrap()
  assert_eq(actions, [CloseConnection(0x1BUL, b"")])
  let notices = publisher.take_notices()
  assert_eq(notices, [Lifecycle(SessionEndedNotice(Local(0x1BUL, b"")))])
  assert_eq(publisher.state(), Closed)
}

///|
test "active peer update ID rejects duplicate reuse" {
  let publisher = publisher_started()
  let forward_on = [forward_parameter(1)]
  assert_eq(
    publisher.receive(
      StreamData(StreamId(40), request_update_bytes(3, forward_on)),
    ),
    Ok([]),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(
      StreamData(StreamId(40), request_update_bytes(3, forward_on)),
    ),
    Ok([CloseConnection(4UL, b"")]),
  )
  assert_eq(publisher.state(), Closed)
}

///|
test "resolved peer update IDs are released and history eviction forgets old IDs" {
  let config = SessionConfig::{
    ..SessionConfig::default(),
    max_peer_update_ids: 1UL,
  }
  let publisher = publisher_started(config~)
  let forward_on = [forward_parameter(1)]
  assert_eq(
    publisher.receive(
      StreamData(StreamId(40), request_update_bytes(3, forward_on)),
    ),
    Ok([]),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .accept_subscription_update(
      InboundRequestUpdate::new(1UL, 3UL, 40),
      update_ok(),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(
      StreamData(StreamId(40), request_update_bytes(5, forward_on)),
    ),
    Ok([]),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .accept_subscription_update(
      InboundRequestUpdate::new(1UL, 5UL, 40),
      update_ok(),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(
      StreamData(StreamId(40), request_update_bytes(3, forward_on)),
    ),
    Ok([]),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(
      StreamData(StreamId(40), request_update_bytes(5, forward_on)),
    ),
    Ok([CloseConnection(4UL, b"")]),
  )
}

///|
test "zero max_request_updates disables the pending update bound" {
  let publisher = client_session_ready(config={
    ..SessionConfig::default(),
    max_request_updates: 0UL,
  })
  let prefix = @protocol.TrackNamespace::{ fields: [b"old"], }
  ignore(publisher.receive(InboundStreamStarted(StreamId(72), Bidirectional)))
  ignore(publisher.take_notices())
  ignore(
    publisher.receive(
      StreamData(
        StreamId(72),
        @protocol.encode_subscribe_namespace({
          request_id: 1UL,
          track_namespace: prefix,
          parameters: [],
        }).unwrap(),
      ),
    ),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .accept_namespace_subscription(InboundRequest::new(1UL, 72), [])
    .unwrap(),
  )
  ignore(publisher.take_notices())
  let first = @protocol.encode_request_update(
    { request_id: 3UL, parameters: [TrackNamespacePrefix(prefix)], },
    RequestStream,
  ).unwrap()
  let second = @protocol.encode_request_update(
    { request_id: 5UL, parameters: [TrackNamespacePrefix(prefix)], },
    RequestStream,
  ).unwrap()
  assert_eq(publisher.receive(StreamData(StreamId(72), first)), Ok([]))
  ignore(publisher.take_notices())
  assert_eq(publisher.receive(StreamData(StreamId(72), second)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Namespace(
      PeerNamespaceSubscriptionUpdateRequestedNotice(
        InboundRequestUpdate::new(1UL, 5UL, 72),
        prefix,
        [TrackNamespacePrefix(prefix)],
      ),
    ),
  ])
}

///|
test "local SETUP advertises MAX_REQUEST_UPDATES for client and server" {
  let config = SessionConfig::{
    ..SessionConfig::default(),
    max_request_updates: 3UL,
  }
  let advertised = @protocol.encode_setup({
    options: [{ kind: 8, value: Integer(3), }],
  }).unwrap()
  let client = Session::new(Client, Draft22, { options: [], }, config~).unwrap()
  client.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  ignore(
    client.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=65535),
    ),
  )
  assert_eq(client.start(), Ok([OpenStream(Unidirectional, Control)]))
  assert_eq(
    client.receive(StreamOpened(Control, StreamId(10))),
    Ok([SendChunk(StreamId(10), advertised)]),
  )
  let server = Session::new(Server, Draft22, { options: [], }, config~).unwrap()
  server.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  ignore(
    server.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=65535),
    ),
  )
  assert_eq(server.start(), Ok([OpenStream(Unidirectional, Control)]))
  assert_eq(
    server.receive(StreamOpened(Control, StreamId(10))),
    Ok([SendChunk(StreamId(10), advertised)]),
  )
  let unlimited = Session::new(Client, Draft22, { options: [], }, config={
    ..SessionConfig::default(),
    max_request_updates: 0UL,
  }).unwrap()
  unlimited.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  ignore(
    unlimited.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=65535),
    ),
  )
  assert_eq(unlimited.start(), Ok([OpenStream(Unidirectional, Control)]))
  assert_eq(
    unlimited.receive(StreamOpened(Control, StreamId(10))),
    Ok([SendChunk(StreamId(10), b"\xaf\x00\x00\x00")]),
  )
}

///|
test "explicit MAX_REQUEST_UPDATES option overrides config for wire and enforcement" {
  let session = Session::new(
    Client,
    Draft22,
    { options: [{ kind: 8, value: Integer(1), }], },
    config={ ..SessionConfig::default(), max_request_updates: 16UL, },
  ).unwrap()
  session.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  ignore(
    session.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=65535),
    ),
  )
  assert_eq(session.start(), Ok([OpenStream(Unidirectional, Control)]))
  assert_eq(
    session.receive(StreamOpened(Control, StreamId(10))),
    Ok([
      SendChunk(
        StreamId(10),
        @protocol.encode_setup({ options: [{ kind: 8, value: Integer(1), }], }).unwrap(),
      ),
    ]),
  )
  ignore(session.take_notices())
  ignore(session.receive(InboundStreamStarted(StreamId(11), Unidirectional)))
  ignore(session.receive(StreamData(StreamId(11), b"\xaf\x00\x00\x00")))
  ignore(session.take_notices())
  let prefix = @protocol.TrackNamespace::{ fields: [b"p"], }
  ignore(session.receive(InboundStreamStarted(StreamId(72), Bidirectional)))
  ignore(session.take_notices())
  ignore(
    session.receive(
      StreamData(
        StreamId(72),
        @protocol.encode_subscribe_namespace({
          request_id: 1UL,
          track_namespace: prefix,
          parameters: [],
        }).unwrap(),
      ),
    ),
  )
  ignore(session.take_notices())
  ignore(
    session
    .accept_namespace_subscription(InboundRequest::new(1UL, 72), [])
    .unwrap(),
  )
  ignore(session.take_notices())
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
}

///|
test "peer SETUP MAX_REQUEST_UPDATES is stored and reset on close" {
  let client = Session::new(Client, Draft22, { options: [], }).unwrap()
  assert_eq(client.peer_max_request_updates(), 0UL)
  ignore(client.receive(InboundStreamStarted(StreamId(11), Unidirectional)))
  let frame = @protocol.encode_setup({
    options: [{ kind: 8, value: Integer(7), }],
  }).unwrap()
  assert_eq(client.receive(StreamData(StreamId(11), frame)), Ok([]))
  assert_eq(client.peer_max_request_updates(), 7UL)
  ignore(client.take_notices())
  ignore(client.receive(PeerClosed(0UL)))
  assert_eq(client.peer_max_request_updates(), 0UL)
}

///|
test "accepting a subscription update restores one MAX_REQUEST_UPDATES credit" {
  let publisher = publisher_started(config={
    ..SessionConfig::default(),
    max_request_updates: 1UL,
  })
  let forward_on = [forward_parameter(1)]
  assert_eq(
    publisher.receive(
      StreamData(StreamId(40), request_update_bytes(3, forward_on)),
    ),
    Ok([]),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .accept_subscription_update(
      InboundRequestUpdate::new(1UL, 3UL, 40),
      update_ok(),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(
      StreamData(StreamId(40), request_update_bytes(5, forward_on)),
    ),
    Ok([]),
  )
  assert_eq(publisher.state(), Active)
  assert_eq(
    publisher.receive(
      StreamData(StreamId(40), request_update_bytes(7, forward_on)),
    ),
    Ok([CloseConnection(0x1BUL, b"")]),
  )
  assert_eq(publisher.state(), Closed)
}

///|
test "zero max_request_updates leaves subscription updates unlimited" {
  let publisher = publisher_started(config={
    ..SessionConfig::default(),
    max_request_updates: 0UL,
  })
  let forward_on = [forward_parameter(1)]
  for update_id in [3UL, 5UL, 7UL] {
    assert_eq(
      publisher.receive(
        StreamData(StreamId(40), request_update_bytes(update_id, forward_on)),
      ),
      Ok([]),
    )
    ignore(publisher.take_notices())
  }
  assert_eq(publisher.state(), Active)
}

///|
test "explicit zero MAX_REQUEST_UPDATES is advertised as zero and unlimited" {
  let session = Session::new(
    Client,
    Draft22,
    { options: [{ kind: 8, value: Integer(0), }], },
    config={ ..SessionConfig::default(), max_request_updates: 1UL, },
  ).unwrap()
  session.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  ignore(
    session.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=65535),
    ),
  )
  assert_eq(session.start(), Ok([OpenStream(Unidirectional, Control)]))
  assert_eq(
    session.receive(StreamOpened(Control, StreamId(10))),
    Ok([
      SendChunk(
        StreamId(10),
        @protocol.encode_setup({ options: [{ kind: 8, value: Integer(0), }], }).unwrap(),
      ),
    ]),
  )
  ignore(session.take_notices())
  ignore(session.receive(InboundStreamStarted(StreamId(11), Unidirectional)))
  ignore(session.receive(StreamData(StreamId(11), b"\xaf\x00\x00\x00")))
  ignore(session.take_notices())
  let prefix = @protocol.TrackNamespace::{ fields: [b"p"], }
  ignore(session.receive(InboundStreamStarted(StreamId(72), Bidirectional)))
  ignore(session.take_notices())
  ignore(
    session.receive(
      StreamData(
        StreamId(72),
        @protocol.encode_subscribe_namespace({
          request_id: 1UL,
          track_namespace: prefix,
          parameters: [],
        }).unwrap(),
      ),
    ),
  )
  ignore(session.take_notices())
  ignore(
    session
    .accept_namespace_subscription(InboundRequest::new(1UL, 72), [])
    .unwrap(),
  )
  ignore(session.take_notices())
  for update_id in [3UL, 5UL, 7UL] {
    let update = @protocol.encode_request_update(
      { request_id: update_id, parameters: [TrackNamespacePrefix(prefix)], },
      RequestStream,
    ).unwrap()
    assert_eq(session.receive(StreamData(StreamId(72), update)), Ok([]))
    ignore(session.take_notices())
  }
  assert_eq(session.state(), Active)
}

///|
test "namespace request updates beyond MAX_REQUEST_UPDATES close the session" {
  let session = client_session_ready(config={
    ..SessionConfig::default(),
    max_request_updates: 1UL,
  })
  ignore(session.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  ignore(session.take_notices())
  ignore(
    session.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_publish_namespace({
          request_id: 1UL,
          track_namespace: namespace_request(),
          parameters: [],
        }).unwrap(),
      ),
    ),
  )
  ignore(session.take_notices())
  ignore(
    session.accept_namespace_publication(InboundRequest::new(1UL, 40)).unwrap(),
  )
  ignore(session.take_notices())
  let first = @protocol.encode_request_update(
    { request_id: 3UL, parameters: [], },
    RequestStream,
  ).unwrap()
  let second = @protocol.encode_request_update(
    { request_id: 5UL, parameters: [], },
    RequestStream,
  ).unwrap()
  assert_eq(session.receive(StreamData(StreamId(40), first)), Ok([]))
  ignore(session.take_notices())
  assert_eq(
    session.receive(StreamData(StreamId(40), second)),
    Ok([CloseConnection(0x1BUL, b"")]),
  )
  assert_eq(session.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(0x1BUL, b""))),
  ])
}
