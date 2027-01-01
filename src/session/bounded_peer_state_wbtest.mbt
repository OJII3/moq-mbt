///|
test "pending peer updates are bounded and overflow rejects the subscription" {
  let config = SessionConfig::{
    ..SessionConfig::default(),
    max_pending_peer_updates: 2UL,
  }
  let publisher = publisher_started(config~)
  let forward_on = [forward_parameter(1)]
  let excessive = @protocol.RequestErrorMessage::{
    code: 0x9UL,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  let error_bytes = @protocol.encode_request_error(excessive).unwrap()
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
  assert_eq(actions.length(), 4)
  for index = 0; index < 3; index = index + 1 {
    assert_eq(actions[index], SendChunk(StreamId(40), error_bytes))
  }
  let notices = publisher.take_notices()
  assert_eq(notices.length(), 4)
  assert_eq(
    notices[0],
    Subscribe(
      PeerSubscriptionUpdateRejectedNotice(
        InboundRequestUpdate::new(1UL, 3UL, 40),
        excessive,
      ),
    ),
  )
  assert_eq(
    notices[1],
    Subscribe(
      PeerSubscriptionUpdateRejectedNotice(
        InboundRequestUpdate::new(1UL, 5UL, 40),
        excessive,
      ),
    ),
  )
  assert_eq(
    notices[2],
    Subscribe(
      PeerSubscriptionUpdateRejectedNotice(
        InboundRequestUpdate::new(1UL, 7UL, 40),
        excessive,
      ),
    ),
  )
  assert_eq(
    notices[3],
    Publish(
      PublishDoneNotice(1UL, { code: 8UL, stream_count: 0UL, reason: b"", }),
    ),
  )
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
test "zero max_pending_peer_updates disables the pending update bound" {
  let publisher = client_session_ready(config={
    ..SessionConfig::default(),
    max_pending_peer_updates: 0UL,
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
      ),
    ),
  ])
}
