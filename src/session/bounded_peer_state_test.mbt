///|
test "pending peer updates are bounded and overflow rejects the subscription" {
  let config = @session.SessionConfig::{
    ..@session.SessionConfig::default(),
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
        @session.InboundRequestUpdate::new(1UL, 3UL, 40),
        excessive,
      ),
    ),
  )
  assert_eq(
    notices[1],
    Subscribe(
      PeerSubscriptionUpdateRejectedNotice(
        @session.InboundRequestUpdate::new(1UL, 5UL, 40),
        excessive,
      ),
    ),
  )
  assert_eq(
    notices[2],
    Subscribe(
      PeerSubscriptionUpdateRejectedNotice(
        @session.InboundRequestUpdate::new(1UL, 7UL, 40),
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
  let config = @session.SessionConfig::{
    ..@session.SessionConfig::default(),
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
      @session.InboundRequestUpdate::new(1UL, 3UL, 40),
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
      @session.InboundRequestUpdate::new(1UL, 5UL, 40),
      update_ok(),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  // The history window holds only ID 5, so reusing the evicted ID 3 is
  // accepted again.
  assert_eq(
    publisher.receive(
      StreamData(StreamId(40), request_update_bytes(3, forward_on)),
    ),
    Ok([]),
  )
  ignore(publisher.take_notices())
  // ID 5 is still inside the window and is rejected as a duplicate.
  assert_eq(
    publisher.receive(
      StreamData(StreamId(40), request_update_bytes(5, forward_on)),
    ),
    Ok([CloseConnection(4UL, b"")]),
  )
}
