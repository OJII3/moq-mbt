///|
fn relative_filter_datagram(
  group_id : UInt64,
  object_id : UInt64,
) -> @protocol.ObjectDatagram {
  {
    track_alias: 1,
    group_id,
    object_id,
    publisher_priority: None,
    end_of_group: false,
    properties: b"",
    status: Normal,
    payload: b"",
  }
}

///|
fn accept_peer_filter_subscription(
  publisher : Session,
  request_id : UInt64,
  stream : Int64,
  parameters : Array[@protocol.MessageParameter],
) -> Array[SessionAction] raise {
  ignore(
    publisher
    .receive(InboundStreamStarted(StreamId(stream), Bidirectional))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(stream),
        @protocol.encode_subscribe({
          request_id,
          track: publisher_track(),
          parameters,
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionRequestedNotice(
        InboundRequest::new(request_id, stream),
        publisher_track(),
        parameters,
      ),
    ),
  ])
  let actions = publisher
    .accept_subscription(InboundRequest::new(request_id, stream))
    .unwrap()
  ignore(publisher.take_notices())
  actions
}

///|
test "relative subscription filters handle UInt64 maximum without wrapping" {
  let publisher = publisher_started()
  assert_true(
    publisher.send_object_datagram(
      StreamId(40),
      relative_filter_datagram(0xffffffffffffffffUL, 0UL),
    )
    is Ok(_),
  )
  ignore(publisher.take_notices())

  let zero_actions = accept_peer_filter_subscription(publisher, 3UL, 42, [
    LocationFilter(RelativeStart(0UL)),
  ])
  assert_true(zero_actions is [SendChunk(StreamId(_), _)])
  assert_eq(
    publisher.send_object_datagram(
      StreamId(42),
      relative_filter_datagram(0xffffffffffffffffUL - 1UL, 0UL),
    ),
    Err(SubscriptionNotAccepted),
  )
  assert_true(
    publisher.send_object_datagram(
      StreamId(42),
      relative_filter_datagram(0xffffffffffffffffUL, 1UL),
    )
    is Ok(_),
  )

  let back_actions = accept_peer_filter_subscription(publisher, 5UL, 44, [
    LocationFilter(RelativeStart(2UL)),
  ])
  assert_true(back_actions is [SendChunk(StreamId(_), _)])
  assert_eq(
    publisher.send_object_datagram(
      StreamId(44),
      relative_filter_datagram(0xffffffffffffffffUL - 2UL, 0UL),
    ),
    Err(SubscriptionNotAccepted),
  )
  assert_true(
    publisher.send_object_datagram(
      StreamId(44),
      relative_filter_datagram(0xffffffffffffffffUL - 1UL, 0UL),
    )
    is Ok(_),
  )
}

///|
test "relative subscription filters below UInt64 maximum keep their window" {
  let publisher = publisher_started()
  assert_true(
    publisher.send_object_datagram(
      StreamId(40),
      relative_filter_datagram(5UL, 0UL),
    )
    is Ok(_),
  )
  ignore(publisher.take_notices())

  let back_actions = accept_peer_filter_subscription(publisher, 3UL, 42, [
    LocationFilter(RelativeStart(2UL)),
  ])
  assert_true(back_actions is [SendChunk(StreamId(_), _)])
  assert_eq(
    publisher.send_object_datagram(
      StreamId(42),
      relative_filter_datagram(3UL, 0UL),
    ),
    Err(SubscriptionNotAccepted),
  )
  assert_true(
    publisher.send_object_datagram(
      StreamId(42),
      relative_filter_datagram(4UL, 0UL),
    )
    is Ok(_),
  )

  let next_actions = accept_peer_filter_subscription(publisher, 5UL, 44, [
    LocationFilter(RelativeStart(0UL)),
  ])
  assert_true(next_actions is [SendChunk(StreamId(_), _)])
  assert_eq(
    publisher.send_object_datagram(
      StreamId(44),
      relative_filter_datagram(4UL, 0UL),
    ),
    Err(SubscriptionNotAccepted),
  )
  assert_eq(
    publisher.send_object_datagram(
      StreamId(44),
      relative_filter_datagram(5UL, 0UL),
    ),
    Err(SubscriptionNotAccepted),
  )
  assert_true(
    publisher.send_object_datagram(
      StreamId(44),
      relative_filter_datagram(6UL, 0UL),
    )
    is Ok(_),
  )

  let clamped_actions = accept_peer_filter_subscription(publisher, 7UL, 46, [
    LocationFilter(RelativeStart(10UL)),
  ])
  assert_true(clamped_actions is [SendChunk(StreamId(_), _)])
  assert_true(
    publisher.send_object_datagram(
      StreamId(46),
      relative_filter_datagram(0UL, 0UL),
    )
    is Ok(_),
  )
}
