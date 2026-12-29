///|
test "fill_latest_parameters encodes RelativeStart with one-based groups back" {
  assert_eq(fill_latest_parameters(0UL), [
    FillParameters([LocationFilter(RelativeStart(1UL))]),
  ])
  assert_eq(fill_latest_parameters(3UL), [
    FillParameters([LocationFilter(RelativeStart(4UL))]),
  ])
  assert_eq(fill_latest_parameters(0xffffffffffffffffUL), [
    FillParameters([LocationFilter(RelativeStart(0xffffffffffffffffUL))]),
  ])
}

///|
test "subscribe_latest_effects replaces caller fill parameters" {
  let client = client_session_ready()
  let track = client_track(b"latest")
  let (request_id, effects) = client
    .subscribe_latest_effects(track, 2UL, parameters=[
      FillParameters([LocationFilter(AbsoluteStart(0UL, 0UL))]),
      Forward(true),
    ])
    .unwrap()
  assert_eq(effects.actions(), [OpenStream(Bidirectional, Request(request_id))])
  let sent = match
    client.receive(StreamOpened(Request(request_id), StreamId(20))) {
    Ok([SendChunk(_, bytes)]) => bytes
    _ => fail("unexpected actions")
  }
  assert_eq(
    sent,
    @protocol.encode_subscribe({
      request_id: request_id.to_uint64(),
      track,
      parameters: [
        Forward(true),
        FillParameters([LocationFilter(RelativeStart(3UL))]),
      ],
    }).unwrap(),
  )
}

///|
test "update_subscription_latest_effects replaces caller fill parameters" {
  let client = client_session_ready()
  let track = client_track(b"latest")
  let (request_id, _) = client.subscribe_track(track).unwrap()
  ignore(client.receive(StreamOpened(Request(request_id), StreamId(20))))
  let response = @protocol.SubscribeOkMessage::{
    track_alias: 1UL,
    parameters: [LargestObject(4UL, 0UL)],
    properties: b"",
  }
  ignore(
    client.receive(
      StreamData(StreamId(20), @protocol.encode_subscribe_ok(response).unwrap()),
    ),
  )
  ignore(client.take_notices())
  let (update_id, effects) = client
    .update_subscription_latest_effects(request_id, 1UL, parameters=[
      FillParameters([LocationFilter(AbsoluteStart(0UL, 0UL))]),
    ])
    .unwrap()
  assert_eq(effects.actions(), [
    SendChunk(
      StreamId(20),
      @protocol.encode_request_update(
        {
          request_id: update_id.to_uint64(),
          parameters: [FillParameters([LocationFilter(RelativeStart(2UL))])],
        },
        RequestStream,
      ).unwrap(),
    ),
  ])
}

///|
test "goaway queries expose received and sent GOAWAY state" {
  let client = client_session_ready()
  assert_false(client.goaway_received())
  assert_eq(client.goaway_deadline_ms(), None)
  ignore(client.receive(Clock(0UL)))
  ignore(client.send_goaway(10UL))
  assert_eq(client.goaway_deadline_ms(), Some(10UL))
  assert_false(client.goaway_received())
  let subscriber = client_session_ready()
  // Keep one request in flight so the session stays draining after GOAWAY
  // instead of completing the drain immediately.
  ignore(subscriber.subscribe_track(client_track(b"existing")))
  ignore(
    subscriber.receive(
      StreamData(
        StreamId(11),
        @protocol.encode_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap(),
      ),
    ),
  )
  assert_true(subscriber.goaway_received())
  assert_eq(subscriber.goaway_deadline_ms(), None)
  assert_eq(subscriber.state(), Draining)
  assert_true(
    subscriber.subscribe_latest_effects(client_track(b"latest"), 0UL)
    is Err(SessionDraining),
  )
}

///|
fn latest_fill_publisher(
  largest_group : UInt64,
  largest_object : UInt64,
) -> Session raise {
  let publisher = server_session_ready()
  let track = client_track(b"latest")
  let (publish_id, _) = publisher.publish_track(track, TrackAlias(1UL)).unwrap()
  let publish_bytes = @protocol.encode_publish({
    request_id: publish_id.to_uint64(),
    track,
    track_alias: 1UL,
    parameters: [],
    properties: b"",
  }).unwrap()
  assert_eq(
    publisher.receive(StreamOpened(Request(publish_id), StreamId(20))),
    Ok([SendChunk(StreamId(20), publish_bytes)]),
  )
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_request_ok(
          { parameters: [], properties: b"", },
          Publish,
        ).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.set_largest_published_location(
      publish_id, largest_group, largest_object,
    ),
    Ok(()),
  )
  publisher
}

///|
test "subscribe_latest fill bounds follow the largest published location" {
  let track = client_track(b"latest")
  for
    (previous_groups, expected_start_group) in [
      (0UL, 4UL),
      (2UL, 2UL),
      (4UL, 0UL),
    ] {
    let publisher = latest_fill_publisher(4UL, 0UL)
    let client = client_session_ready()
    let (request_id, effects) = client
      .subscribe_latest_effects(track, previous_groups)
      .unwrap()
    assert_eq(effects.actions(), [
      OpenStream(Bidirectional, Request(request_id)),
    ])
    let sent = match
      client.receive(StreamOpened(Request(request_id), StreamId(20))) {
      Ok([SendChunk(_, bytes)]) => bytes
      _ => fail("unexpected actions")
    }
    ignore(
      publisher
      .receive(InboundStreamStarted(StreamId(42), Bidirectional))
      .unwrap(),
    )
    ignore(publisher.take_notices())
    assert_eq(publisher.receive(StreamData(StreamId(42), sent)), Ok([]))
    let fill = fill_latest_parameters(previous_groups)
    assert_eq(publisher.take_notices(), [
      Subscribe(
        PeerSubscriptionRequestedNotice(
          InboundRequest::new(request_id, 42),
          track,
          fill,
        ),
      ),
    ])
    let actions = publisher
      .accept_subscription(InboundRequest::new(request_id, 42))
      .unwrap()
    assert_true(
      actions.contains(OpenStream(Unidirectional, FetchData(request_id))),
    )
    assert_eq(publisher.take_notices(), [
      Subscribe(
        PeerSubscriptionAcceptedNotice(InboundRequest::new(request_id, 42), 1UL),
      ),
    ])
    assert_eq(
      publisher.fill_fetch_bounds(request_id),
      Some(
        (
          { group: expected_start_group, object: 0UL, },
          { group: 4UL, object: 1UL, },
        ),
      ),
    )
  }
}
