///|
fn server_session_ready() -> @session.Session raise {
  let server = @session.Session::new(Server, Draft22, { options: [], }).unwrap()
  server.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  assert_eq(
    server.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=65535),
    ),
    Ok([]),
  )
  assert_eq(server.start(), Ok([OpenStream(Unidirectional, Control)]))
  assert_eq(
    server.receive(StreamOpened(Control, StreamId(10))),
    Ok([SendChunk(StreamId(10), b"\xaf\x00\x00\x00")]),
  )
  assert_eq(
    server.receive(InboundStreamStarted(StreamId(11), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    server.receive(StreamData(StreamId(11), b"\xaf\x00\x00\x00")),
    Ok([]),
  )
  assert_eq(server.take_notices(), [
    Control(HandshakeCompleteNotice({ options: [], })),
  ])

  ignore(server.receive(SendCompleted(StreamId(10), Sent)))
  ignore(server.take_notices())
  ignore(server.take_notices())
  server
}

///|
test "server session handshake accepts client SETUP on the peer control stream" {
  let setup = @protocol.Setup::{
    options: [
      { kind: 1, value: Data(b"/moq"), },
      { kind: 5, value: Data(b"example.test:443"), },
      { kind: 7, value: Data(b"probe/1"), },
    ],
  }
  let server = @session.Session::new(Server, Draft22, {
    options: [{ kind: 7, value: Data(b"relay/1"), }],
  }).unwrap()
  assert_eq(server.start(), Ok([OpenStream(Unidirectional, Control)]))
  assert_eq(
    server.receive(StreamOpened(Control, StreamId(10))),
    Ok([
      SendChunk(
        StreamId(10),
        @protocol.encode_setup({
          options: [{ kind: 7, value: Data(b"relay/1"), }],
        }).unwrap(),
      ),
    ]),
  )
  assert_eq(
    server.receive(InboundStreamStarted(StreamId(11), Unidirectional)),
    Ok([]),
  )
  let frame = @protocol.encode_setup(setup).unwrap()
  assert_eq(
    server.receive(StreamData(StreamId(11), frame[:4].to_owned())),
    Ok([]),
  )
  assert_eq(
    server.receive(StreamData(StreamId(11), frame[4:].to_owned())),
    Ok([]),
  )
  assert_eq(server.take_notices(), [Control(HandshakeCompleteNotice(setup))])
  assert_eq(server.state(), Active)
}

///|
test "server session allocates odd local request IDs and accepts even peer IDs" {
  let server = server_session_ready()
  let track = client_track(b"video")
  let (subscribe_id, subscribe_actions) = server.subscribe_track(track).unwrap()
  assert_eq(subscribe_id, RequestId(1UL))
  assert_eq(subscribe_actions, [OpenStream(Bidirectional, Request(1))])
  let (fetch_id, _) = server
    .fetch_track(
      client_track(b"archive"),
      { group: 0UL, object: 0UL, },
      { group: 1UL, object: 0UL, },
      [],
    )
    .unwrap()
  assert_eq(fetch_id, RequestId(3UL))

  for (stream, request_id) in [(40L, 0UL), (41L, 2UL)] {
    assert_eq(
      server.receive(InboundStreamStarted(StreamId(stream), Bidirectional)),
      Ok([]),
    )
    assert_eq(
      server.receive(
        StreamData(
          StreamId(stream),
          @protocol.encode_subscribe({ request_id, track, parameters: [], }).unwrap(),
        ),
      ),
      Ok([]),
    )
    assert_eq(server.take_notices(), [
      Subscribe(
        PeerSubscriptionRequestedNotice(
          @session.InboundRequest::new(request_id, stream),
          track,
          [],
        ),
      ),
    ])
  }
}

///|
test "server session rejects odd peer request IDs and duplicate IDs" {
  let track = client_track(b"video")
  let invalid = server_session_ready()
  assert_eq(
    invalid.receive(InboundStreamStarted(StreamId(40), Bidirectional)),
    Ok([]),
  )
  assert_eq(
    invalid.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe({ request_id: 1UL, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([CloseConnection(4UL, b"")]),
  )
  assert_eq(invalid.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(4UL, b""))),
  ])
  assert_eq(invalid.state(), Closed)

  let duplicate = server_session_ready()
  assert_eq(
    duplicate.receive(InboundStreamStarted(StreamId(40), Bidirectional)),
    Ok([]),
  )
  let subscribe = @protocol.encode_subscribe({
    request_id: 0UL,
    track,
    parameters: [],
  }).unwrap()
  assert_eq(duplicate.receive(StreamData(StreamId(40), subscribe)), Ok([]))
  assert_eq(duplicate.take_notices(), [
    Subscribe(
      PeerSubscriptionRequestedNotice(
        @session.InboundRequest::new(0UL, 40),
        track,
        [],
      ),
    ),
  ])
  assert_eq(
    duplicate.receive(InboundStreamStarted(StreamId(41), Bidirectional)),
    Ok([]),
  )
  assert_eq(
    duplicate.receive(StreamData(StreamId(41), subscribe)),
    Ok([CloseConnection(4UL, b"")]),
  )
  assert_eq(duplicate.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(4UL, b""))),
  ])
  assert_eq(duplicate.state(), Closed)
}

///|
test "peer subscribe for an unpublished track stays pending and can be rejected" {
  let server = server_session_ready()
  let track = client_track(b"video")
  let parameter = @protocol.MessageParameter::{ kind: 0x20UL, value: Byte(4), }
  let request = @session.InboundRequest::new(2UL, 40)
  assert_eq(
    server.receive(InboundStreamStarted(StreamId(40), Bidirectional)),
    Ok([]),
  )
  assert_eq(
    server.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe({
          request_id: 2UL,
          track,
          parameters: [parameter],
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(server.take_notices(), [
    Subscribe(PeerSubscriptionRequestedNotice(request, track, [parameter])),
  ])
  assert_eq(server.accept_subscription(request), Err(TrackNotPublished))
  assert_eq(server.state(), Active)
  assert_eq(server.take_notices(), [])

  let error = @protocol.RequestErrorMessage::{
    code: 0x20UL,
    retry_interval: 0UL,
    reason: b"missing",
    redirect: b"",
  }
  assert_eq(
    server.reject_subscription(request, error),
    Ok([SendFin(StreamId(40), @protocol.encode_request_error(error).unwrap())]),
  )
  assert_eq(server.take_notices(), [
    Subscribe(PeerSubscriptionRejectedNotice(request)),
  ])
  assert_eq(server.state(), Active)
  let (local_id, _) = server.subscribe_track(client_track(b"other")).unwrap()
  assert_eq(local_id, RequestId(1UL))
}

///|
test "peer subscribe accepts after register_published_track" {
  let server = server_session_ready()
  let track = client_track(b"video")
  let request = @session.InboundRequest::new(2UL, 40)
  assert_eq(
    server.receive(InboundStreamStarted(StreamId(40), Bidirectional)),
    Ok([]),
  )
  assert_eq(
    server.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe({ request_id: 2UL, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(server.take_notices())
  assert_eq(server.accept_subscription(request), Err(TrackNotPublished))
  assert_eq(server.state(), Active)
  let (request_id, track_alias) = server
    .register_published_track(track)
    .unwrap()
  assert_eq(request_id, RequestId(1UL))
  assert_eq(track_alias, TrackAlias(1UL))
  assert_eq(server.take_notices(), [])
  assert_eq(
    server.accept_subscription(request),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_subscribe_ok({
          track_alias: track_alias.to_uint64(),
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ]),
  )
  assert_eq(server.take_notices(), [
    Subscribe(PeerSubscriptionAcceptedNotice(request, track_alias)),
  ])
}

///|
test "registered published track can be retired after terminal subscriptions and re-registered" {
  let server = server_session_ready()
  let track = client_track(b"video")
  let (request_id, track_alias) = server
    .register_published_track(track)
    .unwrap()
  assert_eq(request_id, RequestId(1UL))
  assert_eq(track_alias, TrackAlias(1UL))
  assert_eq(server.take_notices(), [])
  let (duplicate_id, duplicate_alias) = server
    .register_published_track(track)
    .unwrap()
  assert_eq(duplicate_id, RequestId(3UL))
  assert_eq(duplicate_alias, TrackAlias(2UL))
  assert_eq(server.remove_published_track(duplicate_id), Ok(()))

  let peer_request = @session.InboundRequest::new(2UL, 40)
  assert_eq(
    server.receive(InboundStreamStarted(StreamId(40), Bidirectional)),
    Ok([]),
  )
  assert_eq(
    server.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe({ request_id: 2UL, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(server.take_notices(), [
    Subscribe(PeerSubscriptionRequestedNotice(peer_request, track, [])),
  ])
  assert_eq(
    server.accept_subscription(peer_request),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_subscribe_ok({
          track_alias: track_alias.to_uint64(),
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ]),
  )
  assert_eq(server.take_notices(), [
    Subscribe(PeerSubscriptionAcceptedNotice(peer_request, track_alias)),
  ])

  let header = @protocol.SubgroupHeader::{
    track_alias: track_alias.to_uint64(),
    group_id: 0UL,
    subgroup_id_mode: Zero,
    publisher_priority: None,
    end_of_group: true,
    first_object: true,
    has_properties: false,
  }
  let (token, open_actions) = server
    .open_object_stream(StreamId(40), header)
    .unwrap()
  assert_eq(token, ObjectStreamToken(0UL))
  assert_eq(open_actions, [
    OpenStream(Unidirectional, Object(ObjectStreamToken(0UL))),
  ])
  assert_eq(
    server.receive(StreamOpened(Object(token), StreamId(50))),
    Ok([SendChunk(StreamId(50), @protocol.encode_subgroup_header(header))]),
  )
  let frame = @protocol.SubgroupFrame::{
    object_id: 0UL,
    status: Normal,
    properties: b"",
    payload: b"payload",
  }
  assert_true(server.send_object(StreamId(50), frame) is Ok(_))
  assert_eq(
    server.finish_object_stream(StreamId(50)),
    Ok([SendFin(StreamId(50), b"")]),
  )
  for _ in 0..<3 {
    ignore(server.receive(SendCompleted(StreamId(50), Sent)))
    ignore(server.take_notices())
  }
  assert_eq(server.receive(StreamDataCommitted(StreamId(50))), Ok([]))
  assert_eq(server.take_notices(), [Stream(ObjectStreamSendFinishedNotice(50))])
  let done = @protocol.PublishDoneMessage::{
    code: 0UL,
    stream_count: 1UL,
    reason: b"",
  }
  assert_eq(
    server.publish_done(StreamId(40), 0UL, b""),
    Ok([SendFin(StreamId(40), @protocol.encode_publish_done(done).unwrap())]),
  )
  assert_eq(server.take_notices(), [
    Publish(PublishDoneNotice(RequestId(2UL), done)),
  ])

  assert_eq(server.remove_published_track(request_id), Ok(()))
  assert_eq(server.take_notices(), [])
  assert_eq(server.track_for_request(request_id), None)
  assert_eq(server.remove_published_track(request_id), Err(UnknownRequest))

  let (new_request_id, new_track_alias) = server
    .register_published_track(track)
    .unwrap()
  assert_eq(new_request_id, RequestId(5UL))
  assert_eq(new_track_alias, TrackAlias(3UL))
  let next_request = @session.InboundRequest::new(4UL, 42)
  assert_eq(
    server.receive(InboundStreamStarted(StreamId(42), Bidirectional)),
    Ok([]),
  )
  assert_eq(
    server.receive(
      StreamData(
        StreamId(42),
        @protocol.encode_subscribe({ request_id: 4UL, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(server.take_notices())
  assert_eq(
    server.accept_subscription(next_request),
    Ok([
      SendChunk(
        StreamId(42),
        @protocol.encode_subscribe_ok({
          track_alias: new_track_alias.to_uint64(),
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ]),
  )
  assert_eq(server.take_notices(), [
    Subscribe(PeerSubscriptionAcceptedNotice(next_request, new_track_alias)),
  ])
}

///|
test "remove_published_track rejects pending and active inbound subscriptions" {
  let server = server_session_ready()
  let track = client_track(b"video")
  let (request_id, _) = server.register_published_track(track).unwrap()
  let peer_request = @session.InboundRequest::new(2UL, 40)
  assert_eq(
    server.receive(InboundStreamStarted(StreamId(40), Bidirectional)),
    Ok([]),
  )
  assert_eq(
    server.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe({ request_id: 2UL, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(server.take_notices())
  assert_eq(server.remove_published_track(request_id), Err(UnexpectedMessage))
  ignore(server.accept_subscription(peer_request).unwrap())
  ignore(server.take_notices())
  assert_eq(server.remove_published_track(request_id), Err(UnexpectedMessage))
  let done = @protocol.PublishDoneMessage::{
    code: 0UL,
    stream_count: 0UL,
    reason: b"",
  }
  assert_eq(
    server.publish_done(StreamId(40), 0UL, b""),
    Ok([SendFin(StreamId(40), @protocol.encode_publish_done(done).unwrap())]),
  )
  ignore(server.take_notices())
  assert_eq(server.remove_published_track(request_id), Ok(()))
}

///|
test "set_largest_published_location seeds cache tail for peer subscriptions" {
  let server = server_session_ready()
  let track = client_track(b"video")
  let (publisher_id, track_alias) = server
    .register_published_track(track)
    .unwrap()
  assert_eq(
    server.set_largest_published_location(publisher_id, 5UL, 9UL),
    Ok(()),
  )
  assert_eq(
    server.set_largest_published_location(publisher_id, 5UL, 8UL),
    Ok(()),
  )
  assert_eq(
    server.set_largest_published_location(publisher_id, 4UL, 100UL),
    Ok(()),
  )
  assert_eq(
    server.set_largest_published_location(publisher_id, 5UL, 9UL),
    Ok(()),
  )
  assert_eq(
    server.set_largest_published_location(RequestId(99UL), 0UL, 0UL),
    Err(UnknownRequest),
  )

  let fill = @protocol.MessageParameter::{
    kind: 0x23UL,
    value: FillParameters([
      { kind: 0x21UL, value: LocationFilter(AbsoluteStart(5UL, 0UL)), },
    ]),
  }
  let peer_request = @session.InboundRequest::new(2UL, 40)
  assert_eq(
    server.receive(InboundStreamStarted(StreamId(40), Bidirectional)),
    Ok([]),
  )
  assert_eq(
    server.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe({
          request_id: 2UL,
          track,
          parameters: [fill],
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(server.take_notices(), [
    Subscribe(PeerSubscriptionRequestedNotice(peer_request, track, [fill])),
  ])
  let ok = @protocol.encode_subscribe_ok({
    track_alias: track_alias.to_uint64(),
    parameters: [{ kind: 0x09UL, value: Location(5UL, 9UL), }],
    properties: b"",
  }).unwrap()
  assert_eq(
    server.accept_subscription(peer_request),
    Ok([SendChunk(StreamId(40), ok), OpenStream(Unidirectional, FetchData(2UL))]),
  )
  assert_eq(
    server.fill_fetch_bounds(RequestId(2UL)),
    Some(({ group: 5UL, object: 0UL, }, { group: 5UL, object: 10UL, })),
  )
}

///|
test "set_largest_published_location validates local accepted publishing request" {
  let server = server_session_ready()
  let track = client_track(b"video")
  assert_eq(
    server.set_largest_published_location(RequestId(1UL), 0UL, 0UL),
    Err(UnknownRequest),
  )
  let (subscribe_id, _) = server.subscribe_track(track).unwrap()
  assert_eq(
    server.set_largest_published_location(subscribe_id, 0UL, 0UL),
    Err(UnexpectedMessage),
  )
  let other = client_track(b"audio")
  let (publish_id, _) = server.publish_track(other, TrackAlias(1UL)).unwrap()
  assert_eq(
    server.set_largest_published_location(publish_id, 1UL, 2UL),
    Err(UnexpectedMessage),
  )
  let publish_bytes = @protocol.encode_publish({
    request_id: publish_id.to_uint64(),
    track: other,
    track_alias: 1UL,
    parameters: [],
    properties: b"",
  }).unwrap()
  assert_eq(
    server.receive(StreamOpened(Request(publish_id), StreamId(20))),
    Ok([SendChunk(StreamId(20), publish_bytes)]),
  )
  assert_eq(
    server.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_request_ok({ parameters: [], properties: b"", }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(server.take_notices())
  assert_eq(server.set_largest_published_location(publish_id, 1UL, 2UL), Ok(()))
  assert_eq(server.set_largest_published_location(publish_id, 1UL, 1UL), Ok(()))
  ignore(server.close(0UL, b""))
  assert_eq(
    server.set_largest_published_location(publish_id, 2UL, 0UL),
    Err(SessionClosed),
  )
}

///|
test "allocate_track_alias returns distinct aliases usable by publish_track" {
  let not_ready = @session.Session::new(Server, Draft22, { options: [], }).unwrap()
  assert_eq(not_ready.allocate_track_alias(), Err(HandshakeNotComplete))

  let server = server_session_ready()
  let first = server.allocate_track_alias().unwrap()
  let second = server.allocate_track_alias().unwrap()
  assert_eq(first, TrackAlias(1UL))
  assert_eq(second, TrackAlias(2UL))
  assert_true(first != second)

  let track_a = client_track(b"video")
  let track_b = client_track(b"audio")
  let (first_id, first_actions) = server.publish_track(track_a, first).unwrap()
  assert_eq(first_id, RequestId(1UL))
  assert_eq(first_actions, [OpenStream(Bidirectional, Request(1))])
  let (second_id, second_actions) = server
    .publish_track(track_b, second)
    .unwrap()
  assert_eq(second_id, RequestId(3UL))
  assert_eq(second_actions, [OpenStream(Bidirectional, Request(3))])

  let third = server.allocate_track_alias().unwrap()
  assert_eq(third, TrackAlias(3UL))
  ignore(server.close(0UL, b""))
  assert_eq(server.allocate_track_alias(), Err(SessionClosed))
}

///|
test "server accepts duplicate local publications with distinct aliases and explicit publisher" {
  let server = server_session_ready()
  let track = client_track(b"video")
  let (pub_a, actions_a) = server.publish_track(track, TrackAlias(1UL)).unwrap()
  assert_eq(pub_a, RequestId(1UL))
  assert_eq(actions_a, [OpenStream(Bidirectional, Request(1))])
  let (pub_b, actions_b) = server.publish_track(track, TrackAlias(2UL)).unwrap()
  assert_eq(pub_b, RequestId(3UL))
  assert_eq(actions_b, [OpenStream(Bidirectional, Request(3))])

  let publish_ok = @protocol.encode_request_ok({
    parameters: [],
    properties: b"",
  }).unwrap()
  ignore(server.receive(StreamOpened(Request(pub_a), StreamId(20))))
  ignore(server.receive(StreamData(StreamId(20), publish_ok)))
  ignore(server.take_notices())
  ignore(server.receive(StreamOpened(Request(pub_b), StreamId(22))))
  ignore(server.receive(StreamData(StreamId(22), publish_ok)))
  ignore(server.take_notices())

  let req_a = @session.InboundRequest::new(2UL, 40)
  ignore(server.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  ignore(
    server.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe({ request_id: 2UL, track, parameters: [], }).unwrap(),
      ),
    ),
  )
  ignore(server.take_notices())
  assert_eq(
    server.accept_subscription(req_a, publisher=Some(pub_a)),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_subscribe_ok({
          track_alias: 1UL,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ]),
  )
  ignore(server.take_notices())

  let req_b = @session.InboundRequest::new(4UL, 42)
  ignore(server.receive(InboundStreamStarted(StreamId(42), Bidirectional)))
  ignore(
    server.receive(
      StreamData(
        StreamId(42),
        @protocol.encode_subscribe({ request_id: 4UL, track, parameters: [], }).unwrap(),
      ),
    ),
  )
  ignore(server.take_notices())
  assert_eq(
    server.accept_subscription(req_b, publisher=Some(pub_b)),
    Ok([
      SendChunk(
        StreamId(42),
        @protocol.encode_subscribe_ok({
          track_alias: 2UL,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ]),
  )
  ignore(server.take_notices())

  let header_a = @protocol.SubgroupHeader::{
    track_alias: 1UL,
    group_id: 0UL,
    subgroup_id_mode: Zero,
    publisher_priority: None,
    end_of_group: true,
    first_object: true,
    has_properties: false,
  }
  let (token_a, _) = server.open_object_stream(StreamId(40), header_a).unwrap()
  assert_eq(
    server.receive(StreamOpened(Object(token_a), StreamId(50))),
    Ok([SendChunk(StreamId(50), @protocol.encode_subgroup_header(header_a))]),
  )
  let header_b = @protocol.SubgroupHeader::{
    track_alias: 2UL,
    group_id: 0UL,
    subgroup_id_mode: Zero,
    publisher_priority: None,
    end_of_group: true,
    first_object: true,
    has_properties: false,
  }
  let (token_b, _) = server.open_object_stream(StreamId(42), header_b).unwrap()
  assert_eq(
    server.receive(StreamOpened(Object(token_b), StreamId(52))),
    Ok([SendChunk(StreamId(52), @protocol.encode_subgroup_header(header_b))]),
  )
  assert_eq(
    server.open_object_stream(StreamId(40), header_b),
    Err(Track(AliasMismatch)),
  )

  // Supplied publisher must be a valid locally initiated Publishing record for
  // the same track.
  let other_track = client_track(b"other")
  let (other_id, _) = server.register_published_track(other_track).unwrap()
  let req_wrong = @session.InboundRequest::new(6UL, 44)
  ignore(server.receive(InboundStreamStarted(StreamId(44), Bidirectional)))
  ignore(
    server.receive(
      StreamData(
        StreamId(44),
        @protocol.encode_subscribe({ request_id: 6UL, track, parameters: [], }).unwrap(),
      ),
    ),
  )
  ignore(server.take_notices())
  assert_eq(
    server.accept_subscription(req_wrong, publisher=Some(other_id)),
    Err(TrackNotPublished),
  )
  assert_eq(
    server.accept_subscription(req_wrong, publisher=Some(RequestId(99UL))),
    Err(TrackNotPublished),
  )
}

///|
test "duplicate direct subscriptions retain independent registrations" {
  let server = server_session_ready()
  let track = client_track(b"video")
  let (pub_a, alias_a) = server.register_published_track(track).unwrap()
  let (pub_b, alias_b) = server.register_published_track(track).unwrap()
  assert_eq(alias_a, TrackAlias(1UL))
  assert_eq(alias_b, TrackAlias(2UL))
  ignore(server.take_notices())

  for
    (request_id, stream, publisher, expected_alias) in [
      (2UL, 40L, pub_a, 1UL),
      (4UL, 42L, pub_b, 2UL),
    ] {
    ignore(
      server.receive(InboundStreamStarted(StreamId(stream), Bidirectional)),
    )
    ignore(
      server.receive(
        StreamData(
          StreamId(stream),
          @protocol.encode_subscribe({ request_id, track, parameters: [], }).unwrap(),
        ),
      ),
    )
    ignore(server.take_notices())
    assert_eq(
      server.accept_subscription(
        @session.InboundRequest::new(request_id, stream),
        publisher=Some(publisher),
      ),
      Ok([
        SendChunk(
          StreamId(stream),
          @protocol.encode_subscribe_ok({
            track_alias: expected_alias,
            parameters: [],
            properties: b"",
          }).unwrap(),
        ),
      ]),
    )
    ignore(server.take_notices())
  }

  assert_eq(
    server.receive(StreamReset(StreamId(40), 1UL)),
    Ok([AbortSend(StreamId(40), 1UL)]),
  )
  assert_eq(server.take_notices(), [
    Subscribe(
      PeerSubscriptionEndedNotice(@session.InboundRequest::new(2UL, 40), track),
    ),
  ])
  assert_eq(server.remove_published_track(pub_a), Ok(()))
  assert_eq(server.track_alias_for_request(pub_a), None)
  assert_eq(server.track_alias_for_request(pub_b), Some(alias_b))

  let header = @protocol.SubgroupHeader::{
    track_alias: 2UL,
    group_id: 0UL,
    subgroup_id_mode: Zero,
    publisher_priority: None,
    end_of_group: true,
    first_object: true,
    has_properties: false,
  }
  assert_true(server.open_object_stream(StreamId(42), header) is Ok(_))

  assert_eq(
    server.receive(StreamReset(StreamId(42), 1UL)),
    Ok([AbortSend(StreamId(42), 1UL)]),
  )
  assert_eq(server.take_notices(), [
    Subscribe(
      PeerSubscriptionEndedNotice(@session.InboundRequest::new(4UL, 42), track),
    ),
  ])
  assert_eq(server.remove_published_track(pub_b), Ok(()))
}
