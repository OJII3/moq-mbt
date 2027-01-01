///|
fn token_test_track() -> @protocol.TrackName {
  { namespace_fields: [b"demo"], name: b"video", }
}

///|
fn token_test_setup(
  tokens : Array[@protocol.AuthToken],
  limit : UInt64?,
) -> @protocol.Setup {
  let options : Array[@protocol.SetupOption] = []
  for token in tokens {
    options.push(@protocol.auth_token_setup_option(token))
  }
  match limit {
    Some(value) =>
      options.push({
        kind: @protocol.setup_option_max_auth_token_cache_size,
        value: Integer(value),
      })
    None => ()
  }
  { options, }
}

///|
fn token_test_server_session(local_limit : UInt64) -> Session {
  let session = Session::new(
    Server,
    Draft22,
    token_test_setup([], Some(local_limit)),
  ).unwrap()
  session.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  ignore(
    session.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=65535),
    ),
  )
  ignore(session.start())
  ignore(session.take_notices())
  ignore(session.receive(StreamOpened(Control, StreamId(10))))
  ignore(session.take_notices())
  ignore(session.receive(InboundStreamStarted(StreamId(11), Unidirectional)))
  session
}

///|
fn token_test_server_ready(
  local_limit : UInt64,
  peer_setup : @protocol.Setup,
) -> Session {
  let session = token_test_server_session(local_limit)
  let frame = @protocol.encode_setup(peer_setup).unwrap()
  ignore(session.receive(StreamData(StreamId(11), frame)))
  ignore(session.take_notices())
  ignore(session.receive(SendCompleted(StreamId(10), Sent)))
  ignore(session.take_notices())
  session
}

///|
fn token_test_client_ready(
  local_tokens : Array[@protocol.AuthToken],
  peer_limit : UInt64?,
) -> Session {
  let session = Session::new(
    Client,
    Draft22,
    token_test_setup(local_tokens, None),
  ).unwrap()
  session.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  ignore(
    session.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=65535),
    ),
  )
  ignore(session.start())
  ignore(session.take_notices())
  ignore(session.receive(StreamOpened(Control, StreamId(10))))
  ignore(session.take_notices())
  ignore(session.receive(InboundStreamStarted(StreamId(11), Unidirectional)))
  let frame = @protocol.encode_setup(token_test_setup([], peer_limit)).unwrap()
  ignore(session.receive(StreamData(StreamId(11), frame)))
  ignore(session.take_notices())
  ignore(session.receive(SendCompleted(StreamId(10), Sent)))
  ignore(session.take_notices())
  session
}

///|
fn token_test_peer_subscribe(
  session : Session,
  stream : Int64,
  request_id : UInt64,
  parameters : Array[@protocol.MessageParameter],
) -> Result[Array[SessionAction], SessionError] {
  ignore(session.receive(InboundStreamStarted(StreamId(stream), Bidirectional)))
  session.receive(
    StreamData(
      StreamId(stream),
      @protocol.encode_subscribe({
        request_id,
        track: token_test_track(),
        parameters,
      }).unwrap(),
    ),
  )
}

///|
fn token_test_error_code(actions : Array[SessionAction]) -> UInt64? {
  for action in actions {
    match action {
      SendFin(_, bytes) | SendChunk(_, bytes) =>
        match @protocol.decode_control(bytes) {
          Complete(RequestError(error), _) => return Some(error.code)
          _ => ()
        }
      _ => ()
    }
  }
  None
}

///|
fn token_test_client_subscribe(
  session : Session,
  parameters : Array[@protocol.MessageParameter],
) -> Bytes raise {
  let (request_id, _) = session
    .subscribe_track(token_test_track(), parameters~)
    .unwrap()
  let actions = session
    .receive(StreamOpened(Request(request_id), StreamId(30)))
    .unwrap()
  match actions {
    [SendChunk(StreamId(_), bytes)] => bytes
    _ => fail("expected a SUBSCRIBE SendChunk")
  }
}

///|
test "SETUP REGISTER registers an alias and USE_ALIAS resolves in SUBSCRIBE" {
  let server = token_test_server_ready(
    17UL,
    token_test_setup([Register(1, 7, b"x")], None),
  )
  assert_eq(server.auth_tokens(), [
    { token_alias: 1UL, token_type: 7UL, value: b"x", expired: false, },
  ])
  let actions = token_test_peer_subscribe(server, 40, 0, [
    AuthorizationToken(UseAlias(1)),
  ])
  assert_eq(actions, Ok([]))
  assert_eq(server.state(), Active)
  let notices = server.take_notices()
  assert_true(
    notices.contains(
      Subscribe(
        PeerSubscriptionRequestedNotice(
          InboundRequest::new(RequestId(0UL), StreamId(40)),
          token_test_track(),
          [AuthorizationToken(UseValue(7, b"x"))],
        ),
      ),
    ),
  )
}

///|
test "SETUP REGISTER over the local cache limit is treated as USE_VALUE" {
  let server = token_test_server_ready(
    0UL,
    token_test_setup([Register(1, 7, b"x")], None),
  )
  assert_eq(server.auth_tokens(), [])
  assert_eq(server.state(), Active)
  let actions = token_test_peer_subscribe(server, 40, 0, [
    AuthorizationToken(UseAlias(1)),
  ])
  assert_eq(actions, Ok([CloseConnection(0x17UL, b"")]))
}

///|
test "SETUP REGISTER at the exact cache limit is registered" {
  let exact = token_test_server_ready(
    17UL,
    token_test_setup([Register(1, 7, b"x")], None),
  )
  assert_eq(exact.auth_tokens().length(), 1)
  let over = token_test_server_ready(
    16UL,
    token_test_setup([Register(1, 7, b"x")], None),
  )
  assert_eq(over.auth_tokens().length(), 0)
}

///|
test "client SETUP DELETE and USE_ALIAS close with PROTOCOL_VIOLATION" {
  let tokens : Array[@protocol.AuthToken] = [Delete(1), UseAlias(1)]
  for token in tokens {
    let server = token_test_server_session(100UL)
    let frame = @protocol.encode_setup(token_test_setup([token], None)).unwrap()
    assert_eq(
      server.receive(StreamData(StreamId(11), frame)),
      Ok([CloseConnection(3UL, b"")]),
    )
  }
}

///|
test "client receiving server SETUP processes DELETE without PROTOCOL_VIOLATION" {
  let client = Session::new(Client, Draft22, token_test_setup([], Some(100UL))).unwrap()
  client.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  ignore(
    client.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=65535),
    ),
  )
  ignore(client.start())
  ignore(client.take_notices())
  ignore(client.receive(StreamOpened(Control, StreamId(10))))
  ignore(client.take_notices())
  ignore(client.receive(InboundStreamStarted(StreamId(11), Unidirectional)))
  let peer_setup = token_test_setup([Register(1, 7, b"x"), Delete(1)], None)
  let frame = @protocol.encode_setup(peer_setup).unwrap()
  assert_eq(client.receive(StreamData(StreamId(11), frame)), Ok([]))
  ignore(client.take_notices())
  assert_eq(client.state(), Active)
  assert_eq(client.auth_tokens(), [])
}

///|
test "malformed token structure in SETUP closes with KEY_VALUE_FORMATTING_ERROR" {
  let server = token_test_server_session(100UL)
  let peer_setup = @protocol.Setup::{
    options: [
      { kind: @protocol.setup_option_auth_token, value: Data(b"token"), },
    ],
  }
  let frame = @protocol.encode_setup(peer_setup).unwrap()
  assert_eq(
    server.receive(StreamData(StreamId(11), frame)),
    Ok([CloseConnection(6UL, b"")]),
  )
}

///|
test "malformed token structure in a message parameter closes with KEY_VALUE_FORMATTING_ERROR" {
  let server = token_test_server_ready(100UL, token_test_setup([], None))
  ignore(server.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  let invalid_request_update = b"\x02\x00\x05\x02\x01\x03\x01\x04"
  assert_eq(
    server.receive(StreamData(StreamId(40), invalid_request_update)),
    Ok([CloseConnection(6UL, b"")]),
  )
}

///|
test "non-SETUP REGISTER over the local cache limit closes with AUTH_TOKEN_CACHE_OVERFLOW" {
  let server = token_test_server_ready(16UL, token_test_setup([], None))
  let actions = token_test_peer_subscribe(server, 40, 0, [
    AuthorizationToken(Register(1, 7, b"x")),
  ])
  assert_eq(actions, Ok([CloseConnection(0x13UL, b"")]))
}

///|
test "duplicate alias registration closes with DUPLICATE_AUTH_TOKEN_ALIAS" {
  let server = token_test_server_ready(100UL, token_test_setup([], None))
  let first = token_test_peer_subscribe(server, 40, 0, [
    AuthorizationToken(Register(1, 7, b"x")),
  ])
  assert_eq(first, Ok([]))
  let second = token_test_peer_subscribe(server, 42, 2, [
    AuthorizationToken(Register(1, 7, b"y")),
  ])
  assert_eq(second, Ok([CloseConnection(0x14UL, b"")]))
}

///|
test "unknown alias USE_ALIAS and DELETE close with UNKNOWN_AUTH_TOKEN_ALIAS" {
  let server = token_test_server_ready(100UL, token_test_setup([], None))
  assert_eq(
    token_test_peer_subscribe(server, 40, 0, [AuthorizationToken(UseAlias(2))]),
    Ok([CloseConnection(0x17UL, b"")]),
  )
  let second = token_test_server_ready(100UL, token_test_setup([], None))
  assert_eq(
    token_test_peer_subscribe(second, 40, 0, [AuthorizationToken(Delete(2))]),
    Ok([CloseConnection(0x17UL, b"")]),
  )
}

///|
test "expired alias retains cache and rejects USE_ALIAS with EXPIRED_AUTH_TOKEN" {
  let server = token_test_server_ready(
    100UL,
    token_test_setup([Register(1, 7, b"x")], None),
  )
  server.expire_auth_token_alias(1UL).unwrap()
  assert_eq(server.auth_tokens(), [
    { token_alias: 1UL, token_type: 7UL, value: b"x", expired: true, },
  ])
  assert_eq(server.auth_token_cache.inbound_size_bytes, 17UL)
  let actions = token_test_peer_subscribe(server, 40, 0, [
    AuthorizationToken(UseAlias(1)),
  ])
  assert_eq(token_test_error_code(actions.unwrap()), Some(0x5UL))
  assert_eq(server.state(), Active)
  assert_eq(server.auth_token_cache.inbound_size_bytes, 17UL)
}

///|
test "duplicate resolved token value rejects the request with MALFORMED_AUTH_TOKEN and still registers" {
  let server = token_test_server_ready(100UL, token_test_setup([], None))
  let actions = token_test_peer_subscribe(server, 40, 0, [
    AuthorizationToken(Register(1, 7, b"x")),
    AuthorizationToken(UseValue(7, b"x")),
  ])
  assert_eq(token_test_error_code(actions.unwrap()), Some(0x4UL))
  assert_eq(server.state(), Active)
  assert_eq(server.auth_tokens().length(), 1)
}

///|
test "DELETE retires an alias and allows re-registration" {
  let server = token_test_server_ready(100UL, token_test_setup([], None))
  assert_eq(
    token_test_peer_subscribe(server, 40, 0, [
      AuthorizationToken(Register(1, 7, b"x")),
    ]),
    Ok([]),
  )
  assert_eq(
    token_test_peer_subscribe(server, 42, 2, [AuthorizationToken(Delete(1))]),
    Ok([]),
  )
  assert_eq(server.auth_tokens(), [])
  assert_eq(
    token_test_peer_subscribe(server, 44, 4, [
      AuthorizationToken(Register(1, 7, b"y")),
    ]),
    Ok([]),
  )
  assert_eq(server.auth_tokens(), [
    { token_alias: 1UL, token_type: 7UL, value: b"y", expired: false, },
  ])
}

///|
test "sender purges local SETUP aliases based on the peer MAX_AUTH_TOKEN_CACHE_SIZE" {
  let purged = token_test_client_ready([Register(1, 7, b"x")], Some(16UL))
  assert_eq(
    purged.subscribe_track(token_test_track(), parameters=[
      AuthorizationToken(UseAlias(1)),
    ]),
    Err(OutboundUnknownAuthTokenAlias),
  )
  let kept = token_test_client_ready([Register(1, 7, b"x")], Some(17UL))
  let kept_bytes = token_test_client_subscribe(kept, [
    AuthorizationToken(UseAlias(1)),
  ])
  assert_eq(
    @protocol.decode_control(kept_bytes),
    Complete(
      Subscribe({
        request_id: 0,
        track: token_test_track(),
        parameters: [AuthorizationToken(UseAlias(1))],
      }),
      kept_bytes.length(),
    ),
  )
}

///|
test "outbound REGISTER is downgraded when the peer cache cannot hold it" {
  let client = token_test_client_ready([], Some(0UL))
  let bytes = token_test_client_subscribe(client, [
    AuthorizationToken(Register(1, 7, b"x")),
  ])
  assert_eq(
    @protocol.decode_control(bytes),
    Complete(
      Subscribe({
        request_id: 0,
        track: token_test_track(),
        parameters: [AuthorizationToken(UseValue(7, b"x"))],
      }),
      bytes.length(),
    ),
  )
  assert_eq(
    client.subscribe_track(token_test_track(), parameters=[
      AuthorizationToken(UseAlias(1)),
    ]),
    Err(OutboundUnknownAuthTokenAlias),
  )
}

///|
test "outbound duplicate and unknown aliases are local errors" {
  let client = token_test_client_ready([], Some(100UL))
  let (first_id, _) = client
    .subscribe_track(token_test_track(), parameters=[
      AuthorizationToken(Register(1, 7, b"x")),
    ])
    .unwrap()
  ignore(client.receive(StreamOpened(Request(first_id), StreamId(30))).unwrap())
  assert_eq(
    client.subscribe_track(token_test_track(), parameters=[
      AuthorizationToken(Register(1, 7, b"y")),
    ]),
    Err(OutboundDuplicateAuthTokenAlias),
  )
  assert_eq(
    client.subscribe_track(token_test_track(), parameters=[
      AuthorizationToken(UseAlias(9)),
    ]),
    Err(OutboundUnknownAuthTokenAlias),
  )
}

///|
test "outbound encode failure does not commit alias registration" {
  let client = token_test_client_ready([], Some(100UL))
  let (request_id, _) = client
    .subscribe_track(token_test_track(), parameters=[
      AuthorizationToken(Register(1, 7, b"x")),
      SubscriberPriority(1),
      SubscriberPriority(2),
    ])
    .unwrap()
  assert_eq(
    client.receive(StreamOpened(Request(request_id), StreamId(30))),
    Err(Encoding(@protocol.EncodeError::new(DuplicateParameter(0x20)))),
  )
  assert_false(client.router.has_route(StreamId(30)))
  match client.requests.track_request(request_id) {
    Some(request) => assert_true(request.core.stream is None)
    None => fail("expected SUBSCRIBE request record")
  }
  assert_eq(
    client.subscribe_track(token_test_track(), parameters=[
      AuthorizationToken(UseAlias(1)),
    ]),
    Err(OutboundUnknownAuthTokenAlias),
  )
}

///|
test "desired subscriptions normalize authorization token parameters to UseValue" {
  let client = token_test_client_ready([], Some(100UL))
  let (request_id, _) = client
    .subscribe_track(token_test_track(), parameters=[
      AuthorizationToken(Register(1, 7, b"x")),
    ])
    .unwrap()
  let desired = client.desired_subscriptions()
  assert_eq(desired.length(), 1)
  assert_eq(desired[0].parameters, [AuthorizationToken(UseValue(7, b"x"))])
  ignore(
    client.receive(StreamOpened(Request(request_id), StreamId(30))).unwrap(),
  )
}

///|
test "outbound update encode failure does not commit alias registration" {
  let client = token_test_client_ready([], Some(100UL))
  let (request_id, _) = client
    .subscribe_track(token_test_track(), parameters=[])
    .unwrap()
  ignore(
    client.receive(StreamOpened(Request(request_id), StreamId(30))).unwrap(),
  )
  ignore(
    client.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_subscribe_ok({
          track_alias: 10,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
  )
  assert_eq(
    client.update_subscription(request_id, [
      AuthorizationToken(Register(1, 7, b"x")),
      SubscriberPriority(1),
      SubscriberPriority(2),
    ]),
    Err(Encoding(@protocol.EncodeError::new(DuplicateParameter(0x20)))),
  )
  assert_eq(
    client.update_subscription(request_id, [AuthorizationToken(UseAlias(1))]),
    Err(OutboundUnknownAuthTokenAlias),
  )
}

///|
test "cross-stream USE_ALIAS before REGISTER response is rewritten to USE_VALUE" {
  let client = token_test_client_ready([], Some(100UL))
  let (first_id, _) = client
    .subscribe_track(token_test_track(), parameters=[
      AuthorizationToken(Register(1, 7, b"x")),
    ])
    .unwrap()
  ignore(client.receive(StreamOpened(Request(first_id), StreamId(30))).unwrap())
  let (second_id, _) = client
    .subscribe_track(token_test_track(), parameters=[
      AuthorizationToken(UseAlias(1)),
    ])
    .unwrap()
  let second_actions = client
    .receive(StreamOpened(Request(second_id), StreamId(32)))
    .unwrap()
  let second_bytes = match second_actions {
    [SendChunk(StreamId(_), bytes)] => bytes
    _ => fail("expected SUBSCRIBE SendChunk")
  }
  assert_eq(
    @protocol.decode_control(second_bytes),
    Complete(
      Subscribe({
        request_id: second_id.to_uint64(),
        track: token_test_track(),
        parameters: [AuthorizationToken(UseValue(7, b"x"))],
      }),
      second_bytes.length(),
    ),
  )
  ignore(
    client.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_subscribe_ok({
          track_alias: 10,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
  )
  let (third_id, _) = client
    .subscribe_track(token_test_track(), parameters=[
      AuthorizationToken(UseAlias(1)),
    ])
    .unwrap()
  let third_actions = client
    .receive(StreamOpened(Request(third_id), StreamId(34)))
    .unwrap()
  let third_bytes = match third_actions {
    [SendChunk(StreamId(_), bytes)] => bytes
    _ => fail("expected SUBSCRIBE SendChunk")
  }
  assert_eq(
    @protocol.decode_control(third_bytes),
    Complete(
      Subscribe({
        request_id: third_id.to_uint64(),
        track: token_test_track(),
        parameters: [AuthorizationToken(UseAlias(1))],
      }),
      third_bytes.length(),
    ),
  )
}

///|
test "DELETE is rejected while REGISTER or USE_ALIAS is unacknowledged" {
  let client = token_test_client_ready([], Some(100UL))
  let (first_id, _) = client
    .subscribe_track(token_test_track(), parameters=[
      AuthorizationToken(Register(1, 7, b"x")),
    ])
    .unwrap()
  ignore(client.receive(StreamOpened(Request(first_id), StreamId(30))).unwrap())
  assert_eq(
    client.subscribe_track(token_test_track(), parameters=[
      AuthorizationToken(Delete(1)),
    ]),
    Err(AuthTokenAliasUnacknowledged),
  )
  ignore(
    client.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_subscribe_ok({
          track_alias: 10,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
  )
  let (use_id, _) = client
    .subscribe_track(token_test_track(), parameters=[
      AuthorizationToken(UseAlias(1)),
    ])
    .unwrap()
  ignore(client.receive(StreamOpened(Request(use_id), StreamId(34))).unwrap())
  assert_eq(
    client.subscribe_track(token_test_track(), parameters=[
      AuthorizationToken(Delete(1)),
    ]),
    Err(AuthTokenAliasUnacknowledged),
  )
  ignore(
    client.receive(
      StreamData(
        StreamId(34),
        @protocol.encode_subscribe_ok({
          track_alias: 12,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
  )
  let (final_delete_id, _) = client
    .subscribe_track(token_test_track(), parameters=[
      AuthorizationToken(Delete(1)),
    ])
    .unwrap()
  let final_actions = client
    .receive(StreamOpened(Request(final_delete_id), StreamId(38)))
    .unwrap()
  let final_bytes = match final_actions {
    [SendChunk(StreamId(_), bytes)] => bytes
    _ => fail("expected SUBSCRIBE SendChunk")
  }
  assert_eq(
    @protocol.decode_control(final_bytes),
    Complete(
      Subscribe({
        request_id: final_delete_id.to_uint64(),
        track: token_test_track(),
        parameters: [AuthorizationToken(Delete(1))],
      }),
      final_bytes.length(),
    ),
  )
}

///|
test "SETUP duplicate resolved token values close with MALFORMED_AUTH_TOKEN" {
  let server = token_test_server_session(100UL)
  let frame = @protocol.encode_setup(
    token_test_setup([Register(1, 7, b"x"), UseValue(7, b"x")], None),
  ).unwrap()
  assert_eq(
    server.receive(StreamData(StreamId(11), frame)),
    Ok([CloseConnection(0x16UL, b"")]),
  )
}

///|
test "REGISTER is retained when an update is rejected by an early state check" {
  let server = token_test_server_ready(100UL, token_test_setup([], None))
  assert_eq(token_test_peer_subscribe(server, 40, 0, []), Ok([]))
  let update_bytes = @protocol.encode_request_update(
    { request_id: 2UL, parameters: [AuthorizationToken(Register(1, 7, b"x"))], },
    RequestStream,
  ).unwrap()
  ignore(server.receive(StreamData(StreamId(40), update_bytes)))
  assert_eq(server.auth_tokens().length(), 1)
}

///|
test "REGISTER is retained when a subscribe tracks update is rejected early" {
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let server = token_test_server_ready(100UL, token_test_setup([], None))
  ignore(server.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  assert_eq(
    server.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe_tracks({
          request_id: 2UL,
          track_namespace: prefix,
          parameters: [],
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  let tracks_update = @protocol.encode_request_update(
    {
      request_id: 4UL,
      parameters: [
        AuthorizationToken(Register(1, 7, b"x")),
        TrackNamespacePrefix(prefix),
      ],
    },
    RequestStream,
  ).unwrap()
  ignore(server.receive(StreamData(StreamId(40), tracks_update)))
  assert_eq(server.auth_tokens().length(), 1)
}

///|
test "REGISTER is retained when a fetch update is rejected by an early state check" {
  let server = token_test_server_ready(100UL, token_test_setup([], None))
  ignore(server.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  assert_eq(
    server.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_fetch({
          request_id: 2UL,
          track: token_test_track(),
          parameters: [],
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  let update = @protocol.encode_request_update(
    { request_id: 4UL, parameters: [AuthorizationToken(Register(1, 7, b"x"))], },
    FetchRequestStream,
  ).unwrap()
  ignore(server.receive(StreamData(StreamId(40), update)))
  assert_eq(server.auth_tokens().length(), 1)
}

///|
test "auth token rejection rejects all pending subscription updates and records update IDs" {
  let server = token_test_server_ready(100UL, token_test_setup([], None))
  let track = token_test_track()
  ignore(server.register_published_track(track).unwrap())
  ignore(server.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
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
  ignore(server.accept_subscription(InboundRequest::new(2UL, 40)).unwrap())
  ignore(server.take_notices())
  let first = @protocol.encode_request_update(
    { request_id: 4UL, parameters: [SubscriberPriority(1)], },
    RequestStream,
  ).unwrap()
  let second = @protocol.encode_request_update(
    { request_id: 6UL, parameters: [SubscriberPriority(2)], },
    RequestStream,
  ).unwrap()
  assert_eq(server.receive(StreamData(StreamId(40), first)), Ok([]))
  assert_eq(server.receive(StreamData(StreamId(40), second)), Ok([]))
  ignore(server.take_notices())
  let rejected = @protocol.encode_request_update(
    {
      request_id: 8UL,
      parameters: [
        AuthorizationToken(Register(1, 7, b"x")),
        AuthorizationToken(UseValue(7, b"x")),
      ],
    },
    RequestStream,
  ).unwrap()
  ignore(server.receive(StreamData(StreamId(40), rejected)))
  let notices = server.take_notices()
  let rejected_count = notices
    .filter(fn(notice) {
      match notice {
        Subscribe(PeerSubscriptionUpdateRejectedNotice(_, error)) =>
          error.code == 0x4UL
        _ => false
      }
    })
    .length()
  assert_eq(rejected_count, 3)
  assert_eq(server.auth_tokens().length(), 1)
  let reuse = @protocol.encode_request_update(
    { request_id: 4UL, parameters: [SubscriberPriority(1)], },
    RequestStream,
  ).unwrap()
  assert_eq(
    server.receive(StreamData(StreamId(40), reuse)),
    Ok([CloseConnection(4UL, b"")]),
  )
}

///|
test "auth token rejection rejects all pending namespace updates and records update IDs" {
  let server = token_test_server_ready(100UL, token_test_setup([], None))
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  ignore(server.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  assert_eq(
    server.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_publish_namespace({
          request_id: 2UL,
          track_namespace: prefix,
          parameters: [],
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(server.take_notices())
  ignore(
    server.accept_namespace_publication(InboundRequest::new(2UL, 40)).unwrap(),
  )
  ignore(server.take_notices())
  let first = @protocol.encode_request_update(
    { request_id: 4UL, parameters: [TrackNamespacePrefix(prefix)], },
    RequestStream,
  ).unwrap()
  let second = @protocol.encode_request_update(
    { request_id: 6UL, parameters: [TrackNamespacePrefix(prefix)], },
    RequestStream,
  ).unwrap()
  assert_eq(server.receive(StreamData(StreamId(40), first)), Ok([]))
  assert_eq(server.receive(StreamData(StreamId(40), second)), Ok([]))
  ignore(server.take_notices())
  let rejected = @protocol.encode_request_update(
    {
      request_id: 8UL,
      parameters: [
        AuthorizationToken(Register(1, 7, b"x")),
        AuthorizationToken(UseValue(7, b"x")),
        TrackNamespacePrefix(prefix),
      ],
    },
    RequestStream,
  ).unwrap()
  ignore(server.receive(StreamData(StreamId(40), rejected)))
  let notices = server.take_notices()
  let rejected_count = notices
    .filter(fn(notice) {
      match notice {
        Namespace(PeerNamespaceUpdateRejectedNotice(_, error)) =>
          error.code == 0x4UL
        _ => false
      }
    })
    .length()
  assert_eq(rejected_count, 3)
  assert_eq(server.auth_tokens().length(), 1)
  ignore(server.receive(InboundStreamStarted(StreamId(42), Bidirectional)))
  let reuse = @protocol.encode_publish_namespace({
    request_id: 4UL,
    track_namespace: prefix,
    parameters: [],
  }).unwrap()
  assert_eq(
    server.receive(StreamData(StreamId(42), reuse)),
    Ok([CloseConnection(4UL, b"")]),
  )
}

///|
test "auth token rejection rejects all pending subscribe tracks updates and records update IDs" {
  let server = token_test_server_ready(100UL, token_test_setup([], None))
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  ignore(server.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  assert_eq(
    server.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe_tracks({
          request_id: 2UL,
          track_namespace: prefix,
          parameters: [],
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(server.take_notices())
  ignore(server.accept_subscribe_tracks(InboundRequest::new(2UL, 40)).unwrap())
  ignore(server.take_notices())
  let first = @protocol.encode_request_update(
    { request_id: 4UL, parameters: [TrackNamespacePrefix(prefix)], },
    RequestStream,
  ).unwrap()
  let second = @protocol.encode_request_update(
    { request_id: 6UL, parameters: [TrackNamespacePrefix(prefix)], },
    RequestStream,
  ).unwrap()
  assert_eq(server.receive(StreamData(StreamId(40), first)), Ok([]))
  assert_eq(server.receive(StreamData(StreamId(40), second)), Ok([]))
  ignore(server.take_notices())
  let rejected = @protocol.encode_request_update(
    {
      request_id: 8UL,
      parameters: [
        AuthorizationToken(Register(1, 7, b"x")),
        AuthorizationToken(UseValue(7, b"x")),
        TrackNamespacePrefix(prefix),
      ],
    },
    RequestStream,
  ).unwrap()
  ignore(server.receive(StreamData(StreamId(40), rejected)))
  let notices = server.take_notices()
  let rejected_count = notices
    .filter(fn(notice) {
      match notice {
        SubscribeTracks(PeerSubscribeTracksUpdateRejectedNotice(_, error)) =>
          error.code == 0x4UL
        _ => false
      }
    })
    .length()
  assert_eq(rejected_count, 3)
  assert_eq(server.auth_tokens().length(), 1)
  ignore(server.receive(InboundStreamStarted(StreamId(42), Bidirectional)))
  let reuse = @protocol.encode_subscribe_tracks({
    request_id: 8UL,
    track_namespace: prefix,
    parameters: [],
  }).unwrap()
  assert_eq(
    server.receive(StreamData(StreamId(42), reuse)),
    Ok([CloseConnection(4UL, b"")]),
  )
}

///|
test "auth token rejection rejects all pending namespace subscription updates and records update IDs" {
  let server = token_test_server_ready(100UL, token_test_setup([], None))
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  ignore(server.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  assert_eq(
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
    Ok([]),
  )
  ignore(server.take_notices())
  ignore(
    server
    .accept_namespace_subscription(InboundRequest::new(2UL, 40), [])
    .unwrap(),
  )
  ignore(server.take_notices())
  let first = @protocol.encode_request_update(
    { request_id: 4UL, parameters: [TrackNamespacePrefix(prefix)], },
    RequestStream,
  ).unwrap()
  let second = @protocol.encode_request_update(
    { request_id: 6UL, parameters: [TrackNamespacePrefix(prefix)], },
    RequestStream,
  ).unwrap()
  assert_eq(server.receive(StreamData(StreamId(40), first)), Ok([]))
  assert_eq(server.receive(StreamData(StreamId(40), second)), Ok([]))
  ignore(server.take_notices())
  let rejected = @protocol.encode_request_update(
    {
      request_id: 8UL,
      parameters: [
        AuthorizationToken(Register(1, 7, b"x")),
        AuthorizationToken(UseValue(7, b"x")),
        TrackNamespacePrefix(prefix),
      ],
    },
    RequestStream,
  ).unwrap()
  ignore(server.receive(StreamData(StreamId(40), rejected)))
  let notices = server.take_notices()
  let rejected_count = notices
    .filter(fn(notice) {
      match notice {
        Namespace(PeerNamespaceSubscriptionUpdateRejectedNotice(_, error)) =>
          error.code == 0x4UL
        _ => false
      }
    })
    .length()
  assert_eq(rejected_count, 3)
  assert_eq(server.auth_tokens().length(), 1)
  ignore(server.receive(InboundStreamStarted(StreamId(42), Bidirectional)))
  let reuse = @protocol.encode_subscribe_namespace({
    request_id: 8UL,
    track_namespace: prefix,
    parameters: [],
  }).unwrap()
  assert_eq(
    server.receive(StreamData(StreamId(42), reuse)),
    Ok([CloseConnection(4UL, b"")]),
  )
}

///|
test "auth_tokens returns peer aliases in ascending alias order" {
  let server = token_test_server_ready(
    100UL,
    token_test_setup([Register(2, 7, b"b"), Register(1, 7, b"a")], None),
  )
  assert_eq(server.auth_tokens().map(fn(entry) { entry.token_alias }), [
    1UL, 2UL,
  ])
}

///|
test "local namespace subscription APIs carry authorization token parameters" {
  let client = token_test_client_ready([], Some(100UL))
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let (request_id, _) = client
    .subscribe_namespace(prefix, parameters=[
      AuthorizationToken(UseValue(7, b"n")),
    ])
    .unwrap()
  let actions = client
    .receive(StreamOpened(Request(request_id), StreamId(30)))
    .unwrap()
  let subscribe_namespace_bytes = match actions {
    [SendChunk(StreamId(_), bytes)] => bytes
    _ => fail("expected SUBSCRIBE_NAMESPACE SendChunk")
  }
  assert_eq(
    @protocol.decode_control(subscribe_namespace_bytes),
    Complete(
      SubscribeNamespace({
        request_id: 0UL,
        track_namespace: prefix,
        parameters: [AuthorizationToken(UseValue(7, b"n"))],
      }),
      subscribe_namespace_bytes.length(),
    ),
  )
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
  let (_, update_actions) = client
    .update_namespace_subscription(request_id, prefix, parameters=[
      AuthorizationToken(UseValue(7, b"u")),
    ])
    .unwrap()
  let update_bytes = match update_actions {
    [SendChunk(StreamId(_), bytes)] => bytes
    _ => fail("expected namespace update SendChunk")
  }
  match @protocol.decode_control(update_bytes) {
    Complete(RequestUpdate(message), _) =>
      assert_eq(message.parameters, [
        AuthorizationToken(UseValue(7, b"u")),
        TrackNamespacePrefix(prefix),
      ])
    _ => fail("expected REQUEST_UPDATE")
  }
}

///|
test "local SUBSCRIBE_TRACKS update carries authorization token parameters" {
  let client = token_test_client_ready([], Some(100UL))
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let (request_id, _) = client.subscribe_tracks(prefix).unwrap()
  ignore(client.receive(StreamOpened(Request(request_id), StreamId(30))))
  ignore(
    client.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_request_ok(
          { parameters: [], properties: b"", },
          SubscribeTracks,
        ).unwrap(),
      ),
    ),
  )
  let (_, actions) = client
    .update_subscribe_tracks(request_id, prefix, parameters=[
      AuthorizationToken(UseValue(7, b"u")),
    ])
    .unwrap()
  let bytes = match actions {
    [SendChunk(StreamId(_), bytes)] => bytes
    _ => fail("expected subscribe tracks update SendChunk")
  }
  match @protocol.decode_control(bytes) {
    Complete(RequestUpdate(message), _) =>
      assert_eq(message.parameters, [
        AuthorizationToken(UseValue(7, b"u")),
        TrackNamespacePrefix(prefix),
      ])
    _ => fail("expected REQUEST_UPDATE")
  }
}

///|
test "REQUEST_UPDATE response on a peer PUBLISH stream acknowledges outbound aliases" {
  let subscriber = token_test_client_ready([], Some(100UL))
  let track = token_test_track()
  ignore(subscriber.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_publish({
          request_id: 1UL,
          track,
          track_alias: 1UL,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(subscriber.take_notices())
  ignore(subscriber.accept_publication(InboundRequest::new(1UL, 40)).unwrap())
  ignore(subscriber.take_notices())
  ignore(
    subscriber
    .update_subscription(RequestId(1UL), [
      AuthorizationToken(Register(1, 7, b"x")),
    ])
    .unwrap(),
  )
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_publish_state_notify({ parameters: [], }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(subscriber.take_notices())
  let (before_id, _) = subscriber
    .subscribe_track(track, parameters=[AuthorizationToken(UseAlias(1))])
    .unwrap()
  let before_actions = subscriber
    .receive(StreamOpened(Request(before_id), StreamId(30)))
    .unwrap()
  let before_bytes = match before_actions {
    [SendChunk(StreamId(_), bytes)] => bytes
    _ => fail("expected SUBSCRIBE SendChunk")
  }
  assert_eq(
    @protocol.decode_control(before_bytes),
    Complete(
      Subscribe({
        request_id: before_id.to_uint64(),
        track,
        parameters: [AuthorizationToken(UseValue(7, b"x"))],
      }),
      before_bytes.length(),
    ),
  )
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_request_ok(
          { parameters: [], properties: b"", },
          RequestUpdate,
        ).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(subscriber.take_notices())
  let (after_id, _) = subscriber
    .subscribe_track(track, parameters=[AuthorizationToken(UseAlias(1))])
    .unwrap()
  let after_actions = subscriber
    .receive(StreamOpened(Request(after_id), StreamId(32)))
    .unwrap()
  let after_bytes = match after_actions {
    [SendChunk(StreamId(_), bytes)] => bytes
    _ => fail("expected SUBSCRIBE SendChunk")
  }
  assert_eq(
    @protocol.decode_control(after_bytes),
    Complete(
      Subscribe({
        request_id: after_id.to_uint64(),
        track,
        parameters: [AuthorizationToken(UseAlias(1))],
      }),
      after_bytes.length(),
    ),
  )
}

///|
test "SETUP Register plus UseAlias duplicate closes 0x16 including downgraded Register" {
  for local_limit in [100UL, 0UL] {
    let client = Session::new(
      Client,
      Draft22,
      token_test_setup([], Some(local_limit)),
    ).unwrap()
    client.set_stream_delivery_capability(committed=true, abort_after_fin=true)
    ignore(
      client.receive(
        DatagramSendCapabilityChanged(enabled=true, max_length=65535),
      ),
    )
    ignore(client.start())
    ignore(client.take_notices())
    ignore(client.receive(StreamOpened(Control, StreamId(10))))
    ignore(client.take_notices())
    ignore(client.receive(InboundStreamStarted(StreamId(11), Unidirectional)))
    let peer_setup = token_test_setup([Register(1, 7, b"x"), UseAlias(1)], None)
    let frame = @protocol.encode_setup(peer_setup).unwrap()
    assert_eq(
      client.receive(StreamData(StreamId(11), frame)),
      Ok([CloseConnection(0x16UL, b"")]),
    )
  }
}

///|
test "local SETUP with duplicate resolved token values is rejected at Session::new" {
  let cases : Array[Array[@protocol.AuthToken]] = [
    [Register(1, 7, b"x"), Register(2, 7, b"x")],
    [UseValue(7, b"x"), UseValue(7, b"x")],
    [Register(1, 7, b"x"), UseAlias(1)],
  ]
  for tokens in cases {
    let setup = token_test_setup(tokens, None)
    match Session::new(Server, Draft22, setup) {
      Ok(_) => fail("expected duplicate local SETUP token error")
      Err(error) => assert_eq(error, MalformedAuthToken)
    }
  }
}

///|
test "FETCH auth token rejection rejects all pending updates and terminates the fetch" {
  let server = token_test_server_ready(100UL, token_test_setup([], None))
  let track = token_test_track()
  ignore(server.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  assert_eq(
    server.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_fetch({ request_id: 2UL, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(server.take_notices())
  ignore(
    server
    .accept_fetch(InboundRequest::new(2UL, 40), {
      end_of_track: 0,
      end_location: { group: 0UL, object: 3UL, },
      parameters: [],
      track_properties: b"",
    })
    .unwrap(),
  )
  ignore(server.take_notices())
  ignore(server.receive(StreamOpened(FetchData(2UL), StreamId(42))))
  ignore(server.take_notices())
  let first = @protocol.encode_request_update(
    { request_id: 4UL, parameters: [SubscriberPriority(1)], },
    FetchRequestStream,
  ).unwrap()
  let second = @protocol.encode_request_update(
    { request_id: 6UL, parameters: [SubscriberPriority(2)], },
    FetchRequestStream,
  ).unwrap()
  assert_eq(server.receive(StreamData(StreamId(40), first)), Ok([]))
  assert_eq(server.receive(StreamData(StreamId(40), second)), Ok([]))
  ignore(server.take_notices())
  let rejected = @protocol.encode_request_update(
    {
      request_id: 8UL,
      parameters: [
        AuthorizationToken(Register(1, 7, b"x")),
        AuthorizationToken(UseValue(7, b"x")),
      ],
    },
    FetchRequestStream,
  ).unwrap()
  let actions = server.receive(StreamData(StreamId(40), rejected)).unwrap()
  assert_true(
    actions.contains(
      SendChunk(
        StreamId(40),
        @protocol.encode_request_error(auth_token_request_error(0x4UL)).unwrap(),
      ),
    ),
  )
  assert_true(actions.contains(AbortSend(StreamId(42), 0x4UL)))
  let notices = server.take_notices()
  for rejected_id in [4UL, 6UL, 8UL] {
    assert_true(
      notices.contains(
        Fetch(
          PeerFetchUpdateRejectedNotice(
            InboundRequestUpdate::new(2UL, rejected_id, 40),
            auth_token_request_error(0x4UL),
          ),
        ),
      ),
    )
  }
  assert_eq(server.auth_tokens().length(), 1)
  ignore(server.receive(InboundStreamStarted(StreamId(44), Bidirectional)))
  let reuse = @protocol.encode_fetch({ request_id: 4UL, track, parameters: [], }).unwrap()
  assert_eq(
    server.receive(StreamData(StreamId(44), reuse)),
    Ok([CloseConnection(4UL, b"")]),
  )
}

///|
test "pending outbound alias state is released when a request stream ends" {
  let client = token_test_client_ready([], Some(100UL))
  let track = token_test_track()
  let (first_id, _) = client
    .subscribe_track(track, parameters=[
      AuthorizationToken(Register(1, 7, b"x")),
    ])
    .unwrap()
  ignore(client.receive(StreamOpened(Request(first_id), StreamId(30))).unwrap())
  ignore(client.receive(StreamReset(StreamId(30), 0UL)))
  assert_eq(
    client.subscribe_track(track, parameters=[AuthorizationToken(UseAlias(1))]),
    Err(OutboundUnknownAuthTokenAlias),
  )
  let second = token_test_client_ready([], Some(100UL))
  let (ack_id, _) = second
    .subscribe_track(track, parameters=[
      AuthorizationToken(Register(1, 7, b"y")),
    ])
    .unwrap()
  ignore(second.receive(StreamOpened(Request(ack_id), StreamId(30))).unwrap())
  ignore(
    second.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_subscribe_ok({
          track_alias: 10,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
  )
  let (use_id, _) = second
    .subscribe_track(track, parameters=[AuthorizationToken(UseAlias(1))])
    .unwrap()
  ignore(second.receive(StreamOpened(Request(use_id), StreamId(32))).unwrap())
  assert_eq(
    second.subscribe_track(track, parameters=[AuthorizationToken(Delete(1))]),
    Err(AuthTokenAliasUnacknowledged),
  )
  ignore(second.cancel_request(use_id))
  let (delete_id, _) = second
    .subscribe_track(track, parameters=[AuthorizationToken(Delete(1))])
    .unwrap()
  let actions = second
    .receive(StreamOpened(Request(delete_id), StreamId(34)))
    .unwrap()
  let bytes = match actions {
    [SendChunk(StreamId(_), bytes)] => bytes
    _ => fail("expected SUBSCRIBE SendChunk")
  }
  assert_eq(
    @protocol.decode_control(bytes),
    Complete(
      Subscribe({
        request_id: delete_id.to_uint64(),
        track,
        parameters: [AuthorizationToken(Delete(1))],
      }),
      bytes.length(),
    ),
  )
}

///|
test "resubscribe resends normalized authorization token parameters" {
  let client = token_test_client_ready([Register(1, 7, b"y")], Some(100UL))
  let track = token_test_track()
  let original : Array[@protocol.MessageParameter] = [
    AuthorizationToken(UseAlias(1)),
    AuthorizationToken(Register(2, 7, b"x")),
  ]
  let (request_id, _) = client
    .subscribe_track(track, parameters=original)
    .unwrap()
  ignore(
    client.receive(StreamOpened(Request(request_id), StreamId(30))).unwrap(),
  )
  ignore(
    client.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_subscribe_ok({
          track_alias: 10,
          parameters: [LargestObject(1UL, 2UL)],
          properties: b"",
        }).unwrap(),
      ),
    ),
  )
  ignore(client.take_notices())
  let desired = client.desired_subscriptions()
  let resolved : Array[@protocol.MessageParameter] = [
    AuthorizationToken(UseValue(7, b"y")),
    AuthorizationToken(UseValue(7, b"x")),
  ]
  assert_eq(desired, [{ track, parameters: resolved, }])
  let reconnected = Session::new(
    Client,
    Draft22,
    { options: [], },
    desired_subscriptions=desired,
  ).unwrap()
  reconnected.set_stream_delivery_capability(
    committed=true,
    abort_after_fin=true,
  )
  ignore(
    reconnected.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=65535),
    ),
  )
  ignore(reconnected.start())
  ignore(reconnected.take_notices())
  ignore(reconnected.receive(StreamOpened(Control, StreamId(10))))
  ignore(reconnected.take_notices())
  ignore(
    reconnected.receive(InboundStreamStarted(StreamId(11), Unidirectional)),
  )
  let frame = @protocol.encode_setup(token_test_setup([], None)).unwrap()
  let actions = reconnected.receive(StreamData(StreamId(11), frame)).unwrap()
  assert_true(
    actions.contains(OpenStream(Bidirectional, Request(RequestId(0UL)))),
  )
  let open_actions = reconnected
    .receive(StreamOpened(Request(RequestId(0UL)), StreamId(30)))
    .unwrap()
  let bytes = match open_actions {
    [SendChunk(StreamId(_), bytes)] => bytes
    _ => fail("expected resubscribe SendChunk")
  }
  assert_eq(
    @protocol.decode_control(bytes),
    Complete(
      Subscribe({ request_id: 0UL, track, parameters: resolved, }),
      bytes.length(),
    ),
  )
}

///|
test "register_published_track normalizes local authorization token metadata" {
  let client = token_test_client_ready([], Some(100UL))
  let track = token_test_track()
  let (request_id, _) = client
    .register_published_track(track, parameters=[
      AuthorizationToken(Register(1, 7, b"x")),
    ])
    .unwrap()
  match client.requests.track_request(request_id) {
    Some(request) =>
      assert_eq(request.parameters, [AuthorizationToken(UseValue(7, b"x"))])
    None => fail("expected published track record")
  }
}

///|
test "peer SETUP downgraded alias DELETE removes the temporary mapping" {
  let client = Session::new(Client, Draft22, token_test_setup([], Some(0UL))).unwrap()
  client.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  ignore(
    client.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=65535),
    ),
  )
  ignore(client.start())
  ignore(client.take_notices())
  ignore(client.receive(StreamOpened(Control, StreamId(10))))
  ignore(client.take_notices())
  ignore(client.receive(InboundStreamStarted(StreamId(11), Unidirectional)))
  let frame = @protocol.encode_setup(
    token_test_setup([Register(1, 7, b"x"), Delete(1)], None),
  ).unwrap()
  assert_eq(client.receive(StreamData(StreamId(11), frame)), Ok([]))
  ignore(client.take_notices())
  assert_eq(client.state(), Active)
  assert_eq(client.auth_tokens(), [])
}

///|
test "only response control messages acknowledge outbound auth tokens" {
  assert_true(
    control_message_acknowledges_auth_tokens(
      RequestOk({ parameters: [], properties: b"", }),
    ),
  )
  assert_true(
    control_message_acknowledges_auth_tokens(
      RequestError({
        code: 0UL,
        retry_interval: 0UL,
        reason: b"",
        redirect: b"",
      }),
    ),
  )
  assert_true(
    control_message_acknowledges_auth_tokens(
      SubscribeOk({ track_alias: 1UL, parameters: [], properties: b"", }),
    ),
  )
  assert_true(
    control_message_acknowledges_auth_tokens(
      FetchOk({
        end_of_track: 0,
        end_location: { group: 0UL, object: 0UL, },
        parameters: [],
        track_properties: b"",
      }),
    ),
  )
  assert_false(
    control_message_acknowledges_auth_tokens(
      RequestUpdate({ request_id: 0UL, parameters: [], }),
    ),
  )
  assert_false(
    control_message_acknowledges_auth_tokens(
      GoAway({ uri: b"", timeout_ms: 0UL, }),
    ),
  )
  assert_false(
    control_message_acknowledges_auth_tokens(
      PublishDone({ code: 0UL, stream_count: 0UL, reason: b"", }),
    ),
  )
  assert_false(
    control_message_acknowledges_auth_tokens(
      PublishStateNotify({ parameters: [], }),
    ),
  )
}

///|
test "pending alias state is released on peer FIN, STOP_SENDING, fetch cancel, and namespace cancel" {
  let track = token_test_track()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let fin_client = token_test_client_ready([], Some(100UL))
  let (fin_id, _) = fin_client
    .subscribe_track(track, parameters=[
      AuthorizationToken(Register(1, 7, b"x")),
    ])
    .unwrap()
  ignore(
    fin_client.receive(StreamOpened(Request(fin_id), StreamId(30))).unwrap(),
  )
  ignore(fin_client.receive(InboundStreamFinished(StreamId(30))))
  assert_eq(
    fin_client.subscribe_track(track, parameters=[
      AuthorizationToken(UseAlias(1)),
    ]),
    Err(OutboundUnknownAuthTokenAlias),
  )
  let stop_client = token_test_client_ready([], Some(100UL))
  let (stop_id, _) = stop_client
    .subscribe_track(track, parameters=[
      AuthorizationToken(Register(1, 7, b"x")),
    ])
    .unwrap()
  ignore(
    stop_client.receive(StreamOpened(Request(stop_id), StreamId(30))).unwrap(),
  )
  ignore(stop_client.receive(SendStopped(StreamId(30), 1UL)))
  assert_eq(
    stop_client.subscribe_track(track, parameters=[
      AuthorizationToken(UseAlias(1)),
    ]),
    Err(OutboundUnknownAuthTokenAlias),
  )
  let fetch_client = token_test_client_ready([], Some(100UL))
  let (fetch_id, _) = fetch_client
    .fetch_track(
      track,
      { group: 0UL, object: 0UL, },
      { group: 0UL, object: 4UL, },
      [AuthorizationToken(Register(1, 7, b"x"))],
    )
    .unwrap()
  ignore(
    fetch_client.receive(StreamOpened(Request(fetch_id), StreamId(30))).unwrap(),
  )
  ignore(fetch_client.cancel_request(fetch_id))
  assert_eq(
    fetch_client.subscribe_track(track, parameters=[
      AuthorizationToken(UseAlias(1)),
    ]),
    Err(OutboundUnknownAuthTokenAlias),
  )
  let namespace_client = token_test_client_ready([], Some(100UL))
  let (namespace_id, _) = namespace_client
    .subscribe_namespace(prefix, parameters=[
      AuthorizationToken(Register(1, 7, b"x")),
    ])
    .unwrap()
  ignore(
    namespace_client
    .receive(StreamOpened(Request(namespace_id), StreamId(30)))
    .unwrap(),
  )
  ignore(namespace_client.cancel_request(namespace_id))
  assert_eq(
    namespace_client.subscribe_track(track, parameters=[
      AuthorizationToken(UseAlias(1)),
    ]),
    Err(OutboundUnknownAuthTokenAlias),
  )
}

///|
test "reject_fetch_update emits a rejection notice for every pending update" {
  let server = token_test_server_ready(100UL, token_test_setup([], None))
  let track = token_test_track()
  ignore(server.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  assert_eq(
    server.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_fetch({ request_id: 2UL, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(server.take_notices())
  ignore(
    server
    .accept_fetch(InboundRequest::new(2UL, 40), {
      end_of_track: 0,
      end_location: { group: 0UL, object: 3UL, },
      parameters: [],
      track_properties: b"",
    })
    .unwrap(),
  )
  ignore(server.take_notices())
  ignore(server.receive(StreamOpened(FetchData(2UL), StreamId(42))))
  ignore(server.take_notices())
  let first = @protocol.encode_request_update(
    { request_id: 4UL, parameters: [SubscriberPriority(1)], },
    FetchRequestStream,
  ).unwrap()
  let second = @protocol.encode_request_update(
    { request_id: 6UL, parameters: [SubscriberPriority(2)], },
    FetchRequestStream,
  ).unwrap()
  assert_eq(server.receive(StreamData(StreamId(40), first)), Ok([]))
  assert_eq(server.receive(StreamData(StreamId(40), second)), Ok([]))
  ignore(server.take_notices())
  let error = auth_token_request_error(0x11UL)
  ignore(
    server
    .reject_fetch_update(InboundRequestUpdate::new(2UL, 4UL, 40), error)
    .unwrap(),
  )
  let notices = server.take_notices()
  for rejected_id in [4UL, 6UL] {
    assert_true(
      notices.contains(
        Fetch(
          PeerFetchUpdateRejectedNotice(
            InboundRequestUpdate::new(2UL, rejected_id, 40),
            error,
          ),
        ),
      ),
    )
  }
}

///|
test "desired subscription parameter normalization keeps fill parameters and rejects unresolved aliases" {
  let client = token_test_client_ready([Register(1, 7, b"y")], Some(100UL))
  let fill = fill_latest_parameters(2UL)[0]
  let parameters : Array[@protocol.MessageParameter] = [
    AuthorizationToken(UseAlias(1)),
    AuthorizationToken(Delete(1)),
    fill,
    AuthorizationToken(Register(2, 7, b"x")),
    AuthorizationToken(UseValue(7, b"x")),
    AuthorizationToken(UseValue(8, b"z")),
  ]
  assert_eq(
    client.desired_subscription_parameters(parameters),
    Ok([
      AuthorizationToken(UseValue(7, b"y")),
      fill,
      AuthorizationToken(UseValue(7, b"x")),
      AuthorizationToken(UseValue(8, b"z")),
    ]),
  )
  assert_eq(
    client.desired_subscription_parameters([AuthorizationToken(UseAlias(9))]),
    Err(OutboundUnknownAuthTokenAlias),
  )
}

///|
test "outbound duplicate resolved token values are rejected" {
  let client = token_test_client_ready([], Some(100UL))
  assert_eq(
    client.subscribe_track(token_test_track(), parameters=[
      AuthorizationToken(Register(1, 7, b"x")),
      AuthorizationToken(Register(2, 7, b"x")),
    ]),
    Err(OutboundMalformedAuthToken),
  )
  let second = token_test_client_ready([], Some(100UL))
  assert_eq(
    second.subscribe_track(token_test_track(), parameters=[
      AuthorizationToken(UseValue(7, b"x")),
      AuthorizationToken(Register(1, 7, b"x")),
    ]),
    Err(OutboundMalformedAuthToken),
  )
}

///|
test "downgraded SETUP alias cleared by a later REGISTER then DELETE is unknown" {
  let server = token_test_server_ready(
    20UL,
    token_test_setup(
      [Register(1, 7, b"0123456789"), Register(1, 7, b"y")],
      None,
    ),
  )
  assert_eq(server.state(), Active)
  assert_eq(server.auth_tokens(), [
    { token_alias: 1UL, token_type: 7UL, value: b"y", expired: false, },
  ])
  assert_eq(
    token_test_peer_subscribe(server, 40, 0, [AuthorizationToken(Delete(1))]),
    Ok([]),
  )
  assert_eq(server.auth_tokens(), [])
  assert_eq(
    token_test_peer_subscribe(server, 42, 2, [AuthorizationToken(UseAlias(1))]),
    Ok([CloseConnection(0x17UL, b"")]),
  )
}

///|
test "resubscribe rejects unresolved desired authorization token alias" {
  let track = token_test_track()
  let desired : Array[DesiredSubscription] = [
    { track, parameters: [AuthorizationToken(UseAlias(9))], },
  ]
  let session = Session::new(
    Client,
    Draft22,
    { options: [], },
    desired_subscriptions=desired,
  ).unwrap()
  session.lifecycle = Ready
  assert_eq(session.resubscribe_desired(), Err(OutboundUnknownAuthTokenAlias))
  assert_true(session.requests.track_requests.requests.is_empty())
}
