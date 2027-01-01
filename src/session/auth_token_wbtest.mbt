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
  let bytes = token_test_client_subscribe(purged, [
    AuthorizationToken(UseAlias(1)),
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
}

///|
test "outbound duplicate and unknown aliases are local errors" {
  let client = token_test_client_ready([], Some(100UL))
  let _ = token_test_client_subscribe(client, [
    AuthorizationToken(Register(1, 7, b"x")),
  ])
  assert_eq(
    client.subscribe_track(token_test_track(), parameters=[
      AuthorizationToken(Register(1, 7, b"y")),
    ]),
    Err(DuplicateAuthTokenAlias),
  )
  assert_eq(
    client.subscribe_track(token_test_track(), parameters=[
      AuthorizationToken(UseAlias(9)),
    ]),
    Err(UnknownAuthTokenAlias),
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
