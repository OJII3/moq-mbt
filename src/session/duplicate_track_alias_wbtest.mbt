///|
test "inbound PUBLISH with a duplicate Track Alias closes with DUPLICATE_TRACK_ALIAS" {
  let server = server_session_ready()
  ignore(server.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  ignore(server.take_notices())
  ignore(
    server.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_publish({
          request_id: 2UL,
          track: client_track(b"video"),
          track_alias: 1UL,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
  )
  ignore(server.take_notices())
  ignore(server.receive(InboundStreamStarted(StreamId(42), Bidirectional)))
  ignore(server.take_notices())
  assert_eq(
    server.receive(
      StreamData(
        StreamId(42),
        @protocol.encode_publish({
          request_id: 4UL,
          track: client_track(b"audio"),
          track_alias: 1UL,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
    Ok([CloseConnection(5UL, b"")]),
  )
  assert_eq(server.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(5UL, b""))),
  ])
}

///|
test "SUBSCRIBE_OK with a duplicate Track Alias closes with DUPLICATE_TRACK_ALIAS" {
  let client = client_session_ready()
  let video = client_track(b"video")
  ignore(client.subscribe_track(video).unwrap())
  ignore(client.take_notices())
  ignore(client.receive(StreamOpened(Request(0), StreamId(30))))
  ignore(client.take_notices())
  ignore(
    client.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_subscribe_ok({
          track_alias: 1UL,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
  )
  ignore(client.take_notices())
  let (request_id, _) = client.subscribe_track(client_track(b"audio")).unwrap()
  ignore(client.take_notices())
  ignore(client.receive(StreamOpened(Request(request_id), StreamId(32))))
  ignore(client.take_notices())
  assert_eq(
    client.receive(
      StreamData(
        StreamId(32),
        @protocol.encode_subscribe_ok({
          track_alias: 1UL,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
    Ok([CloseConnection(5UL, b"")]),
  )
  assert_eq(client.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(5UL, b""))),
  ])
}

///|
test "local publish_track rejects a duplicate alias without closing the session" {
  let session = client_session_ready()
  let (request_id, _) = session
    .publish_track(client_track(b"video"), TrackAlias(1UL))
    .unwrap()
  assert_eq(
    session.publish_track(client_track(b"audio"), TrackAlias(1UL)),
    Err(AliasInUse),
  )
  assert_eq(session.state(), Active)
  session.remove_published_track(request_id).unwrap()
  assert_true(
    session.publish_track(client_track(b"audio"), TrackAlias(1UL)) is Ok(_),
  )
}
