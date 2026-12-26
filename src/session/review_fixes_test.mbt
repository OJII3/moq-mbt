///|
test "timed GOAWAY after a rejected FETCH frame keeps the earlier action and notice" {
  let client = client_session_ready()
  let track = client_track(b"video")
  let start = @protocol.FetchLocation::{ group: 0UL, object: 0UL, }
  let end = @protocol.FetchLocation::{ group: 1UL, object: 0UL, }
  let (request_id, _) = client.fetch_track(track, start, end, []).unwrap()
  ignore(client.receive(StreamOpened(Request(request_id), StreamId(20))))
  ignore(client.take_notices())
  let error = @protocol.RequestErrorMessage::{
    code: 1UL,
    retry_interval: 0UL,
    reason: b"no",
    redirect: b"",
  }
  let error_bytes = @protocol.encode_request_error(error).unwrap()
  let goaway = @protocol.encode_goaway({ uri: b"", timeout_ms: 5UL, }).unwrap()
  let chunk = error_bytes + goaway
  assert_eq(
    client.receive(StreamData(StreamId(20), chunk)),
    Err(ClockNotInitialized),
  )
  assert_eq(client.take_notices(), [])
  assert_eq(client.state(), Active)
  // The Clock event resumes the buffered frames without another StreamData.
  let actions = client.receive(Clock(100UL)).unwrap()
  assert_true(actions.contains(SendFin(StreamId(20), b"")))
  assert_eq(client.take_notices(), [
    Fetch(LocalFetchFailedNotice(request_id, error)),
  ])
}

///|
test "Clock resumes buffered NAMESPACE and timed GOAWAY after an atomic rejection" {
  let client = client_session_ready()
  let prefix = @protocol.TrackNamespace::{ fields: [b"example"], }
  let (request_id, _) = client.subscribe_namespace(prefix).unwrap()
  ignore(client.receive(StreamOpened(Request(request_id), StreamId(30))))
  ignore(client.take_notices())
  let ok = @protocol.encode_request_ok_for(
    { parameters: [], properties: b"", },
    Namespace,
  ).unwrap()
  ignore(client.receive(StreamData(StreamId(30), ok)))
  ignore(client.take_notices())
  let namespace_frame = @protocol.encode_namespace({
    track_namespace: { fields: [b"a"], },
  }).unwrap()
  let goaway = @protocol.encode_goaway({ uri: b"", timeout_ms: 5UL, }).unwrap()
  let chunk = namespace_frame + goaway
  assert_eq(
    client.receive(StreamData(StreamId(30), chunk)),
    Err(ClockNotInitialized),
  )
  assert_eq(client.take_notices(), [])
  assert_eq(client.next_deadline_ms(), None)
  assert_eq(client.receive(Clock(100UL)), Ok([]))
  let full = @protocol.TrackNamespace::{ fields: [b"example", b"a"], }
  assert_eq(client.take_notices(), [
    Namespace(LocalNamespaceDiscoveredNotice(request_id, full)),
    Lifecycle(RequestGoAwayReceivedNotice(request_id, StreamId(30), b"", 5UL)),
  ])
  assert_eq(client.next_deadline_ms(), Some(105UL))
  assert_eq(client.receive(StreamData(StreamId(30), b"")), Ok([]))
}

///|
test "unknown control message on a request stream closes the session" {
  let session = client_session_ready()
  ignore(session.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  assert_eq(
    session.receive(StreamData(StreamId(40), b"\x7f\x00\x00")),
    Ok([CloseConnection(3UL, b"")]),
  )
  assert_eq(session.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(3UL, b""))),
  ])
}

///|
test "unknown parameter on a request stream closes the session" {
  let session = client_session_ready()
  ignore(session.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  // SUBSCRIBE request_id=1, namespace ["a"], track "v", one unknown parameter
  // 0x7f with a length-prefixed one-byte value.
  let frame = b"\x03\x00\x0a\x01\x01\x01a\x01v\x01\x7f\x01\x00"
  assert_eq(
    session.receive(StreamData(StreamId(40), frame)),
    Ok([CloseConnection(3UL, b"")]),
  )
  assert_eq(session.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(3UL, b""))),
  ])
}

///|
test "zero max_session_buffered_bytes rejects the first buffered byte" {
  let session = @session.Session::new(Client, Draft22, { options: [], }, config={
    ..@session.SessionConfig::default(),
    max_session_buffered_bytes: 0UL,
  }).unwrap()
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
  assert_eq(
    session.receive(StreamData(StreamId(11), b"\xaf\x00\x00\x00")),
    Ok([CloseConnection(3UL, b"")]),
  )
}

///|
test "zero max_pending_peer_updates disables the pending update bound" {
  let publisher = client_session_ready(config={
    ..@session.SessionConfig::default(),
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
    .accept_namespace_subscription(@session.InboundRequest::new(1UL, 72), [])
    .unwrap(),
  )
  ignore(publisher.take_notices())
  let first = @protocol.encode_request_update({
    request_id: 3UL,
    parameters: [{ kind: 0x34UL, value: NamespacePrefix(prefix), }],
  }).unwrap()
  let second = @protocol.encode_request_update({
    request_id: 5UL,
    parameters: [{ kind: 0x34UL, value: NamespacePrefix(prefix), }],
  }).unwrap()
  assert_eq(publisher.receive(StreamData(StreamId(72), first)), Ok([]))
  ignore(publisher.take_notices())
  assert_eq(publisher.receive(StreamData(StreamId(72), second)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Namespace(
      PeerNamespaceSubscriptionUpdateRequestedNotice(
        @session.InboundRequestUpdate::new(1UL, 5UL, 72),
        prefix,
      ),
    ),
  ])
}
