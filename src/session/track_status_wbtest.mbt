///|
test "local TRACK_STATUS sends the request and reports LARGEST_OBJECT" {
  let client = client_session_with_filter_budget()
  let track = client_track(b"video")
  let (request_id, actions) = client
    .track_status(track, parameters=[AuthorizationToken(UseValue(7, b"token"))])
    .unwrap()
  assert_eq(request_id, RequestId(0))
  assert_eq(actions, [OpenStream(Bidirectional, Request(0))])
  let wire = client_send_bytes(
    client.receive(StreamOpened(Request(0), StreamId(30))).unwrap(),
  )
  match @protocol.decode_control_with_context(wire, RequestStream) {
    Complete(TrackStatus(request), _) => {
      assert_eq(request.request_id, 0UL)
      assert_eq(request.track, track)
      assert_eq(request.parameters, [AuthorizationToken(UseValue(7, b"token"))])
    }
    _ => fail("expected TRACK_STATUS")
  }
  let response = @protocol.RequestOkMessage::{
    parameters: [LargestObject(10, 2)],
    properties: b"\x02\x2a",
  }
  let response_wire = @protocol.encode_request_ok(response, TrackStatus).unwrap()
  assert_eq(
    client.receive(StreamData(StreamId(30), response_wire)),
    Ok([SendFin(StreamId(30), b"")]),
  )
  assert_eq(client.take_notices(), [
    TrackStatus(LocalTrackStatusReceivedNotice(RequestId(0), response)),
  ])

  assert_eq(client.receive(InboundStreamFinished(StreamId(30))), Ok([]))
}

///|
test "publisher answers TRACK_STATUS without creating subscription state" {
  let publisher = client_session_with_filter_budget()
  let track = client_track(b"video")
  ignore(
    publisher
    .receive(InboundStreamStarted(StreamId(40), Bidirectional))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_track_status({
          request_id: 1,
          track,
          parameters: [IncludeProperties(true)],
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    TrackStatus(
      PeerTrackStatusRequestedNotice(InboundRequest::new(1, 40), track, [
        IncludeProperties(true),
      ]),
    ),
  ])

  let response = @protocol.RequestOkMessage::{
    parameters: [LargestObject(4, 5)],
    properties: b"\x02\x2a",
  }
  let encoded = @protocol.encode_request_ok(response, TrackStatus).unwrap()
  assert_eq(
    publisher.accept_track_status(InboundRequest::new(1, 40), response),
    Ok([SendFin(StreamId(40), encoded)]),
  )
  assert_eq(publisher.take_notices(), [
    TrackStatus(PeerTrackStatusAcceptedNotice(InboundRequest::new(1, 40))),
  ])

  assert_eq(publisher.receive(InboundStreamFinished(StreamId(40))), Ok([]))
  assert_eq(
    publisher.accept_track_status(InboundRequest::new(1, 40), response),
    Err(UnexpectedMessage),
  )
}

///|
test "publisher rejects TRACK_STATUS without changing track state" {
  let publisher = client_session_with_filter_budget()
  let track = client_track(b"video")
  ignore(
    publisher
    .receive(InboundStreamStarted(StreamId(40), Bidirectional))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .receive(
      StreamData(
        StreamId(40),
        @protocol.encode_track_status({ request_id: 1, track, parameters: [], }).unwrap(),
      ),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  let error = @protocol.RequestErrorMessage::{
    code: 0x10,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  assert_eq(
    publisher.reject_track_status(InboundRequest::new(1, 40), error),
    Ok([SendFin(StreamId(40), @protocol.encode_request_error(error).unwrap())]),
  )
  assert_eq(publisher.take_notices(), [
    TrackStatus(
      PeerTrackStatusRejectedNotice(InboundRequest::new(1, 40), error),
    ),
  ])

  assert_eq(publisher.receive(InboundStreamFinished(StreamId(40))), Ok([]))
}

///|
test "cancelled inbound TRACK_STATUS rejects late answers and releases drain" {
  let publisher = client_session_ready()
  let track = publisher_track()
  ignore(publisher.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_track_status({ request_id: 1, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.send_goaway({ uri: b"", timeout_ms: 0UL, }),
    Ok([
      SendChunk(
        StreamId(10),
        @protocol.encode_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap(),
      ),
    ]),
  )
  assert_eq(publisher.state(), Draining)
  assert_eq(
    publisher.cancel_request(RequestId(1UL)),
    Ok([AbortSend(StreamId(40), 1UL), StopReceiving(StreamId(40), 1UL)]),
  )
  let response = @protocol.RequestOkMessage::{
    parameters: [],
    properties: b"",
  }
  let error = @protocol.RequestErrorMessage::{
    code: 0x10,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  assert_eq(
    publisher.accept_track_status(InboundRequest::new(1, 40), response),
    Err(UnexpectedMessage),
  )
  assert_eq(
    publisher.reject_track_status(InboundRequest::new(1, 40), error),
    Err(UnexpectedMessage),
  )
  assert_eq(publisher.take_notices(), [])
  assert_eq(
    publisher.receive(SendCompleted(StreamId(10), Sent)),
    Ok([CloseConnection(0UL, b"")]),
  )
  assert_eq(publisher.take_notices(), [
    Stream(StreamSendFinishedNotice(10, Sent)),
    Lifecycle(SessionEndedNotice(Local(0UL, b""))),
  ])
  assert_eq(publisher.state(), Closed)
}

///|
test "reset and stopped inbound TRACK_STATUS reject late answers" {
  let publisher = client_session_ready()
  let track = publisher_track()
  let response = @protocol.RequestOkMessage::{
    parameters: [],
    properties: b"",
  }
  let error = @protocol.RequestErrorMessage::{
    code: 0x10,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  ignore(publisher.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_track_status({ request_id: 1, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(StreamReset(StreamId(40), 7UL)),
    Ok([AbortSend(StreamId(40), 7UL)]),
  )
  assert_eq(
    publisher.accept_track_status(InboundRequest::new(1, 40), response),
    Err(UnexpectedMessage),
  )
  assert_eq(
    publisher.reject_track_status(InboundRequest::new(1, 40), error),
    Err(UnexpectedMessage),
  )
  assert_eq(publisher.receive(StreamReset(StreamId(40), 7UL)), Ok([]))
  assert_eq(publisher.receive(InboundStreamFinished(StreamId(40))), Ok([]))
  assert_eq(publisher.receive(SendCompleted(StreamId(40), Sent)), Ok([]))
  assert_eq(publisher.take_notices(), [])

  ignore(publisher.receive(InboundStreamStarted(StreamId(42), Bidirectional)))
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(42),
        @protocol.encode_track_status({ request_id: 3, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(SendStopped(StreamId(42), 9UL)),
    Ok([AbortSend(StreamId(42), 9UL), StopReceiving(StreamId(42), 9UL)]),
  )
  assert_eq(
    publisher.accept_track_status(InboundRequest::new(3, 42), response),
    Err(UnexpectedMessage),
  )
  assert_eq(
    publisher.reject_track_status(InboundRequest::new(3, 42), error),
    Err(UnexpectedMessage),
  )
  assert_eq(publisher.receive(SendStopped(StreamId(42), 9UL)), Ok([]))
  assert_eq(publisher.receive(InboundStreamFinished(StreamId(42))), Ok([]))
  assert_eq(publisher.take_notices(), [])
}

///|
test "peer FIN alone still lets a publisher answer inbound TRACK_STATUS" {
  let publisher = client_session_ready()
  let track = publisher_track()
  ignore(publisher.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_track_status({ request_id: 1, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(publisher.take_notices())
  assert_eq(publisher.receive(InboundStreamFinished(StreamId(40))), Ok([]))
  let response = @protocol.RequestOkMessage::{
    parameters: [],
    properties: b"",
  }
  assert_eq(
    publisher.accept_track_status(InboundRequest::new(1, 40), response),
    Ok([
      SendFin(
        StreamId(40),
        @protocol.encode_request_ok(response, TrackStatus).unwrap(),
      ),
    ]),
  )
  assert_eq(publisher.take_notices(), [
    TrackStatus(PeerTrackStatusAcceptedNotice(InboundRequest::new(1, 40))),
  ])
}

///|
test "request GOAWAY migrates a pending TRACK_STATUS request" {
  let client = client_session_with_filter_budget()
  let track = client_track(b"video")
  let (request_id, _) = client.track_status(track).unwrap()
  ignore(
    client.receive(StreamOpened(Request(request_id), StreamId(30))).unwrap(),
  )
  ignore(client.take_notices())
  let goaway = @protocol.encode_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap()
  assert_eq(client.receive(StreamData(StreamId(30), goaway)), Ok([]))
  assert_eq(client.take_notices(), [
    Lifecycle(RequestGoAwayReceivedNotice(request_id, StreamId(30), b"", 0UL)),
  ])
  assert_eq(client.state(), Active)
}
