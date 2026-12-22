///|
test "unified stream index rejects a local stream reused by another request family" {
  let session = client_session_ready()
  let track = client_track(b"video")
  let start = @protocol.FetchLocation::{ group: 0UL, object: 0UL, }
  let end_location = @protocol.FetchLocation::{ group: 1UL, object: 0UL, }
  let (fetch_id, _) = session
    .fetch_track(track, start, end_location, [])
    .unwrap()
  ignore(session.receive(StreamOpened(Request(fetch_id), StreamId(30))))
  ignore(session.take_notices())
  let (publish_id, _) = session.publish_track(track, TrackAlias(1)).unwrap()
  assert_eq(
    session.receive(StreamOpened(Request(publish_id), StreamId(30))),
    Err(DuplicateStream),
  )
  assert_eq(
    session.receive(StreamReset(StreamId(30), 7UL)),
    Ok([AbortSend(StreamId(30), 7UL)]),
  )
  assert_eq(session.take_notices(), [
    Fetch(LocalFetchCancelledNotice(fetch_id, 7UL)),
  ])
}

///|
test "unified reset dispatch ends track status and subscribe tracks requests" {
  let session = client_session_ready()
  let (status_id, _) = session.track_status(client_track(b"video")).unwrap()
  ignore(session.receive(StreamOpened(Request(status_id), StreamId(30))))
  ignore(session.take_notices())
  assert_eq(
    session.receive(StreamReset(StreamId(30), 7UL)),
    Ok([AbortSend(StreamId(30), 7UL)]),
  )
  assert_eq(session.receive(StreamReset(StreamId(30), 7UL)), Ok([]))
  assert_eq(session.receive(SendCompleted(StreamId(30), Sent)), Ok([]))
  assert_eq(session.take_notices(), [])

  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let (tracks_id, _) = session.subscribe_tracks(prefix).unwrap()
  ignore(session.receive(StreamOpened(Request(tracks_id), StreamId(32))))
  ignore(session.take_notices())
  assert_eq(
    session.receive(StreamReset(StreamId(32), 7UL)),
    Ok([AbortSend(StreamId(32), 7UL)]),
  )
  assert_eq(session.receive(StreamReset(StreamId(32), 7UL)), Ok([]))
  assert_eq(session.receive(SendCompleted(StreamId(32), Sent)), Ok([]))
  assert_eq(session.take_notices(), [])
}

///|
test "cancelled local TRACK_STATUS and SUBSCRIBE_TRACKS suppress late completes" {
  let session = client_session_ready()
  let track = client_track(b"video")
  let (status_id, _) = session.track_status(track).unwrap()
  ignore(
    session.receive(StreamOpened(Request(status_id), StreamId(34))).unwrap(),
  )
  ignore(session.take_notices())
  assert_eq(
    session.cancel_request(status_id),
    Ok([AbortSend(StreamId(34), 1UL), StopReceiving(StreamId(34), 1UL)]),
  )
  assert_eq(session.take_notices(), [])
  assert_eq(session.receive(SendCompleted(StreamId(34), Sent)), Ok([]))
  assert_eq(session.take_notices(), [])

  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let (tracks_id, _) = session.subscribe_tracks(prefix).unwrap()
  ignore(
    session.receive(StreamOpened(Request(tracks_id), StreamId(36))).unwrap(),
  )
  ignore(session.take_notices())
  assert_eq(
    session.cancel_request(tracks_id),
    Ok([AbortSend(StreamId(36), 1UL), StopReceiving(StreamId(36), 1UL)]),
  )
  assert_eq(session.take_notices(), [])
  assert_eq(session.receive(SendCompleted(StreamId(36), Sent)), Ok([]))
  assert_eq(session.take_notices(), [])

  // Non-cancelled request routes still report SendCompleted normally.
  let (normal_status_id, _) = session.track_status(track).unwrap()
  ignore(
    session
    .receive(StreamOpened(Request(normal_status_id), StreamId(38)))
    .unwrap(),
  )
  ignore(session.take_notices())
  assert_eq(session.receive(SendCompleted(StreamId(38), Sent)), Ok([]))
  assert_eq(session.take_notices(), [Stream(StreamSendFinishedNotice(38, Sent))])

  let (normal_tracks_id, _) = session.subscribe_tracks(prefix).unwrap()
  ignore(
    session
    .receive(StreamOpened(Request(normal_tracks_id), StreamId(40)))
    .unwrap(),
  )
  ignore(session.take_notices())
  assert_eq(session.receive(SendCompleted(StreamId(40), Sent)), Ok([]))
  assert_eq(session.take_notices(), [Stream(StreamSendFinishedNotice(40, Sent))])
}

///|
test "cancelled inbound TRACK_STATUS and SUBSCRIBE_TRACKS suppress late completes" {
  let publisher = client_session_ready()
  let track = publisher_track()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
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
    publisher.cancel_request(RequestId(1UL)),
    Ok([AbortSend(StreamId(40), 1UL), StopReceiving(StreamId(40), 1UL)]),
  )
  assert_eq(publisher.take_notices(), [])
  assert_eq(publisher.receive(SendCompleted(StreamId(40), Sent)), Ok([]))
  assert_eq(publisher.take_notices(), [])

  ignore(publisher.receive(InboundStreamStarted(StreamId(42), Bidirectional)))
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(42),
        @protocol.encode_subscribe_tracks({
          request_id: 3,
          track_namespace: prefix,
          parameters: [],
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.cancel_request(RequestId(3UL)),
    Ok([AbortSend(StreamId(42), 1UL), StopReceiving(StreamId(42), 1UL)]),
  )
  assert_eq(publisher.take_notices(), [
    SubscribeTracks(
      PeerSubscribeTracksEndedNotice(@session.InboundRequest::new(3UL, 42)),
    ),
  ])
  assert_eq(publisher.receive(SendCompleted(StreamId(42), Sent)), Ok([]))
  assert_eq(publisher.take_notices(), [])

  // Non-cancelled inbound route still reports SendCompleted normally.
  ignore(publisher.receive(InboundStreamStarted(StreamId(44), Bidirectional)))
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(44),
        @protocol.encode_track_status({ request_id: 5, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(publisher.take_notices())
  assert_eq(publisher.receive(SendCompleted(StreamId(44), Sent)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Stream(StreamSendFinishedNotice(44, Sent)),
  ])
}

///|
test "cancelled inbound SUBSCRIBE and SUBSCRIBE_NAMESPACE suppress late completes" {
  let publisher = publisher_announced()
  let track = publisher_track()
  ignore(publisher.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe({ request_id: 1, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.cancel_request(RequestId(1UL)),
    Ok([AbortSend(StreamId(40), 1UL), StopReceiving(StreamId(40), 1UL)]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionEndedNotice(@session.InboundRequest::new(1UL, 40), track),
    ),
  ])
  assert_eq(publisher.receive(SendCompleted(StreamId(40), Sent)), Ok([]))
  assert_eq(publisher.take_notices(), [])

  // Non-cancelled inbound SUBSCRIBE still reports SendCompleted normally.
  ignore(publisher.receive(InboundStreamStarted(StreamId(42), Bidirectional)))
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(42),
        @protocol.encode_subscribe({ request_id: 3, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(publisher.take_notices())
  assert_eq(publisher.receive(SendCompleted(StreamId(42), Sent)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Stream(StreamSendFinishedNotice(42, Sent)),
  ])

  let namespace_publisher = client_session_ready()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  ignore(
    namespace_publisher.receive(
      InboundStreamStarted(StreamId(44), Bidirectional),
    ),
  )
  ignore(namespace_publisher.take_notices())
  assert_eq(
    namespace_publisher.receive(
      StreamData(
        StreamId(44),
        @protocol.encode_subscribe_namespace({
          request_id: 1UL,
          track_namespace: prefix,
          parameters: [],
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(namespace_publisher.take_notices())
  assert_eq(
    namespace_publisher.cancel_request(RequestId(1UL)),
    Ok([AbortSend(StreamId(44), 1UL), StopReceiving(StreamId(44), 1UL)]),
  )
  assert_eq(namespace_publisher.take_notices(), [
    Namespace(
      PeerNamespaceSubscriptionEndedNotice(
        @session.InboundRequest::new(1UL, 44),
      ),
    ),
  ])
  assert_eq(
    namespace_publisher.receive(SendCompleted(StreamId(44), Sent)),
    Ok([]),
  )
  assert_eq(namespace_publisher.take_notices(), [])

  // Non-cancelled inbound SUBSCRIBE_NAMESPACE still reports SendCompleted.
  ignore(
    namespace_publisher.receive(
      InboundStreamStarted(StreamId(46), Bidirectional),
    ),
  )
  ignore(namespace_publisher.take_notices())
  assert_eq(
    namespace_publisher.receive(
      StreamData(
        StreamId(46),
        @protocol.encode_subscribe_namespace({
          request_id: 3UL,
          track_namespace: prefix,
          parameters: [],
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(namespace_publisher.take_notices())
  assert_eq(
    namespace_publisher.receive(SendCompleted(StreamId(46), Sent)),
    Ok([]),
  )
  assert_eq(namespace_publisher.take_notices(), [
    Stream(StreamSendFinishedNotice(46, Sent)),
  ])
}

///|
test "drain waits for routed request phase to terminate" {
  let session = client_session_ready()
  let (request_id, _) = session.track_status(client_track(b"video")).unwrap()
  ignore(session.receive(StreamOpened(Request(request_id), StreamId(30))))
  ignore(session.take_notices())
  ignore(session.receive(SendCompleted(StreamId(30), Sent)))
  ignore(session.take_notices())
  ignore(session.send_goaway(0UL))
  ignore(session.take_notices())
  assert_eq(session.state(), Draining)
  ignore(session.receive(SendCompleted(StreamId(10), Sent)))
  ignore(session.take_notices())
  assert_eq(session.state(), Draining)
  assert_eq(
    session.cancel_request(request_id),
    Ok([
      AbortSend(StreamId(30), 1UL),
      StopReceiving(StreamId(30), 1UL),
      CloseConnection(0UL, b""),
    ]),
  )
  assert_eq(session.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(0UL, b""))),
  ])

  assert_eq(session.state(), Closed)
}

///|
test "unknown and closed request stream events keep route tombstones safe" {
  let session = client_session_ready()
  assert_eq(session.receive(StreamReset(StreamId(99), 7UL)), Ok([]))
  assert_eq(session.receive(SendStopped(StreamId(99), 7UL)), Ok([]))
  assert_eq(session.cancel_request(RequestId(99UL)), Err(UnknownRequest))

  let (request_id, _) = session.subscribe_track(client_track(b"video")).unwrap()
  ignore(session.receive(StreamOpened(Request(request_id), StreamId(30))))
  ignore(session.take_notices())
  ignore(session.receive(PeerClosed(0UL)))
  ignore(session.take_notices())
  assert_eq(session.receive(StreamReset(StreamId(30), 7UL)), Ok([]))
  assert_eq(session.receive(StreamData(StreamId(30), b"late")), Ok([]))
  assert_eq(session.receive(SendStopped(StreamId(30), 7UL)), Ok([]))
  assert_eq(
    session.receive(StreamDropped(StreamId(30), ActiveStreamLimit)),
    Ok([]),
  )
  assert_eq(session.cancel_request(request_id), Err(SessionClosed))
}
