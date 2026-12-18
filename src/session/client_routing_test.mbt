///|
test "unified stream index rejects a local stream reused by another request family" {
  let session = client_session_ready()
  let track = client_track(b"video")
  let start = @protocol.FetchLocation::{ group: 0UL, object: 0UL, }
  let end_location = @protocol.FetchLocation::{ group: 1UL, object: 0UL, }
  let (fetch_id, _) = session
    .fetch_track(track, start, end_location, [])
    .unwrap()
  ignore(session.receive(StreamOpened(Request(fetch_id), 30)))
  ignore(session.take_notices())
  let (publish_id, _) = session.publish_track(track, TrackAlias(1)).unwrap()
  assert_eq(
    session.receive(StreamOpened(Request(publish_id), 30)),
    Err(DuplicateStream),
  )
  assert_eq(session.receive(StreamReset(30, 7UL)), Ok([AbortSend(30, 7UL)]))
  assert_eq(session.take_notices(), [LocalFetchCancelled(fetch_id, 7UL)])
}

///|
test "unified reset dispatch ends track status and subscribe tracks requests" {
  let session = client_session_ready()
  let (status_id, _) = session.track_status(client_track(b"video")).unwrap()
  ignore(session.receive(StreamOpened(Request(status_id), 30)))
  ignore(session.take_notices())
  assert_eq(session.receive(StreamReset(30, 7UL)), Ok([AbortSend(30, 7UL)]))
  assert_eq(session.receive(StreamReset(30, 7UL)), Ok([]))

  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let (tracks_id, _) = session.subscribe_tracks(prefix).unwrap()
  ignore(session.receive(StreamOpened(Request(tracks_id), 32)))
  ignore(session.take_notices())
  assert_eq(session.receive(StreamReset(32, 7UL)), Ok([AbortSend(32, 7UL)]))
  assert_eq(session.receive(StreamReset(32, 7UL)), Ok([]))
}

///|
test "drain waits for routed request phase to terminate" {
  let session = client_session_ready()
  let (request_id, _) = session.track_status(client_track(b"video")).unwrap()
  ignore(session.receive(StreamOpened(Request(request_id), 30)))
  ignore(session.take_notices())
  ignore(session.receive(SendCompleted(30, Sent)))
  ignore(session.take_notices())
  ignore(session.send_goaway(0UL))
  ignore(session.take_notices())
  assert_eq(session.state(), Draining)
  ignore(session.receive(SendCompleted(10, Sent)))
  ignore(session.take_notices())
  assert_eq(session.state(), Draining)
  assert_eq(
    session.cancel_request(request_id),
    Ok([AbortSend(30, 1UL), StopReceiving(30, 1UL), CloseConnection(0UL, b"")]),
  )
  assert_eq(session.take_notices(), [SessionEnded(Local(0UL, b""))])

  assert_eq(session.state(), Closed)
}

///|
test "unknown and closed request stream events keep route tombstones safe" {
  let session = client_session_ready()
  assert_eq(session.receive(StreamReset(99, 7UL)), Ok([]))
  assert_eq(session.receive(SendStopped(99, 7UL)), Ok([]))
  assert_eq(session.cancel_request(RequestId(99UL)), Err(UnknownRequest))

  let (request_id, _) = session.subscribe_track(client_track(b"video")).unwrap()
  ignore(session.receive(StreamOpened(Request(request_id), 30)))
  ignore(session.take_notices())
  ignore(session.receive(PeerClosed(0UL)))
  ignore(session.take_notices())
  assert_eq(session.receive(StreamReset(30, 7UL)), Ok([]))
  assert_eq(session.receive(StreamData(30, b"late")), Ok([]))
  assert_eq(session.receive(SendStopped(30, 7UL)), Ok([]))
  assert_eq(session.receive(StreamDropped(30, ActiveStreamLimit)), Ok([]))
  assert_eq(session.cancel_request(request_id), Err(SessionClosed))
}
