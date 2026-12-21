///|
test "next_deadline_ms reports none without deadlines and after close" {
  let session = client_session_ready()
  assert_eq(session.next_deadline_ms(), None)
  ignore(session.close(0UL, b""))
  assert_eq(session.next_deadline_ms(), None)
}

///|
test "next_deadline_ms clears an expired control GOAWAY deadline with no active requests" {
  let session = client_session_ready()
  ignore(session.send_goaway(10UL).unwrap())
  assert_eq(session.next_deadline_ms(), Some(10UL))
  assert_eq(session.receive(Clock(100UL)), Ok([]))
  assert_eq(session.next_deadline_ms(), None)
  assert_eq(session.receive(Clock(101UL)), Ok([]))
  assert_eq(session.next_deadline_ms(), None)
  assert_eq(session.state(), Draining)
}

///|
test "expired control GOAWAY with only pending sends does not leave a past deadline" {
  let session = client_session_ready()
  ignore(session.send_goaway(10UL).unwrap())
  for now in [10UL, 11UL, 12UL] {
    assert_eq(session.receive(Clock(now)), Ok([]))
    assert_eq(session.next_deadline_ms(), None)
    assert_eq(session.state(), Draining)
  }
  assert_eq(
    session.receive(SendCompleted(StreamId(10), Sent)),
    Ok([CloseConnection(0UL, b"")]),
  )
  assert_eq(session.state(), Closed)
}

///|
test "next_deadline_ms reports a request GOAWAY deadline" {
  let subscriber = subscriber_pending()
  assert_eq(subscriber.next_deadline_ms(), None)
  assert_eq(subscriber.receive(Clock(100UL)), Ok([]))
  let goaway = @protocol.encode_goaway({ uri: b"", timeout_ms: 5UL, }).unwrap()
  assert_eq(subscriber.receive(StreamData(StreamId(30), goaway)), Ok([]))
  ignore(subscriber.take_notices())
  assert_eq(subscriber.next_deadline_ms(), Some(105UL))
  assert_eq(
    subscriber.receive(Clock(105UL)),
    Ok([AbortSend(StreamId(30), 4UL), StopReceiving(StreamId(30), 4UL)]),
  )
  assert_eq(subscriber.next_deadline_ms(), None)
}

///|
test "next_deadline_ms reports an outgoing object stream delivery deadline" {
  let publisher = delivery_publisher()
  ignore(publisher.receive(Clock(100UL)).unwrap())
  ignore(publisher.take_notices())
  let (group, token) = writer_group_open(publisher, 0UL)
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50))).unwrap())
  ignore(publisher.take_notices())
  assert_eq(publisher.next_deadline_ms(), None)
  ignore(group.finish().unwrap())
  assert_eq(publisher.next_deadline_ms(), Some(120UL))
}

///|
test "next_deadline_ms reports a pending unopened object stream deadline" {
  let publisher = delivery_publisher()
  ignore(publisher.receive(Clock(100UL)).unwrap())
  ignore(publisher.take_notices())
  let (group, _) = writer_group_open(publisher, 0UL)
  ignore(group.finish().unwrap())
  assert_eq(publisher.next_deadline_ms(), Some(120UL))
}
