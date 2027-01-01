///|
test "receive returns local-misuse errors as Err regardless of event kind" {
  let session = client_session_ready()
  let result = session.receive(
    StreamOpened(Request(RequestId(99UL)), StreamId(30)),
  )
  assert_eq(result, Err(UnexpectedStream))
  let error : SessionError = UnexpectedStream
  assert_eq(error.disposition(), LocalMisuse)
}

///|
test "receive resolves peer protocol errors instead of returning them" {
  let subscriber = subscriber_pending()
  let done = @protocol.PublishDoneMessage::{
    code: 0UL,
    stream_count: 0UL,
    reason: b"",
  }
  let result = subscriber.receive(
    StreamData(StreamId(30), @protocol.encode_publish_done(done).unwrap()),
  )
  assert_true(result is Ok(_))
  assert_true(subscriber.take_notices().length() > 0)
}

///|
test "a duplicate peer stream start closes the connection with the protocol code" {
  let session = client_session_ready()
  assert_eq(
    session.receive(InboundStreamStarted(StreamId(11), Unidirectional)),
    Ok([CloseConnection(3UL, b"")]),
  )
  assert_eq(session.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(3UL, b""))),
  ])
}
