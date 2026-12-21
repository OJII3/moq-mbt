///|
test "receive_with_notices returns only notices emitted by the call" {
  let subscriber = subscriber_started()
  let publisher_done = @protocol.PublishDoneMessage::{
    code: 0UL,
    stream_count: 0UL,
    reason: b"",
  }
  let (actions, notices) = subscriber
    .receive_with_notices(
      StreamData(
        StreamId(30),
        @protocol.encode_publish_done(publisher_done).unwrap(),
      ),
    )
    .unwrap()
  assert_eq(actions, [SendFin(StreamId(30), b"")])
  assert_eq(notices, [
    Publish(PublishDoneNotice(RequestId(0UL), publisher_done)),
  ])
  assert_eq(subscriber.take_notices(), [])
}

///|
test "receive_with_notices preserves pre-existing notices on success" {
  let subscriber = subscriber_started()
  let goaway = @protocol.encode_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap()
  ignore(subscriber.receive(StreamData(StreamId(11), goaway)))
  let (actions, notices) = subscriber
    .receive_with_notices(InboundStreamStarted(StreamId(40), Unidirectional))
    .unwrap()
  assert_eq(actions, [])
  assert_eq(notices, [])
  assert_eq(subscriber.take_notices(), [
    Control(
      ControlMessageReceivedNotice(GoAway({ uri: b"", timeout_ms: 0UL, })),
    ),
    Control(ControlGoAwayReceivedNotice(b"", 0UL)),
  ])
  assert_eq(subscriber.take_notices(), [])
}

///|
test "receive_with_notices returns error without emitting notices" {
  let subscriber = subscriber_started()
  let goaway = @protocol.encode_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap()
  ignore(subscriber.receive(StreamData(StreamId(11), goaway)))
  let result = subscriber.receive_with_notices(
    StreamOpened(Control, StreamId(10)),
  )
  assert_eq(result, Err(UnexpectedMessage))
  assert_eq(subscriber.take_notices(), [
    Control(
      ControlMessageReceivedNotice(GoAway({ uri: b"", timeout_ms: 0UL, })),
    ),
    Control(ControlGoAwayReceivedNotice(b"", 0UL)),
  ])
  assert_eq(subscriber.take_notices(), [])
}
