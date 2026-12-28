///|
test "receive_effects returns actions and notices together" {
  let subscriber = subscriber_started()
  let done = @protocol.PublishDoneMessage::{
    code: 0UL,
    stream_count: 0UL,
    reason: b"",
  }
  let effects = subscriber
    .receive_effects(
      StreamData(StreamId(30), @protocol.encode_publish_done(done).unwrap()),
    )
    .unwrap()
  assert_eq(effects.actions(), [SendFin(StreamId(30), b"")])
  assert_eq(effects.notices(), [
    Publish(PublishDoneNotice(RequestId(0UL), done)),
  ])
  assert_eq(subscriber.pending_notice_count(), 0)
  assert_false(effects.is_empty())
}

///|
test "receive_effects preserves notice emission order within one call" {
  let subscriber = subscriber_started()
  let goaway = @protocol.encode_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap()
  let effects = subscriber
    .receive_effects(StreamData(StreamId(11), goaway))
    .unwrap()
  assert_eq(effects.actions(), [])
  assert_eq(effects.notices(), [
    Control(
      ControlMessageReceivedNotice(GoAway({ uri: b"", timeout_ms: 0UL, })),
    ),
    Control(ControlGoAwayReceivedNotice(b"", 0UL)),
  ])
  assert_eq(subscriber.pending_notice_count(), 0)
}

///|
test "receive_effects returns no notices on error and leaves no queue" {
  let subscriber = subscriber_started()
  let result = subscriber.receive_effects(StreamOpened(Control, StreamId(10)))
  assert_eq(result, Err(UnexpectedMessage))
  assert_eq(subscriber.pending_notice_count(), 0)
}

///|
test "local operation effects carry emitted notices with the actions" {
  let session = client_session_ready()
  let effects = session.close_effects(9UL, b"done")
  assert_eq(effects.actions(), [CloseConnection(9UL, b"done")])
  assert_eq(effects.notices(), [
    Lifecycle(SessionEndedNotice(Local(9UL, b"done"))),
  ])
  assert_eq(session.pending_notice_count(), 0)
}

///|
test "request API effects return the value and its actions without a queue" {
  let session = client_session_ready()
  let (request_id, effects) = session
    .subscribe_track_effects(client_track(b"video"))
    .unwrap()
  assert_eq(request_id, RequestId(0UL))
  assert_eq(effects.actions(), [OpenStream(Bidirectional, Request(0))])
  assert_eq(effects.notices(), [])
  assert_eq(session.pending_notice_count(), 0)
}

///|
test "writer effects return notices emitted by the underlying session call" {
  let publisher = publisher_announced()
  let (group, _) = publisher
    .open_object_group_effects(StreamId(20), 0UL)
    .unwrap()
  let effects = group.abort_effects(1UL).unwrap()
  assert_eq(effects.actions(), [])
  assert_eq(effects.notices(), [])
  assert_eq(publisher.pending_notice_count(), 0)
}

///|
test "receive_effects returns only notices emitted by that call" {
  let subscriber = subscriber_started()
  let goaway = @protocol.encode_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap()
  let first = subscriber
    .receive_effects(StreamData(StreamId(11), goaway))
    .unwrap()
  assert_eq(first.notices().length(), 2)
  let second = subscriber
    .receive_effects(InboundStreamStarted(StreamId(40), Unidirectional))
    .unwrap()
  assert_eq(second.actions(), [])
  assert_eq(second.notices(), [])
  assert_eq(subscriber.pending_notice_count(), 0)
}

///|
test "receive_effects error keeps previously delivered effects untouched" {
  let subscriber = subscriber_started()
  let goaway = @protocol.encode_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap()
  let delivered = subscriber
    .receive_effects(StreamData(StreamId(11), goaway))
    .unwrap()
  assert_eq(delivered.notices().length(), 2)
  let rejected = subscriber.receive_effects(StreamOpened(Control, StreamId(10)))
  assert_eq(rejected, Err(UnexpectedMessage))
  assert_eq(subscriber.pending_notice_count(), 0)
  assert_eq(delivered.notices().length(), 2)
}

///|
test "sequential effects operations never borrow each other's notices" {
  let session = client_session_ready()
  let (_, opened) = session
    .subscribe_track_effects(client_track(b"video"))
    .unwrap()
  assert_eq(opened.notices(), [])
  let closed = session.close_effects(0UL, b"")
  assert_eq(closed.notices(), [Lifecycle(SessionEndedNotice(Local(0UL, b"")))])
  assert_eq(opened.notices(), [])
  assert_eq(session.pending_notice_count(), 0)
}

///|
test "empty effects value has no actions or notices" {
  let empty = SessionEffects::empty()
  assert_true(empty.is_empty())
  assert_eq(empty.actions(), [])
  assert_eq(empty.notices(), [])
}

///|
test "action-only session methods stage notices that take_notices drains" {
  let subscriber = subscriber_started()
  let goaway = @protocol.encode_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap()
  let actions = subscriber.receive(StreamData(StreamId(11), goaway)).unwrap()
  assert_eq(actions, [])
  assert_eq(subscriber.pending_notice_count(), 2)
  let staged = subscriber.take_notices()
  assert_eq(staged.length(), 2)
  assert_eq(subscriber.pending_notice_count(), 0)
}
