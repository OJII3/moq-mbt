///|
/// Completes a local SUBSCRIBE through SUBSCRIBE_OK, PUBLISH_DONE, and the
/// peer FIN. The local FIN is emitted as an action, so the send stays pending
/// transport completion.
fn late_event_completed_subscription(
  session : Session,
  track : @protocol.TrackName,
  stream : Int64,
) -> RequestId {
  let (request_id, _) = session.subscribe_track(track).unwrap()
  ignore(session.take_notices())
  ignore(
    session
    .receive(StreamOpened(Request(request_id), StreamId(stream)))
    .unwrap(),
  )
  ignore(session.take_notices())
  ignore(session.receive(StreamData(StreamId(stream), b"\x04\x00\x02\x01\x00")))
  ignore(session.take_notices())
  let done = @protocol.PublishDoneMessage::{
    code: 0UL,
    stream_count: 0UL,
    reason: b"",
  }
  ignore(
    session.receive(
      StreamData(StreamId(stream), @protocol.encode_publish_done(done).unwrap()),
    ),
  )
  ignore(session.take_notices())
  ignore(session.receive(InboundStreamFinished(StreamId(stream))))
  ignore(session.take_notices())
  request_id
}

///|
/// Retention contract: record eviction is driven by protocol lifetime and
/// terminal state only, never by outstanding transport completions. A late
/// `SendCompleted` after eviction is still accounted in `pending_sends` and
/// emits no actions or notices.
test "retention evicts completed records while their send is pending" {
  let session = retention_session_ready(1UL)
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let first_id = late_event_completed_subscription(session, track, 20L)
  assert_true(session.pending_sends.get(StreamId(20)) == Some(2UL))
  let second_id = late_event_completed_subscription(session, track, 22L)
  assert_true(session.requests.track_request(first_id) is None)
  assert_true(session.requests.track_request(second_id) is Some(_))
  assert_true(session.pending_sends.get(StreamId(20)) == Some(2UL))
  let effects = session
    .receive_effects(SendCompleted(StreamId(20), Sent))
    .unwrap()
  assert_eq(effects.actions(), [])
  assert_eq(effects.notices(), [])
  assert_true(session.pending_sends.get(StreamId(20)) == Some(1UL))
  let effects = session
    .receive_effects(SendCompleted(StreamId(20), Sent))
    .unwrap()
  assert_eq(effects.actions(), [])
  assert_eq(effects.notices(), [])
  assert_true(session.pending_sends.get(StreamId(20)) is None)
}

///|
test "late stream events after record eviction are no-ops apart from the drop notice" {
  let session = retention_session_ready(1UL)
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let first_id = late_event_completed_subscription(session, track, 20L)
  let second_id = late_event_completed_subscription(session, track, 22L)
  assert_true(session.requests.track_request(first_id) is None)
  let dropped = session
    .receive_effects(StreamDropped(StreamId(20), EventQueueBytes))
    .unwrap()
  assert_eq(dropped.actions(), [])
  assert_eq(dropped.notices(), [
    Stream(StreamDroppedNotice(StreamId(20), EventQueueBytes)),
  ])
  assert_true(session.requests.track_request(first_id) is None)
  let reset = session.receive_effects(StreamReset(StreamId(20), 1UL)).unwrap()
  assert_eq(reset.actions(), [])
  assert_eq(reset.notices(), [])
  let committed = session
    .receive_effects(StreamDataCommitted(StreamId(20)))
    .unwrap()
  assert_eq(committed.actions(), [])
  assert_eq(committed.notices(), [])
  assert_eq(session.state(), Active)
  assert_true(session.requests.track_request(second_id) is Some(_))
}

///|
test "reset send completion after eviction stays silent and keeps the session open" {
  let session = retention_session_ready(1UL)
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let first_id = late_event_completed_subscription(session, track, 20L)
  let _ = late_event_completed_subscription(session, track, 22L)
  assert_true(session.requests.track_request(first_id) is None)
  let effects = session
    .receive_effects(SendCompleted(StreamId(20), Reset))
    .unwrap()
  assert_eq(effects.actions(), [])
  assert_eq(effects.notices(), [])
  assert_eq(session.state(), Active)
}
