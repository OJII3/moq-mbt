///|
fn deadline_wbtest_publisher() -> Session raise {
  let session = Session::new(Client, Draft22, { options: [], }).unwrap()
  session.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  assert_eq(
    session.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=65535),
    ),
    Ok([]),
  )
  assert_eq(session.start(), Ok([OpenStream(Unidirectional, Control)]))
  assert_eq(
    session.receive(StreamOpened(Control, StreamId(10))),
    Ok([SendChunk(StreamId(10), b"\xaf\x00\x00\x00")]),
  )
  assert_eq(
    session.receive(InboundStreamStarted(StreamId(11), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    session.receive(StreamData(StreamId(11), b"\xaf\x00\x00\x00")),
    Ok([]),
  )
  ignore(session.take_notices())
  ignore(session.receive(SendCompleted(StreamId(10), Sent)))
  ignore(session.take_notices())
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  ignore(session.publish_track(track, TrackAlias(1)).unwrap())
  ignore(session.take_notices())
  ignore(session.receive(StreamOpened(Request(0), StreamId(20))).unwrap())
  ignore(session.take_notices())
  ignore(session.receive(StreamData(StreamId(20), b"\x07\x00\x01\x00")))
  ignore(session.take_notices())
  ignore(
    session.receive(InboundStreamStarted(StreamId(40), Bidirectional)).unwrap(),
  )
  ignore(session.take_notices())
  ignore(
    session
    .receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe({
          request_id: 1UL,
          track,
          parameters: [
            { kind: 0x02UL, value: VarInt(10UL), },
            { kind: 0x06UL, value: VarInt(20UL), },
          ],
        }).unwrap(),
      ),
    )
    .unwrap(),
  )
  ignore(session.take_notices())
  ignore(
    session.accept_subscription(InboundRequest::new(1UL, StreamId(40))).unwrap(),
  )
  ignore(session.take_notices())
  ignore(session.receive(Clock(100UL)).unwrap())
  ignore(session.take_notices())
  session
}

///|
fn deadline_wbtest_open_group(
  session : Session,
  group_id : UInt64,
) -> (ObjectGroupWriter, ObjectStreamToken) raise {
  let (group, actions) = session
    .open_object_group(StreamId(40), group_id)
    .unwrap()
  let token = match actions {
    [OpenStream(Unidirectional, Object(token))] => token
    _ => fail("expected one object stream open")
  }
  (group, token)
}

///|
test "timed outgoing stream count tracks finish and committed close" {
  let session = deadline_wbtest_publisher()
  assert_eq(session.object_streams.timed_outgoing_streams, 0)
  let (group, token) = deadline_wbtest_open_group(session, 0UL)
  ignore(session.receive(StreamOpened(Object(token), StreamId(50))))
  ignore(session.take_notices())
  ignore(group.finish().unwrap())
  assert_eq(session.object_streams.timed_outgoing_streams, 1)
  assert_eq(session.next_deadline_ms(), Some(120UL))
  ignore(session.receive(StreamDataCommitted(StreamId(50))).unwrap())
  assert_eq(session.object_streams.timed_outgoing_streams, 0)
  assert_eq(session.next_deadline_ms(), None)
}

///|
test "timed outgoing stream count tracks abort and end session" {
  let session = deadline_wbtest_publisher()
  let (group, token) = deadline_wbtest_open_group(session, 0UL)
  ignore(session.receive(StreamOpened(Object(token), StreamId(50))))
  ignore(session.take_notices())
  ignore(group.finish().unwrap())
  assert_eq(session.object_streams.timed_outgoing_streams, 1)
  ignore(group.abort(7UL).unwrap())
  assert_eq(session.object_streams.timed_outgoing_streams, 0)

  let (group2, token2) = deadline_wbtest_open_group(session, 1UL)
  ignore(session.receive(StreamOpened(Object(token2), StreamId(51))))
  ignore(session.take_notices())
  ignore(group2.finish().unwrap())
  assert_eq(session.object_streams.timed_outgoing_streams, 1)
  ignore(session.close(0UL, b""))
  assert_eq(session.object_streams.timed_outgoing_streams, 0)
  assert_eq(session.next_deadline_ms(), None)
}

///|
test "timed outgoing stream count increments when pending stream opens" {
  let session = deadline_wbtest_publisher()
  let (group, token) = deadline_wbtest_open_group(session, 0UL)
  ignore(group.finish().unwrap())
  assert_eq(session.object_streams.timed_outgoing_streams, 0)
  assert_eq(session.next_deadline_ms(), Some(120UL))
  ignore(session.receive(StreamOpened(Object(token), StreamId(50))))
  ignore(session.take_notices())
  assert_eq(session.object_streams.timed_outgoing_streams, 1)
  assert_eq(session.next_deadline_ms(), Some(120UL))
}

///|
test "timed outgoing stream count decrements on delivery timeout" {
  let session = deadline_wbtest_publisher()
  let (group, token) = deadline_wbtest_open_group(session, 0UL)
  ignore(session.receive(StreamOpened(Object(token), StreamId(50))))
  ignore(session.take_notices())
  ignore(group.finish().unwrap())
  assert_eq(session.object_streams.timed_outgoing_streams, 1)
  let before_deadline = session.receive(Clock(119UL)).unwrap()
  assert_eq(before_deadline.length(), 0)
  assert_eq(session.object_streams.timed_outgoing_streams, 1)
  let expired = session.receive(Clock(120UL)).unwrap()
  assert_true(expired.contains(AbortSend(StreamId(50), 2UL)))
  assert_eq(session.object_streams.timed_outgoing_streams, 0)
  assert_eq(session.next_deadline_ms(), None)
}

///|
test "timed pending stream timeout does not create a timed outgoing stream" {
  let session = deadline_wbtest_publisher()
  let (group, token) = deadline_wbtest_open_group(session, 0UL)
  ignore(group.finish().unwrap())
  assert_eq(session.object_streams.timed_outgoing_streams, 0)
  ignore(session.receive(Clock(120UL)).unwrap())
  ignore(session.take_notices())
  assert_eq(
    session.receive(StreamOpened(Object(token), StreamId(50))),
    Ok([AbortSend(StreamId(50), 2UL)]),
  )
  assert_eq(session.object_streams.timed_outgoing_streams, 0)
}
