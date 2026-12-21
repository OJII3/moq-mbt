///|
test "M3 rejected update drains a near-full stream set across cancellation" {
  let publisher = publisher_started()
  let active_streams : Array[Int64] = []
  for i = 0; i < 14; i = i + 1 {
    let token = match
      publisher
      .open_object_stream(StreamId(40), publisher_header(i.to_uint64(), false))
      .unwrap() {
      [OpenStream(Unidirectional, Object(token))] => token
      _ => fail("expected object stream")
    }
    let stream = 50L + i.to_int64()
    active_streams.push(stream)
    ignore(
      publisher.receive(StreamOpened(Object(token), StreamId(stream))).unwrap(),
    )
    ignore(publisher.take_notices())
  }
  let delayed_token = match
    publisher
    .open_object_stream(StreamId(40), publisher_header(14UL, false))
    .unwrap() {
    [OpenStream(Unidirectional, Object(token))] => token
    _ => fail("expected delayed object stream")
  }
  ignore(
    publisher
    .receive(StreamData(StreamId(40), request_update_bytes(3, [])))
    .unwrap(),
  )
  ignore(publisher.take_notices())

  let error = @protocol.RequestErrorMessage::{
    code: 1UL,
    retry_interval: 0UL,
    reason: b"resource pressure",
    redirect: b"",
  }
  let reject_actions : Array[@session.SessionAction] = [
    SendChunk(StreamId(40), @protocol.encode_request_error(error).unwrap()),
  ]
  for stream in active_streams {
    reject_actions.push(AbortSend(StreamId(stream), 0UL))
  }
  assert_eq(
    publisher.reject_subscription_update(
      @session.InboundRequestUpdate::new(1, 3UL, 40),
      error,
    ),
    Ok(reject_actions),
  )

  // The peer cancels while callbacks for the already-aborted streams are queued.
  assert_eq(
    publisher.cancel_request(1UL),
    Ok([AbortSend(StreamId(40), 1UL), StopReceiving(StreamId(40), 1UL)]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionEndedNotice(@session.InboundRequest::new(1UL, 40), {
        namespace_fields: [b"demo"],
        name: b"video",
      }),
    ),
  ])

  for stream in active_streams {
    assert_eq(publisher.receive(SendCompleted(StreamId(stream), Reset)), Ok([]))
    assert_eq(publisher.take_notices(), [
      Stream(StreamSendFinishedNotice(stream, Reset)),
    ])
  }
  assert_eq(
    publisher.receive(StreamOpened(Object(delayed_token), StreamId(80))),
    Ok([AbortSend(StreamId(80), 1UL)]),
  )
  assert_eq(publisher.cancel_request(1UL), Ok([]))
  assert_eq(
    publisher.receive(StreamData(StreamId(40), request_update_bytes(5, []))),
    Ok([]),
  )
}
