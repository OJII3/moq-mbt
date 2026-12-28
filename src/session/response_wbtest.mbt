///|
test "Session buffers interleaved fragmented PUBLISH and SUBSCRIBE responses independently" {
  let publish_ok = @protocol.encode_request_ok(
    { parameters: [], properties: b"", },
    Publish,
  ).unwrap()
  let subscribe_ok = @protocol.encode_subscribe_ok({
    track_alias: 2,
    parameters: [],
    properties: b"",
  }).unwrap()
  for split = 1; split < publish_ok.length(); split = split + 1 {
    let session = client_session_ready()
    ignore(
      session.publish_track(client_track(b"video"), TrackAlias(1)).unwrap(),
    )
    ignore(session.take_notices())
    ignore(session.subscribe_track(client_track(b"audio")).unwrap())
    ignore(session.take_notices())
    ignore(session.receive(StreamOpened(Request(0), StreamId(20))).unwrap())
    ignore(session.take_notices())
    ignore(session.receive(StreamOpened(Request(2), StreamId(30))).unwrap())
    ignore(session.take_notices())
    assert_eq(
      session.receive(StreamData(StreamId(20), publish_ok[:split].to_owned())),
      Ok([]),
    )
    assert_eq(
      session.receive(StreamData(StreamId(30), subscribe_ok[:split].to_owned())),
      Ok([]),
    )
    assert_eq(
      session.receive(StreamData(StreamId(30), subscribe_ok[split:].to_owned())),
      Ok([]),
    )
    assert_eq(session.take_notices(), [
      Subscribe(LocalSubscribeEstablishedNotice(2, 2)),
    ])

    assert_eq(
      session.receive(StreamData(StreamId(20), publish_ok[split:].to_owned())),
      Ok([]),
    )
    assert_eq(session.take_notices(), [
      Publish(
        LocalPublishAcceptedNotice(
          0,
          { namespace_fields: [b"demo"], name: b"video", },
          1UL,
        ),
      ),
    ])
  }
}

///|
test "Session rejects a second initial response after either request is accepted" {
  let publish_ok = @protocol.encode_request_ok(
    { parameters: [], properties: b"", },
    Publish,
  ).unwrap()
  let subscribe_ok = @protocol.encode_subscribe_ok({
    track_alias: 2,
    parameters: [],
    properties: b"",
  }).unwrap()
  let rejected = @protocol.encode_request_error({
    code: 1,
    retry_interval: 0,
    reason: b"no",
    redirect: b"",
  }).unwrap()
  let request_ok_session = publisher_announced()
  assert_eq(
    request_ok_session.receive(StreamData(StreamId(20), publish_ok)),
    Ok([CloseConnection(3UL, b"")]),
  )
  assert_eq(request_ok_session.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(3UL, b""))),
  ])
  let rejected_session = publisher_announced()
  assert_eq(
    rejected_session.receive(StreamData(StreamId(20), rejected)),
    Ok([AbortSend(StreamId(20), 3), StopReceiving(StreamId(20), 3)]),
  )
  assert_eq(rejected_session.take_notices(), [
    Subscribe(
      LocalSubscriptionEndedNotice(0, 20, {
        namespace_fields: [b"demo"],
        name: b"video",
      }),
    ),
  ])
  for response in [subscribe_ok, rejected] {
    let session = subscriber_started()
    assert_eq(
      session.receive(StreamData(StreamId(30), response)),
      Ok([AbortSend(StreamId(30), 3), StopReceiving(StreamId(30), 3)]),
    )
    assert_eq(session.take_notices(), [
      Subscribe(
        LocalSubscriptionEndedNotice(0, 30, {
          namespace_fields: [b"demo"],
          name: b"video",
        }),
      ),
    ])
  }
}

///|
test "Session routes fragmented request rejections by request kind" {
  let session = client_session_ready()
  ignore(session.publish_track(client_track(b"video"), TrackAlias(1)).unwrap())
  ignore(session.take_notices())
  ignore(session.subscribe_track(client_track(b"audio")).unwrap())
  ignore(session.take_notices())
  ignore(session.receive(StreamOpened(Request(0), StreamId(20))).unwrap())
  ignore(session.take_notices())
  ignore(session.receive(StreamOpened(Request(2), StreamId(30))).unwrap())
  ignore(session.take_notices())
  let error = @protocol.RequestErrorMessage::{
    code: 1,
    retry_interval: 0,
    reason: b"no",
    redirect: b"",
  }
  let wire = @protocol.encode_request_error(error).unwrap()
  let last = wire.length() - 1
  assert_eq(
    session.receive(StreamData(StreamId(20), wire[:last].to_owned())),
    Ok([]),
  )
  assert_eq(
    session.receive(StreamData(StreamId(30), wire[:last].to_owned())),
    Ok([]),
  )
  assert_eq(
    session.receive(StreamData(StreamId(20), wire[last:].to_owned())),
    Ok([SendFin(StreamId(20), b"")]),
  )
  assert_eq(session.take_notices(), [
    Publish(LocalPublishRejectedNotice(0, error)),
  ])

  assert_eq(
    session.receive(StreamData(StreamId(30), wire[last:].to_owned())),
    Ok([SendFin(StreamId(30), b"")]),
  )
  assert_eq(session.take_notices(), [
    Subscribe(LocalSubscribeRejectedNotice(2, error)),
  ])
}
