///|
test "SUBSCRIBE PUBLISH_DONE closes its request direction once while objects drain" {
  let subscriber = subscriber_started()
  let done = @protocol.encode_publish_done({
    code: 0UL,
    stream_count: 1UL,
    reason: b"",
  }).unwrap()
  assert_eq(
    subscriber.receive(StreamData(StreamId(30), done)),
    Ok([SendFin(StreamId(30), b"")]),
  )
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(30))), Ok([]))
  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(40), Unidirectional)),
    Ok([]),
  )
  let header = subscriber_header(0UL, true)
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(40), @protocol.encode_subgroup_header(header)),
    ),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subgroup_frame(
          header,
          None,
          subscriber_frame(0UL, b"late"),
        ).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Object(
      ObjectReceivedNotice(
        0UL,
        40,
        { namespace_fields: [b"demo"], name: b"video", },
        header,
        [subscriber_frame(0UL, b"late")],
      ),
    ),
  ])

  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(40))), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Object(GroupFinishedNotice(0UL, 0UL)),
    Object(ObjectStreamFinishedNotice(0UL, 40)),
    Publish(
      PublishDoneNotice(0UL, { code: 0UL, stream_count: 1UL, reason: b"", }),
    ),
  ])
}

///|
test "PUBLISH_DONE received before malformed Object FIN reports once after stream retirement" {
  let subscriber = subscriber_started()
  let done = @protocol.PublishDoneMessage::{
    code: 0UL,
    stream_count: 1UL,
    reason: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(30), @protocol.encode_publish_done(done).unwrap()),
    ),
    Ok([SendFin(StreamId(30), b"")]),
  )
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(30))), Ok([]))
  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(40), Unidirectional)),
    Ok([]),
  )
  let header = subscriber_header(1UL, false)
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subgroup_header(header) + b"\x00\x02x",
      ),
    ),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(InboundStreamFinished(StreamId(40))),
    Ok([StopReceiving(StreamId(40), 3UL)]),
  )
  assert_eq(subscriber.take_notices(), [Publish(PublishDoneNotice(0UL, done))])

  assert_eq(subscriber.receive(StreamReset(StreamId(40), 1UL)), Ok([]))
}

///|
test "initial REQUEST_ERROR closes the request direction once" {
  let subscriber = subscriber_pending()
  let error = @protocol.RequestErrorMessage::{
    code: 1UL,
    retry_interval: 0UL,
    reason: b"rejected",
    redirect: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(30), @protocol.encode_request_error(error).unwrap()),
    ),
    Ok([SendFin(StreamId(30), b"")]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscribeRejectedNotice(0UL, error)),
  ])

  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(30))), Ok([]))
  assert_eq(subscriber.cancel_request(0UL), Ok([]))
}

///|
test "NEW_GROUP_REQUEST requires DYNAMIC_GROUPS in SUBSCRIBE_OK properties" {
  let cases : Array[(Bytes, Bool)] = [
    (b"", false),
    (b"\x30\x00", false),
    (b"\x30\x01", true),
    (b"\x2f\x01x\x01\x01", true),
  ]
  let new_group : Array[@protocol.MessageParameter] = [NewGroupRequest(1UL)]
  for (properties, supported) in cases {
    let subscriber = subscriber_pending()
    let response = @protocol.encode_subscribe_ok({
      track_alias: 1UL,
      parameters: [],
      properties,
    }).unwrap()
    ignore(subscriber.receive(StreamData(StreamId(30), response)).unwrap())
    ignore(subscriber.take_notices())
    match subscriber.update_subscription(0UL, new_group) {
      Ok((_, [SendChunk(StreamId(30), _)])) if supported => ()
      Err(Encoding(error)) if !supported &&
        error.cause() == InvalidParameterValue(0x32UL) => ()
      _ => fail("NEW_GROUP_REQUEST did not follow DYNAMIC_GROUPS support")
    }
  }

  let subscriber = subscriber_pending()
  let response = @protocol.encode_subscribe_ok({
    track_alias: 1UL,
    parameters: [],
    properties: b"\x30\x02",
  }).unwrap()
  assert_eq(
    subscriber.receive(StreamData(StreamId(30), response)),
    Ok([CloseConnection(3UL, b"")]),
  )
  assert_eq(subscriber.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(3UL, b""))),
  ])
  let malformed_subscriber = subscriber_pending()
  let malformed = b"\x04\x00\x03\x01\x00\x30"
  assert_eq(
    malformed_subscriber.receive(StreamData(StreamId(30), malformed)),
    Ok([
      AbortSend(StreamId(30), @protocol.stream_reset_malformed_track),
      StopReceiving(StreamId(30), @protocol.stream_reset_malformed_track),
    ]),
  )
  assert_eq(malformed_subscriber.take_notices(), [
    Track(
      MalformedSubscriptionTrackNotice(
        0,
        subscriber_track(),
        InvalidTrackProperties,
      ),
    ),
    Subscribe(LocalSubscriptionEndedNotice(0, 30, subscriber_track())),
  ])
}

///|
test "SUBSCRIBE update FIN still accepts SUBSCRIBE_OK, late Objects, and PUBLISH_DONE" {
  let subscriber = subscriber_pending()
  assert_eq(
    subscriber.finish_subscription_updates(0UL),
    Ok([SendFin(StreamId(30), b"")]),
  )
  assert_eq(subscriber.finish_subscription_updates(0UL), Ok([]))
  let subscribe_ok = @protocol.encode_subscribe_ok({
    track_alias: 1UL,
    parameters: [],
    properties: b"",
  }).unwrap()
  assert_eq(subscriber.receive(StreamData(StreamId(30), subscribe_ok)), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscribeEstablishedNotice(0UL, 1UL)),
  ])

  assert_eq(
    subscriber.update_subscription(0UL, []),
    Err(SubscriptionNotAccepted),
  )
  let done = @protocol.PublishDoneMessage::{
    code: 0UL,
    stream_count: 1UL,
    reason: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(30), @protocol.encode_publish_done(done).unwrap()),
    ),
    Ok([]),
  )
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(30))), Ok([]))
  let header = subscriber_header(0UL, true)
  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(40), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(40), @protocol.encode_subgroup_header(header)),
    ),
    Ok([]),
  )
  let frame = subscriber_frame(0UL, b"late")
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subgroup_frame(header, None, frame).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Object(
      ObjectReceivedNotice(
        0UL,
        40,
        { namespace_fields: [b"demo"], name: b"video", },
        header,
        [frame],
      ),
    ),
  ])

  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(40))), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Object(GroupFinishedNotice(0UL, 0UL)),
    Object(ObjectStreamFinishedNotice(0UL, 40)),
    Publish(PublishDoneNotice(0UL, done)),
  ])
}
