///|
fn resubscribe_start_session(
  desired : Array[@session.DesiredSubscription],
) -> @session.Session {
  let session = @session.Session::new(
    Client,
    Draft22,
    { options: [], },
    desired_subscriptions=desired,
  ).unwrap()
  session.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  ignore(
    session.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=65535),
    ),
  )
  ignore(session.take_notices())
  ignore(session.start())
  ignore(session.take_notices())
  ignore(session.receive(StreamOpened(Control, StreamId(10))))
  ignore(session.take_notices())
  ignore(session.receive(InboundStreamStarted(StreamId(11), Unidirectional)))
  ignore(session.take_notices())
  session
}

///|
test "SETUP completion restores desired subscriptions with new request IDs" {
  let video = client_track(b"video")
  let audio = client_track(b"audio")
  let parameters : Array[@protocol.MessageParameter] = [
    { kind: 0x20UL, value: Byte(4), },
  ]
  let desired : Array[@session.DesiredSubscription] = [
    { track: video, parameters, },
    { track: audio, parameters: [], },
  ]
  let session = resubscribe_start_session(desired)
  let setup = @protocol.encode_setup({ options: [], }).unwrap()
  let split = setup.length() / 2
  assert_eq(
    session.receive(StreamData(StreamId(11), setup[:split].to_owned())),
    Ok([]),
  )
  assert_eq(session.take_notices(), [])
  assert_eq(
    session.receive(StreamData(StreamId(11), setup[split:].to_owned())),
    Ok([
      OpenStream(Bidirectional, Request(0)),
      OpenStream(Bidirectional, Request(2)),
    ]),
  )
  assert_eq(session.take_notices(), [
    Control(HandshakeCompleteNotice({ options: [], })),
  ])
  assert_eq(session.desired_subscriptions(), desired)

  assert_eq(
    session.receive(StreamOpened(Request(0), StreamId(30))),
    Ok([
      SendChunk(
        StreamId(30),
        @protocol.encode_subscribe({
          request_id: 0UL,
          track: video,
          parameters,
        }).unwrap(),
      ),
    ]),
  )
  assert_eq(
    session.receive(StreamOpened(Request(2), StreamId(32))),
    Ok([
      SendChunk(
        StreamId(32),
        @protocol.encode_subscribe({
          request_id: 2UL,
          track: audio,
          parameters: [],
        }).unwrap(),
      ),
    ]),
  )
  let (next_id, _) = session.subscribe_track(client_track(b"captions")).unwrap()
  assert_eq(next_id, RequestId(4UL))
}

///|
test "desired subscription snapshots are independent copies" {
  let parameter = @protocol.MessageParameter::{ kind: 0x20UL, value: Byte(3), }
  let source : Array[@session.DesiredSubscription] = [
    {
      track: { namespace_fields: [b"demo"], name: b"video", },
      parameters: [parameter],
    },
  ]
  let session = @session.Session::new(
    Client,
    Draft22,
    { options: [], },
    desired_subscriptions=source,
  ).unwrap()
  source[0].track.namespace_fields.push(b"changed")
  source[0].parameters.push({ kind: 0x20UL, value: Byte(9), })
  source.clear()
  let expected : Array[@session.DesiredSubscription] = [
    {
      track: { namespace_fields: [b"demo"], name: b"video", },
      parameters: [{ kind: 0x20UL, value: Byte(3), }],
    },
  ]
  assert_eq(session.desired_subscriptions(), expected)

  let snapshot = session.desired_subscriptions()
  snapshot[0].track.namespace_fields.push(b"snapshot")
  snapshot[0].parameters.push({ kind: 0x20UL, value: Byte(7), })
  snapshot.clear()
  assert_eq(session.desired_subscriptions(), expected)
}

///|
test "duplicate desired subscriptions restore independently and cancel one at a time" {
  let track = client_track(b"video")
  let session = resubscribe_start_session([
    { track, parameters: [], },
    { track, parameters: [], },
  ])
  assert_eq(
    session.receive(StreamData(StreamId(11), b"\xaf\x00\x00\x00")),
    Ok([
      OpenStream(Bidirectional, Request(0)),
      OpenStream(Bidirectional, Request(2)),
    ]),
  )
  ignore(session.take_notices())
  assert_eq(session.desired_subscriptions().length(), 2)
  assert_eq(session.cancel_request(RequestId(0UL)), Ok([]))
  assert_eq(session.desired_subscriptions().length(), 1)
  assert_eq(session.cancel_request(RequestId(2UL)), Ok([]))
  assert_eq(session.desired_subscriptions().length(), 0)
}

///|
test "SUBSCRIBE_OK and accepted updates synchronize desired parameters" {
  let session = client_session_ready()
  let track = client_track(b"video")
  let initial : Array[@protocol.MessageParameter] = [
    { kind: 0x20UL, value: Byte(1), },
  ]
  let (request_id, _) = session
    .subscribe_track(track, parameters=initial)
    .unwrap()
  assert_eq(session.desired_subscriptions(), [{ track, parameters: initial, }])
  ignore(session.receive(StreamOpened(Request(request_id), StreamId(30))))
  ignore(session.take_notices())
  let response_parameters : Array[@protocol.MessageParameter] = [
    { kind: 0x09UL, value: Location(3UL, 4UL), },
  ]
  assert_eq(
    session.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_subscribe_ok({
          track_alias: 1UL,
          parameters: response_parameters,
          properties: b"",
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(session.take_notices())
  assert_eq(session.desired_subscriptions(), [
    { track, parameters: response_parameters, },
  ])

  let update_parameter = @protocol.MessageParameter::{
    kind: 0x20UL,
    value: Byte(2),
  }
  let (update_id, _) = session
    .update_subscription(request_id, [update_parameter])
    .unwrap()
  ignore(
    session.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_request_ok_for(
          { parameters: [], properties: b"", },
          RequestUpdate,
        ).unwrap(),
      ),
    ),
  )
  ignore(session.take_notices())
  let effective = [response_parameters[0], update_parameter]
  assert_eq(session.desired_subscriptions(), [{ track, parameters: effective, }])
  assert_eq(update_id, RequestId(2UL))

  ignore(
    session
    .update_subscription(request_id, [{ kind: 0x20UL, value: Byte(3), }])
    .unwrap(),
  )
  let rejected = @protocol.RequestErrorMessage::{
    code: 0x20UL,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  ignore(
    session.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_request_error(rejected).unwrap(),
      ),
    ),
  )
  ignore(session.take_notices())
  assert_eq(session.desired_subscriptions(), [{ track, parameters: effective, }])
}

///|
test "cancel and forget remove desired subscriptions while closed snapshots remain available" {
  let track = client_track(b"video")
  let session = client_session_ready()
  let (first_id, _) = session.subscribe_track(track).unwrap()
  let (second_id, _) = session
    .subscribe_track(track, parameters=[{ kind: 0x20UL, value: Byte(2), }])
    .unwrap()
  assert_eq(session.desired_subscriptions().length(), 2)
  assert_eq(session.cancel_request(first_id), Ok([]))
  assert_eq(session.desired_subscriptions().length(), 1)
  assert_eq(session.cancel_request(second_id), Ok([]))
  assert_eq(session.desired_subscriptions().length(), 0)

  let active = client_session_ready()
  ignore(active.subscribe_track(track).unwrap())
  active.forget_desired_subscriptions(track)
  assert_eq(active.desired_subscriptions(), [])

  let closed = resubscribe_start_session([{ track, parameters: [], }])
  ignore(closed.receive(StreamData(StreamId(11), b"\xaf\x00\x00\x00")))
  ignore(closed.take_notices())
  assert_eq(closed.state(), Active)
  assert_eq(closed.desired_subscriptions().length(), 1)
  ignore(closed.receive(PeerClosed(0UL)))
  ignore(closed.take_notices())
  assert_eq(closed.state(), Closed)
  assert_eq(closed.desired_subscriptions().length(), 1)
  closed.forget_desired_subscriptions(track)
  assert_eq(closed.desired_subscriptions(), [])
}

///|
test "failed SETUP keeps desired subscriptions but does not restore requests" {
  let track = client_track(b"video")
  let desired : Array[@session.DesiredSubscription] = [
    { track, parameters: [], },
  ]
  let session = resubscribe_start_session(desired)
  assert_eq(
    session.receive(StreamData(StreamId(11), b"\xaf\x00\x00\x01\x01")),
    Ok([CloseConnection(3UL, b"")]),
  )
  assert_eq(session.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(3UL, b""))),
  ])
  assert_eq(session.state(), Closed)
  assert_eq(session.desired_subscriptions(), desired)
}
