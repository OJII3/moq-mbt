///|
test "resubscribe validation fails before starting any desired request" {
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let filter = @protocol.TrackPropertyFilter({
    set_id: Some(1),
    property_type: Some(0x0eUL),
    ranges: [{ start: 100UL, end: Some(200UL), }],
  })
  let desired : Array[DesiredSubscription] = [
    { track, parameters: [], },
    {
      track: { namespace_fields: [b"demo"], name: b"audio", },
      parameters: [filter],
    },
  ]
  let session = Session::new(
    Client,
    Draft22,
    { options: [], },
    desired_subscriptions=desired,
  ).unwrap()
  session.lifecycle = Ready
  session.peer_max_filter_ranges = 0UL
  assert_eq(session.resubscribe_desired(), Err(InvalidFilter))
  assert_true(session.requests.track_requests.requests.is_empty())
  assert_eq(session.request_ids.peek(), 0UL)
}

///|
test "desired subscription identity is the track, not the parameters" {
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let session = Session::new(Client, Draft22, { options: [], }, desired_subscriptions=[
    { track, parameters: [SubscriberPriority(1)], },
    { track, parameters: [SubscriberPriority(2)], },
  ]).unwrap()
  assert_eq(session.desired_subscriptions(), [
    { track, parameters: [SubscriberPriority(2)], },
  ])
  session.update_desired_subscription_parameters(track, [SubscriberPriority(3)])
  assert_eq(session.desired_subscriptions(), [
    { track, parameters: [SubscriberPriority(3)], },
  ])
  session.forget_desired_subscription(track)
  assert_eq(session.desired_subscriptions(), [])
}

///|
fn resubscribe_start_session(desired : Array[DesiredSubscription]) -> Session {
  let session = Session::new(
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
  let parameters : Array[@protocol.MessageParameter] = [SubscriberPriority(4)]
  let desired : Array[DesiredSubscription] = [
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
  let parameter = @protocol.SubscriberPriority(3)
  let source : Array[DesiredSubscription] = [
    {
      track: { namespace_fields: [b"demo"], name: b"video", },
      parameters: [parameter],
    },
  ]
  let session = Session::new(
    Client,
    Draft22,
    { options: [], },
    desired_subscriptions=source,
  ).unwrap()
  source[0].track.namespace_fields.push(b"changed")
  source[0].parameters.push(SubscriberPriority(9))
  source.clear()
  let expected : Array[DesiredSubscription] = [
    {
      track: { namespace_fields: [b"demo"], name: b"video", },
      parameters: [SubscriberPriority(3)],
    },
  ]
  assert_eq(session.desired_subscriptions(), expected)

  let snapshot = session.desired_subscriptions()
  snapshot[0].track.namespace_fields.push(b"snapshot")
  snapshot[0].parameters.push(SubscriberPriority(7))
  snapshot.clear()
  assert_eq(session.desired_subscriptions(), expected)
}

///|
test "duplicate desired subscriptions collapse by track and later parameters win" {
  let track = client_track(b"video")
  let session = resubscribe_start_session([
    { track, parameters: [SubscriberPriority(1)], },
    { track, parameters: [SubscriberPriority(2)], },
  ])
  assert_eq(session.desired_subscriptions(), [
    { track, parameters: [SubscriberPriority(2)], },
  ])
  assert_eq(
    session.receive(StreamData(StreamId(11), b"\xaf\x00\x00\x00")),
    Ok([OpenStream(Bidirectional, Request(0))]),
  )
  ignore(session.take_notices())
  assert_eq(session.desired_subscriptions().length(), 1)
  assert_eq(session.cancel_request(RequestId(0UL)), Ok([]))
  assert_eq(session.desired_subscriptions().length(), 0)
}

///|
test "SUBSCRIBE_OK and accepted updates synchronize desired parameters" {
  let session = client_session_ready()
  let track = client_track(b"video")
  let initial : Array[@protocol.MessageParameter] = [SubscriberPriority(1)]
  let (request_id, _) = session
    .subscribe_track(track, parameters=initial)
    .unwrap()
  assert_eq(session.desired_subscriptions(), [{ track, parameters: initial, }])
  ignore(session.receive(StreamOpened(Request(request_id), StreamId(30))))
  ignore(session.take_notices())
  let response_parameters : Array[@protocol.MessageParameter] = [
    LargestObject(3UL, 4UL),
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
  assert_eq(session.desired_subscriptions(), [{ track, parameters: initial, }])

  let update_parameter = @protocol.SubscriberPriority(2)
  let (update_id, _) = session
    .update_subscription(request_id, [update_parameter])
    .unwrap()
  ignore(
    session.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_request_ok(
          { parameters: [], properties: b"", },
          RequestUpdate,
        ).unwrap(),
      ),
    ),
  )
  ignore(session.take_notices())
  let effective : Array[@protocol.MessageParameter] = [update_parameter]
  assert_eq(session.desired_subscriptions(), [{ track, parameters: effective, }])
  assert_eq(update_id, RequestId(2UL))

  ignore(
    session.update_subscription(request_id, [SubscriberPriority(3)]).unwrap(),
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
    .subscribe_track(track, parameters=[SubscriberPriority(2)])
    .unwrap()
  assert_eq(session.desired_subscriptions(), [
    { track, parameters: [SubscriberPriority(2)], },
  ])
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
  let desired : Array[DesiredSubscription] = [{ track, parameters: [], }]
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

///|
test "resubscribe restores fill parameters and registers the fill fetch" {
  let client = client_session_ready()
  let track = client_track(b"latest")
  let fill = fill_latest_parameters(2UL)
  let (request_id, _) = client.subscribe_latest_effects(track, 2UL).unwrap()
  assert_eq(client.desired_subscriptions(), [{ track, parameters: fill, }])
  ignore(
    client.receive(StreamOpened(Request(request_id), StreamId(20))).unwrap(),
  )
  let response = @protocol.SubscribeOkMessage::{
    track_alias: 1UL,
    parameters: [LargestObject(4UL, 0UL)],
    properties: b"",
  }
  ignore(
    client.receive(
      StreamData(StreamId(20), @protocol.encode_subscribe_ok(response).unwrap()),
    ),
  )
  ignore(client.take_notices())
  let desired = client.desired_subscriptions()
  assert_eq(desired, [{ track, parameters: fill, }])
  let reconnected = resubscribe_start_session(desired)
  assert_eq(
    reconnected.receive(StreamData(StreamId(11), b"\xaf\x00\x00\x00")),
    Ok([OpenStream(Bidirectional, Request(0))]),
  )
  ignore(reconnected.take_notices())
  match reconnected.requests.fetch_record(RequestId(0UL)) {
    Some(fetch) => {
      assert_true(fetch.fill)
      assert_eq(fetch.fill_owner, Some(RequestId(0UL)))
    }
    None => fail("expected fill fetch after resubscribe")
  }
  let open_actions = reconnected
    .receive(StreamOpened(Request(RequestId(0UL)), StreamId(20)))
    .unwrap()
  let bytes = match open_actions {
    [SendChunk(StreamId(_), bytes)] => bytes
    _ => fail("expected SUBSCRIBE SendChunk")
  }
  assert_eq(
    @protocol.decode_control(bytes),
    Complete(
      Subscribe({ request_id: 0UL, track, parameters: fill, }),
      bytes.length(),
    ),
  )
}
