///|
fn accepted_peer_publication_for_ended_test() -> (Session, @protocol.TrackName) raise {
  let subscriber = client_session_with_filter_budget()
  let track = client_track(b"video")
  ignore(subscriber.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  ignore(subscriber.take_notices())
  ignore(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_publish({
          request_id: 1,
          track,
          track_alias: 1,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
  )
  ignore(subscriber.take_notices())
  assert_eq(
    subscriber.accept_publication(InboundRequest::new(1, 40)),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_request_ok(
          { parameters: [], properties: b"", },
          Publish,
        ).unwrap(),
      ),
    ]),
  )
  ignore(subscriber.take_notices())
  (subscriber, track)
}

///|
test "subscriber accepts an inbound PUBLISH and receives its objects" {
  let subscriber = client_session_with_filter_budget()
  let track = client_track(b"video")
  let publish = @protocol.PublishMessage::{
    request_id: 1,
    track,
    track_alias: 1,
    parameters: [],
    properties: b"",
  }
  ignore(
    subscriber
    .receive(InboundStreamStarted(StreamId(40), Bidirectional))
    .unwrap(),
  )
  ignore(subscriber.take_notices())
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(40), @protocol.encode_publish(publish).unwrap()),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Publish(
      PeerPublicationRequestedNotice(InboundRequest::new(1, 40), track, [], b""),
    ),
  ])

  let ok = @protocol.RequestOkMessage::{ parameters: [], properties: b"", }
  assert_eq(
    subscriber.accept_publication(InboundRequest::new(1, 40), response=ok),
    Ok([
      SendChunk(StreamId(40), @protocol.encode_request_ok(ok, Publish).unwrap()),
    ]),
  )
  assert_eq(subscriber.take_notices(), [
    Publish(PeerPublicationAcceptedNotice(InboundRequest::new(1, 40))),
  ])

  let header = client_subgroup_header(1, 0)
  let frames = [client_object(0, b"hello")]
  ignore(
    subscriber
    .receive(InboundStreamStarted(StreamId(50), Unidirectional))
    .unwrap(),
  )
  ignore(subscriber.take_notices())
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(50),
        @protocol.encode_subgroup_stream(header, frames).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Object(ObjectReceivedNotice(1, 50, track, header, frames)),
  ])

  let done = @protocol.PublishDoneMessage::{
    code: 3,
    stream_count: 1,
    reason: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(StreamId(40), @protocol.encode_publish_done(done).unwrap()),
    ),
    Ok([SendFin(StreamId(40), b"")]),
  )
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(50))), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Object(GroupFinishedNotice(1, 0)),
    Object(ObjectStreamFinishedNotice(1, 50)),
    Publish(PublishDoneNotice(1, done)),
  ])

  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(40))), Ok([]))
}

///|
test "subscriber rejects an unwanted PUBLISH and ignores late objects" {
  let subscriber = client_session_with_filter_budget()
  let track = client_track(b"video")
  ignore(
    subscriber
    .receive(InboundStreamStarted(StreamId(40), Bidirectional))
    .unwrap(),
  )
  ignore(subscriber.take_notices())
  ignore(
    subscriber
    .receive(
      StreamData(
        StreamId(40),
        @protocol.encode_publish({
          request_id: 1,
          track,
          track_alias: 1,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    )
    .unwrap(),
  )
  ignore(subscriber.take_notices())
  let error = @protocol.RequestErrorMessage::{
    code: 0x20,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  assert_eq(
    subscriber.reject_publication(InboundRequest::new(1, 40), error),
    Ok([SendFin(StreamId(40), @protocol.encode_request_error(error).unwrap())]),
  )
  assert_eq(subscriber.take_notices(), [
    Publish(PeerPublicationRejectedNotice(InboundRequest::new(1, 40), error)),
  ])

  let header = client_subgroup_header(1, 0)
  ignore(
    subscriber
    .receive(InboundStreamStarted(StreamId(50), Unidirectional))
    .unwrap(),
  )
  ignore(subscriber.take_notices())
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(50),
        @protocol.encode_subgroup_stream(header, [client_object(0, b"x")]).unwrap(),
      ),
    ),
    Ok([StopReceiving(StreamId(50), 1)]),
  )
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(50))), Ok([]))
}

///|
test "subscriber updates a peer PUBLISH with REQUEST_UPDATE" {
  let subscriber = client_session_with_filter_budget()
  let track = client_track(b"video")
  ignore(
    subscriber
    .receive(InboundStreamStarted(StreamId(40), Bidirectional))
    .unwrap(),
  )
  ignore(subscriber.take_notices())
  ignore(
    subscriber
    .receive(
      StreamData(
        StreamId(40),
        @protocol.encode_publish({
          request_id: 1,
          track,
          track_alias: 1,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    )
    .unwrap(),
  )
  ignore(subscriber.take_notices())
  ignore(subscriber.accept_publication(InboundRequest::new(1, 40)).unwrap())
  ignore(subscriber.take_notices())
  let (update_id, actions) = subscriber
    .update_subscription(RequestId(1), [LocationFilter(NextObject)])
    .unwrap()
  assert_eq(update_id, RequestId(0))
  match actions {
    [SendChunk(StreamId(40), bytes)] =>
      match @protocol.decode_control(bytes) {
        Complete(RequestUpdate(update), _) => {
          assert_eq(update.request_id, 0UL)
          assert_eq(update.parameters, [LocationFilter(NextObject)])
        }
        _ => fail("expected REQUEST_UPDATE")
      }
    _ => fail("expected one REQUEST_UPDATE")
  }
  let ok = @protocol.RequestOkMessage::{
    parameters: [LargestObject(7, 1)],
    properties: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_request_ok(ok, RequestUpdate).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscriptionUpdateAcceptedNotice(1, 0, ok)),
  ])
}

///|
test "subscriber merges PUBLISH_STATE_NOTIFY on a peer PUBLISH" {
  let subscriber = client_session_with_filter_budget()
  let track = client_track(b"video")
  ignore(
    subscriber
    .receive(InboundStreamStarted(StreamId(40), Bidirectional))
    .unwrap(),
  )
  ignore(subscriber.take_notices())
  ignore(
    subscriber
    .receive(
      StreamData(
        StreamId(40),
        @protocol.encode_publish({
          request_id: 1,
          track,
          track_alias: 1,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    )
    .unwrap(),
  )
  ignore(subscriber.take_notices())
  ignore(subscriber.accept_publication(InboundRequest::new(1, 40)).unwrap())
  ignore(subscriber.take_notices())
  let notify = @protocol.PublishStateNotifyMessage::{
    parameters: [LargestObject(8, 2), Forward(false)],
  }
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_publish_state_notify(notify).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Publish(PublishStateNotifyReceivedNotice(1, notify)),
  ])

  let (update_id, actions) = subscriber
    .update_subscription(RequestId(1), [Forward(true)])
    .unwrap()
  assert_eq(update_id, RequestId(0))
  assert_eq(actions.length(), 1)
}

///|
test "peer PUBLISH FIN without PUBLISH_DONE ends the publication" {
  let (subscriber, _track) = accepted_peer_publication_for_ended_test()
  assert_eq(
    subscriber.receive(InboundStreamFinished(StreamId(40))),
    Ok([SendFin(StreamId(40), b"")]),
  )
  assert_eq(subscriber.take_notices(), [
    Publish(PeerPublicationEndedNotice(InboundRequest::new(1, 40))),
  ])
  assert_eq(subscriber.state(), Active)
}

///|
test "peer PUBLISH reset emits publication ended instead of subscription ended" {
  let (subscriber, _track) = accepted_peer_publication_for_ended_test()
  assert_eq(
    subscriber.receive(StreamReset(StreamId(40), 7UL)),
    Ok([AbortSend(StreamId(40), 7UL)]),
  )
  assert_eq(subscriber.take_notices(), [
    Publish(PeerPublicationEndedNotice(InboundRequest::new(1, 40))),
  ])
  assert_eq(subscriber.state(), Active)
}

///|
test "local PUBLISH encodes Publish-scope parameters" {
  let publisher = client_session_ready()
  let track = client_track(b"video")
  let parameters : Array[@protocol.MessageParameter] = [
    SubgroupDeliveryTimeout(25UL),
    Forward(true),
    SubscriberPriority(4),
  ]
  let (request_id, actions) = publisher
    .publish_track(track, TrackAlias(1), parameters~)
    .unwrap()
  assert_eq(actions, [OpenStream(Bidirectional, Request(request_id))])
  let wire = client_send_bytes(
    publisher.receive(StreamOpened(Request(request_id), StreamId(20))).unwrap(),
  )
  match @protocol.decode_control_with_context(wire, RequestStream) {
    Complete(Publish(message), _) => assert_eq(message.parameters, parameters)
    _ => fail("expected PUBLISH")
  }
}

///|
test "dynamic groups track property accepts only 0 or 1" {
  let kind = @protocol.track_property_dynamic_groups
  assert_eq(track_supports_dynamic_groups(b""), Some(false))
  assert_eq(
    track_supports_dynamic_groups(
      @protocol.encode_vi64(kind) + @protocol.encode_vi64(0UL),
    ),
    Some(false),
  )
  assert_eq(
    track_supports_dynamic_groups(
      @protocol.encode_vi64(kind) + @protocol.encode_vi64(1UL),
    ),
    Some(true),
  )
  assert_eq(
    track_supports_dynamic_groups(
      @protocol.encode_vi64(kind) + @protocol.encode_vi64(2UL),
    ),
    None,
  )
  assert_eq(track_supports_dynamic_groups(b"\x01"), None)
}

///|
test "publisher sends PUBLISH_STATE_NOTIFY on an accepted inbound subscription" {
  let publisher = publisher_started()
  let parameters : Array[@protocol.MessageParameter] = [
    LargestObject(5UL, 3UL),
    Forward(false),
  ]
  let actions = publisher
    .publish_state_notify(StreamId(40), parameters)
    .unwrap()
  match actions {
    [SendChunk(StreamId(40), bytes)] =>
      match @protocol.decode_control(bytes) {
        Complete(PublishStateNotify(message), _) =>
          assert_eq(message.parameters, parameters)
        _ => fail("expected PUBLISH_STATE_NOTIFY")
      }
    _ => fail("expected one PUBLISH_STATE_NOTIFY chunk")
  }
  assert_eq(publisher.take_notices(), [])
}

///|
test "local PUBLISH publisher sends PUBLISH_STATE_NOTIFY on its accepted stream" {
  let publisher = publisher_announced()
  let parameters : Array[@protocol.MessageParameter] = [LargestObject(5UL, 3UL)]
  let message = @protocol.PublishStateNotifyMessage::{ parameters, }
  assert_eq(
    publisher.publish_state_notify(StreamId(20), parameters),
    Ok([
      SendChunk(
        StreamId(20),
        @protocol.encode_publish_state_notify(message).unwrap(),
      ),
    ]),
  )
  assert_eq(publisher.take_notices(), [])
}

///|
test "publisher adds LARGEST_OBJECT from the largest published location" {
  let publisher = publisher_started()
  ignore(
    publisher.set_largest_published_location(RequestId(0), 5UL, 3UL).unwrap(),
  )
  let forward_off : Array[@protocol.MessageParameter] = [Forward(false)]
  let expected = @protocol.PublishStateNotifyMessage::{
    parameters: [LargestObject(5UL, 3UL), Forward(false)],
  }
  assert_eq(
    publisher.publish_state_notify(StreamId(40), forward_off),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_publish_state_notify(expected).unwrap(),
      ),
    ]),
  )
  let empty : Array[@protocol.MessageParameter] = []
  let expected_empty = @protocol.PublishStateNotifyMessage::{
    parameters: [LargestObject(5UL, 3UL)],
  }
  assert_eq(
    publisher.publish_state_notify(StreamId(40), empty),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_publish_state_notify(expected_empty).unwrap(),
      ),
    ]),
  )
  let explicit : Array[@protocol.MessageParameter] = [
    LargestObject(9UL, 1UL),
    Forward(true),
  ]
  let expected_explicit = @protocol.PublishStateNotifyMessage::{
    parameters: explicit,
  }
  assert_eq(
    publisher.publish_state_notify(StreamId(40), explicit),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_publish_state_notify(expected_explicit).unwrap(),
      ),
    ]),
  )
}

///|
test "PUBLISH_STATE_NOTIFY pauses and resumes forwarding" {
  let publisher = publisher_started()
  let token = publisher
    .open_object_stream(StreamId(40), publisher_header(1, false))
    .unwrap().0
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50))).unwrap())
  ignore(publisher.take_notices())
  let pause = @protocol.PublishStateNotifyMessage::{
    parameters: [Forward(false)],
  }
  assert_eq(
    publisher.publish_state_notify(StreamId(40), pause.parameters),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_publish_state_notify(pause).unwrap(),
      ),
      AbortSend(StreamId(50), 0),
    ]),
  )
  assert_eq(publisher.take_notices(), [])
  assert_eq(publisher.receive(SendCompleted(StreamId(50), Reset)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Stream(StreamSendFinishedNotice(50, Reset)),
  ])
  assert_eq(
    publisher.open_object_stream(StreamId(40), publisher_header(1, false)),
    Err(SubscriptionNotAccepted),
  )
  assert_eq(
    publisher.send_object_datagram(
      StreamId(40),
      update_datagram(1, 2, b"paused"),
    ),
    Err(SubscriptionNotAccepted),
  )
  let forward_on = @protocol.PublishStateNotifyMessage::{
    parameters: [Forward(true)],
  }
  assert_eq(
    publisher.publish_state_notify(StreamId(40), forward_on.parameters),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_publish_state_notify(forward_on).unwrap(),
      ),
    ]),
  )
  assert_eq(publisher.take_notices(), [])
  let resumed = publisher
    .open_object_stream(StreamId(40), publisher_header(1, false))
    .unwrap().0
  ignore(
    publisher.receive(StreamOpened(Object(resumed), StreamId(51))).unwrap(),
  )
  ignore(publisher.take_notices())
  assert_true(
    publisher.send_object(StreamId(51), publisher_frame(1, b"resumed")) is Ok(_),
  )
}

///|
test "PUBLISH_STATE_NOTIFY updates the publisher Location Filter" {
  let publisher = publisher_started()
  ignore(
    publisher.set_largest_published_location(RequestId(0), 5UL, 3UL).unwrap(),
  )
  let parameters : Array[@protocol.MessageParameter] = [
    LocationFilter(AbsoluteStart(6UL, 0UL)),
  ]
  let message = @protocol.PublishStateNotifyMessage::{
    parameters: [
      LargestObject(5UL, 3UL),
      LocationFilter(AbsoluteStart(6UL, 0UL)),
    ],
  }
  assert_eq(
    publisher.publish_state_notify(StreamId(40), parameters),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_publish_state_notify(message).unwrap(),
      ),
    ]),
  )
  let old_token = publisher
    .open_object_stream(StreamId(40), publisher_header(5, false))
    .unwrap().0
  ignore(
    publisher.receive(StreamOpened(Object(old_token), StreamId(50))).unwrap(),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.send_object(StreamId(50), publisher_frame(0, b"old")),
    Err(SubscriptionNotAccepted),
  )
  let new_token = publisher
    .open_object_stream(StreamId(40), publisher_header(6, false))
    .unwrap().0
  ignore(
    publisher.receive(StreamOpened(Object(new_token), StreamId(51))).unwrap(),
  )
  ignore(publisher.take_notices())
  assert_true(
    publisher.send_object(StreamId(51), publisher_frame(0, b"new")) is Ok(_),
  )
}

///|
test "PUBLISH_STATE_NOTIFY rejects invalid parameters without changing state" {
  let publisher = publisher_started()
  match publisher.publish_state_notify(StreamId(40), [SubscriberPriority(3)]) {
    Err(Encoding(error)) =>
      assert_eq(error.cause(), InvalidParameterScope(0x20))
    _ => fail("expected InvalidParameterScope")
  }
  match
    publisher.publish_state_notify(StreamId(40), [
      Forward(false),
      SubscriberPriority(3),
    ]) {
    Err(Encoding(error)) =>
      assert_eq(error.cause(), InvalidParameterScope(0x20))
    _ => fail("expected InvalidParameterScope")
  }
  match publisher.publish_state_notify(StreamId(40), [Expires(5UL)]) {
    Err(Encoding(error)) =>
      assert_eq(error.cause(), InvalidParameterScope(0x08))
    _ => fail("expected InvalidParameterScope")
  }
  match
    publisher.publish_state_notify(StreamId(40), [
      Forward(false),
      LargestObject(1UL, 2UL),
    ]) {
    Err(Encoding(error)) => assert_eq(error.cause(), ParametersOutOfOrder)
    _ => fail("expected ParametersOutOfOrder")
  }
  match
    publisher.publish_state_notify(StreamId(40), [
      LargestObject(1UL, 2UL),
      LargestObject(3UL, 4UL),
    ]) {
    Err(Encoding(error)) => assert_eq(error.cause(), DuplicateParameter(0x09))
    _ => fail("expected DuplicateParameter")
  }
  match
    publisher.publish_state_notify(StreamId(40), [
      LocationFilter(AbsoluteRange(2UL, 0UL, 1UL, 0UL)),
    ]) {
    Err(Encoding(error)) =>
      assert_eq(error.cause(), InvalidParameterValue(0x21))
    _ => fail("expected InvalidParameterValue")
  }
  assert_true(
    publisher.open_object_stream(StreamId(40), publisher_header(1, false))
    is Ok(_),
  )
}

///|
test "PUBLISH_STATE_NOTIFY rejects non-publisher roles and invalid states" {
  let publisher = publisher_started()
  assert_eq(
    publisher.publish_state_notify(StreamId(99), []),
    Err(UnknownStream),
  )
  ignore(publisher.publish_done(StreamId(40), 3UL, b"").unwrap())
  assert_eq(
    publisher.publish_state_notify(StreamId(40), []),
    Err(SubscriptionNotAccepted),
  )
  let closed = publisher_started()
  ignore(closed.close_effects(0UL, b""))
  assert_eq(closed.publish_state_notify(StreamId(40), []), Err(SessionClosed))
  let (subscriber, _track) = accepted_peer_publication_for_ended_test()
  assert_eq(
    subscriber.publish_state_notify(StreamId(40), []),
    Err(SubscriptionNotAccepted),
  )
  let pending = publisher_announced()
  ignore(
    pending.receive(InboundStreamStarted(StreamId(41), Bidirectional)).unwrap(),
  )
  ignore(
    pending
    .receive(
      StreamData(
        StreamId(41),
        @protocol.encode_subscribe({
          request_id: 1,
          track: publisher_track(),
          parameters: [],
        }).unwrap(),
      ),
    )
    .unwrap(),
  )
  assert_eq(pending.publish_state_notify(StreamId(41), []), Err(UnknownStream))
}

///|
test "PUBLISH_STATE_NOTIFY is rejected while a subscription update is pending" {
  let publisher = publisher_started()
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(40),
        request_update_bytes(RequestId(3UL), [forward_parameter(0)]),
      ),
    ),
    Ok([]),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.publish_state_notify(StreamId(40), [Forward(true)]),
    Err(RequestUpdatePending),
  )
}

///|
test "PUBLISH_STATE_NOTIFY roundtrips from publisher send to subscriber receive" {
  let publisher = publisher_started()
  let parameters : Array[@protocol.MessageParameter] = [
    LargestObject(5UL, 3UL),
    Forward(false),
  ]
  let actions = publisher
    .publish_state_notify(StreamId(40), parameters)
    .unwrap()
  let bytes = match actions {
    [SendChunk(StreamId(40), bytes)] => bytes
    _ => fail("expected one PUBLISH_STATE_NOTIFY chunk")
  }
  let subscriber = client_session_ready()
  let track = client_track(b"video")
  let (request_id, _) = subscriber.subscribe_track(track).unwrap()
  ignore(
    subscriber.receive(StreamOpened(Request(request_id), StreamId(20))).unwrap(),
  )
  ignore(subscriber.take_notices())
  ignore(
    subscriber
    .receive(
      StreamData(
        StreamId(20),
        @protocol.encode_subscribe_ok({
          track_alias: 1UL,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    )
    .unwrap(),
  )
  ignore(subscriber.take_notices())
  assert_eq(subscriber.receive(StreamData(StreamId(20), bytes)), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Publish(PublishStateNotifyReceivedNotice(request_id, { parameters, })),
  ])
}

///|
fn publish_state_notify_parameters(
  actions : Array[SessionAction],
) -> Array[@protocol.MessageParameter] raise {
  match actions {
    [SendChunk(StreamId(_), bytes)] =>
      match @protocol.decode_control(bytes) {
        Complete(PublishStateNotify(message), _) => message.parameters
        _ => fail("expected PUBLISH_STATE_NOTIFY")
      }
    _ => fail("expected one PUBLISH_STATE_NOTIFY chunk")
  }
}

///|
test "PUBLISH_STATE_NOTIFY keeps LARGEST_OBJECT from the PUBLISH parameters" {
  let publisher = client_session_ready()
  let track = publisher_track()
  let publish_parameters : Array[@protocol.MessageParameter] = [
    LargestObject(4UL, 2UL),
  ]
  let (request_id, _) = publisher
    .publish_track(track, TrackAlias(1UL), parameters=publish_parameters)
    .unwrap()
  ignore(
    publisher.receive(StreamOpened(Request(request_id), StreamId(20))).unwrap(),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(StreamData(StreamId(20), b"\x07\x00\x01\x00")),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    Publish(LocalPublishAcceptedNotice(request_id, track, TrackAlias(1UL))),
  ])
  let actions = publisher
    .publish_state_notify(StreamId(20), [Forward(false)])
    .unwrap()
  assert_eq(publish_state_notify_parameters(actions), [
    LargestObject(4UL, 2UL),
    Forward(false),
  ])
  assert_eq(
    publisher.requests.largest_published_location(request_id),
    Some((4UL, 2UL)),
  )
  assert_eq(publisher.next_group_id(track), Some(5UL))
}

///|
test "PUBLISH_STATE_NOTIFY keeps an explicit advanced LARGEST_OBJECT and resolves relative filters" {
  let publisher = publisher_started()
  ignore(
    publisher.set_largest_published_location(RequestId(0), 5UL, 3UL).unwrap(),
  )
  let advance = publisher
    .publish_state_notify(StreamId(40), [
      LargestObject(9UL, 1UL),
      Forward(false),
    ])
    .unwrap()
  assert_eq(advance.length(), 1)
  assert_eq(publish_state_notify_parameters(advance), [
    LargestObject(9UL, 1UL),
    Forward(false),
  ])
  assert_eq(
    publisher.requests.largest_published_location(RequestId(0)),
    Some((9UL, 1UL)),
  )
  assert_eq(publisher.next_group_id(publisher_track()), Some(10UL))
  let resumed = publisher
    .publish_state_notify(StreamId(40), [Forward(true)])
    .unwrap()
  assert_eq(publish_state_notify_parameters(resumed), [
    LargestObject(9UL, 1UL),
    Forward(true),
  ])
  let filtered = publisher
    .publish_state_notify(StreamId(40), [LocationFilter(NextObject)])
    .unwrap()
  assert_eq(publish_state_notify_parameters(filtered), [
    LargestObject(9UL, 1UL),
    LocationFilter(NextObject),
  ])
  let stale = publisher
    .open_object_stream(StreamId(40), publisher_header(9, false))
    .unwrap().0
  ignore(publisher.receive(StreamOpened(Object(stale), StreamId(50))).unwrap())
  ignore(publisher.take_notices())
  assert_eq(
    publisher.send_object(StreamId(50), publisher_frame(1, b"stale")),
    Err(SubscriptionNotAccepted),
  )
  let fresh = publisher
    .open_object_stream(StreamId(40), publisher_header(9, false))
    .unwrap().0
  ignore(publisher.receive(StreamOpened(Object(fresh), StreamId(51))).unwrap())
  ignore(publisher.take_notices())
  assert_true(
    publisher.send_object(StreamId(51), publisher_frame(2, b"fresh")) is Ok(_),
  )
}

///|
test "PUBLISH_STATE_NOTIFY resolves a relative LOCATION_FILTER from auto-completed LARGEST_OBJECT" {
  let publisher = publisher_started()
  ignore(
    publisher.set_largest_published_location(RequestId(0), 5UL, 3UL).unwrap(),
  )
  let actions = publisher
    .publish_state_notify(StreamId(40), [LocationFilter(NextObject)])
    .unwrap()
  assert_eq(publish_state_notify_parameters(actions), [
    LargestObject(5UL, 3UL),
    LocationFilter(NextObject),
  ])
  let stale = publisher
    .open_object_stream(StreamId(40), publisher_header(5, false))
    .unwrap().0
  ignore(publisher.receive(StreamOpened(Object(stale), StreamId(50))).unwrap())
  ignore(publisher.take_notices())
  assert_eq(
    publisher.send_object(StreamId(50), publisher_frame(3, b"stale")),
    Err(SubscriptionNotAccepted),
  )
  let fresh = publisher
    .open_object_stream(StreamId(40), publisher_header(5, false))
    .unwrap().0
  ignore(publisher.receive(StreamOpened(Object(fresh), StreamId(51))).unwrap())
  ignore(publisher.take_notices())
  assert_true(
    publisher.send_object(StreamId(51), publisher_frame(4, b"fresh")) is Ok(_),
  )
}

///|
test "PUBLISH_STATE_NOTIFY cancels an unopened pending object stream on pause" {
  let publisher = publisher_started()
  let token = publisher
    .open_object_stream(StreamId(40), publisher_header(1, false))
    .unwrap().0
  let pause = @protocol.PublishStateNotifyMessage::{
    parameters: [Forward(false)],
  }
  assert_eq(
    publisher.publish_state_notify(StreamId(40), pause.parameters),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_publish_state_notify(pause).unwrap(),
      ),
    ]),
  )
  assert_eq(
    publisher.receive(StreamOpened(Object(token), StreamId(50))),
    Ok([AbortSend(StreamId(50), 0)]),
  )
  assert_eq(publisher.take_notices(), [])
}
