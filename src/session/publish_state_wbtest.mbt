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
