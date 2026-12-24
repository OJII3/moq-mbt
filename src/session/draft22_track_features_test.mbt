///|
test "local TRACK_STATUS sends the request and reports LARGEST_OBJECT" {
  let client = client_session_with_filter_budget()
  let track = client_track(b"video")
  let (request_id, actions) = client
    .track_status(track, parameters=[{ kind: 0x03, value: Data(b"token"), }])
    .unwrap()
  assert_eq(request_id, RequestId(0))
  assert_eq(actions, [OpenStream(Bidirectional, Request(0))])
  let wire = client_send_bytes(
    client.receive(StreamOpened(Request(0), StreamId(30))).unwrap(),
  )
  match @protocol.decode_control_with_context(wire, RequestStream) {
    Complete(TrackStatus(request), _) => {
      assert_eq(request.request_id, 0UL)
      assert_eq(request.track, track)
      assert_eq(request.parameters, [{ kind: 0x03, value: Data(b"token"), }])
    }
    _ => fail("expected TRACK_STATUS")
  }
  let response = @protocol.RequestOkMessage::{
    parameters: [{ kind: 0x09, value: Location(10, 2), }],
    properties: b"\x02\x2a",
  }
  let response_wire = @protocol.encode_request_ok_for(response, TrackStatus).unwrap()
  assert_eq(
    client.receive(StreamData(StreamId(30), response_wire)),
    Ok([SendFin(StreamId(30), b"")]),
  )
  assert_eq(client.take_notices(), [
    TrackStatus(LocalTrackStatusReceivedNotice(RequestId(0), response)),
  ])

  assert_eq(client.receive(InboundStreamFinished(StreamId(30))), Ok([]))
}

///|
test "publisher answers TRACK_STATUS without creating subscription state" {
  let publisher = client_session_with_filter_budget()
  let track = client_track(b"video")
  ignore(
    publisher
    .receive(InboundStreamStarted(StreamId(40), Bidirectional))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_track_status({
          request_id: 1,
          track,
          parameters: [{ kind: 0x35, value: Byte(1), }],
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    TrackStatus(
      PeerTrackStatusRequestedNotice(
        @session.InboundRequest::new(1, 40),
        track,
        [{ kind: 0x35, value: Byte(1), }],
      ),
    ),
  ])

  let response = @protocol.RequestOkMessage::{
    parameters: [{ kind: 0x09, value: Location(4, 5), }],
    properties: b"\x02\x2a",
  }
  let encoded = @protocol.encode_request_ok_for(response, TrackStatus).unwrap()
  assert_eq(
    publisher.accept_track_status(@session.InboundRequest::new(1, 40), response),
    Ok([SendFin(StreamId(40), encoded)]),
  )
  assert_eq(publisher.take_notices(), [
    TrackStatus(
      PeerTrackStatusAcceptedNotice(@session.InboundRequest::new(1, 40)),
    ),
  ])

  assert_eq(publisher.receive(InboundStreamFinished(StreamId(40))), Ok([]))
  assert_eq(
    publisher.accept_track_status(@session.InboundRequest::new(1, 40), response),
    Err(UnexpectedMessage),
  )
}

///|
test "local SUBSCRIBE_TRACKS reports establishment and PUBLISH_SKIPPED" {
  let client = client_session_with_filter_budget()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let filter = range_filter(0x29, 1, Some(0x0e), [filter_range(1, Some(10))])
  let (request_id, actions) = client
    .subscribe_tracks(prefix, parameters=[filter])
    .unwrap()
  assert_eq(request_id, RequestId(0))
  assert_eq(actions, [OpenStream(Bidirectional, Request(0))])
  let wire = client_send_bytes(
    client.receive(StreamOpened(Request(0), StreamId(30))).unwrap(),
  )
  match @protocol.decode_control_with_context(wire, RequestStream) {
    Complete(SubscribeTracks(request), _) => {
      assert_eq(request.request_id, 0UL)
      assert_eq(request.track_namespace, prefix)
      assert_eq(request.parameters, [filter])
    }
    _ => fail("expected SUBSCRIBE_TRACKS")
  }
  let ok = @protocol.RequestOkMessage::{
    parameters: [{ kind: 0x08, value: VarInt(60), }],
    properties: b"",
  }
  assert_eq(
    client.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_request_ok_for(ok, SubscribeTracks).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(client.take_notices(), [
    SubscribeTracks(LocalSubscribeTracksEstablishedNotice(RequestId(0))),
  ])

  let skipped = @protocol.PublishSkippedMessage::{
    track_namespace_suffix: { fields: [b"extra"], },
    track_name: b"cam",
  }
  assert_eq(
    client.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_publish_skipped(skipped).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(client.take_notices(), [
    Publish(
      LocalPublishSkippedReceivedNotice(RequestId(0), {
        namespace_fields: [b"demo", b"extra"],
        name: b"cam",
      }),
    ),
  ])
}

///|
test "publisher accepts SUBSCRIBE_TRACKS, filters tracks, and reports skipped" {
  let publisher = client_session_with_filter_budget()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let filter = range_filter(0x29, 4, Some(0x0e), [filter_range(100, Some(200))])
  ignore(
    publisher
    .receive(InboundStreamStarted(StreamId(40), Bidirectional))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe_tracks({
          request_id: 1,
          track_namespace: prefix,
          parameters: [filter],
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    SubscribeTracks(
      PeerSubscribeTracksRequestedNotice(
        @session.InboundRequest::new(1, 40),
        prefix,
        [filter],
      ),
    ),
  ])

  let ok = @protocol.RequestOkMessage::{
    parameters: [{ kind: 0x08, value: VarInt(30), }],
    properties: b"",
  }
  let encoded = @protocol.encode_request_ok_for(ok, SubscribeTracks).unwrap()
  assert_eq(
    publisher.accept_subscribe_tracks(
      @session.InboundRequest::new(1, 40),
      response=ok,
    ),
    Ok([SendChunk(StreamId(40), encoded)]),
  )
  assert_eq(publisher.take_notices(), [
    SubscribeTracks(
      PeerSubscribeTracksAcceptedNotice(@session.InboundRequest::new(1, 40)),
    ),
  ])

  let tracked = @protocol.TrackName::{
    namespace_fields: [b"demo", b"news"],
    name: b"cam",
  }
  assert_eq(
    publisher.publish_skipped(RequestId(1), tracked),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_publish_skipped({
          track_namespace_suffix: { fields: [b"news"], },
          track_name: b"cam",
        }).unwrap(),
      ),
    ]),
  )
  assert_eq(
    publisher.publish_skipped(RequestId(1), tracked),
    Err(UnexpectedMessage),
  )
}

///|
test "SUBSCRIBE_TRACKS rejects overlapping namespace prefixes" {
  let publisher = client_session_with_filter_budget()
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  ignore(
    publisher
    .receive(InboundStreamStarted(StreamId(40), Bidirectional))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe_tracks({
          request_id: 1,
          track_namespace: prefix,
          parameters: [],
        }).unwrap(),
      ),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .accept_subscribe_tracks(@session.InboundRequest::new(1, 40))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .receive(InboundStreamStarted(StreamId(42), Bidirectional))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  let actions = publisher
    .receive(
      StreamData(
        StreamId(42),
        @protocol.encode_subscribe_tracks({
          request_id: 3,
          track_namespace: { fields: [b"demo", b"nested"], },
          parameters: [],
        }).unwrap(),
      ),
    )
    .unwrap()
  assert_eq(actions.length(), 1)
  match actions[0] {
    SendFin(StreamId(42), bytes) =>
      match @protocol.decode_control(bytes) {
        Complete(RequestError(error), _) => assert_eq(error.code, 0x30UL)
        _ => fail("expected PREFIX_OVERLAP")
      }
    _ => fail("expected REQUEST_ERROR and FIN")
  }
  assert_eq(publisher.take_notices(), [
    SubscribeTracks(
      PeerSubscribeTracksRejectedNotice(@session.InboundRequest::new(3, 42), {
        code: 0x30UL,
        retry_interval: 0UL,
        reason: b"",
        redirect: b"",
      }),
    ),
  ])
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
      PeerPublicationRequestedNotice(
        @session.InboundRequest::new(1, 40),
        track,
        [],
        b"",
      ),
    ),
  ])

  let ok = @protocol.RequestOkMessage::{ parameters: [], properties: b"", }
  assert_eq(
    subscriber.accept_publication(
      @session.InboundRequest::new(1, 40),
      response=ok,
    ),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_request_ok_for(ok, Publish).unwrap(),
      ),
    ]),
  )
  assert_eq(subscriber.take_notices(), [
    Publish(PeerPublicationAcceptedNotice(@session.InboundRequest::new(1, 40))),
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
    subscriber.reject_publication(@session.InboundRequest::new(1, 40), error),
    Ok([SendFin(StreamId(40), @protocol.encode_request_error(error).unwrap())]),
  )
  assert_eq(subscriber.take_notices(), [
    Publish(
      PeerPublicationRejectedNotice(@session.InboundRequest::new(1, 40), error),
    ),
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
  ignore(
    subscriber.accept_publication(@session.InboundRequest::new(1, 40)).unwrap(),
  )
  ignore(subscriber.take_notices())
  let (update_id, actions) = subscriber
    .update_subscription(RequestId(1), [
      { kind: 0x21, value: LocationFilter(NextObject), },
    ])
    .unwrap()
  assert_eq(update_id, RequestId(0))
  match actions {
    [SendChunk(StreamId(40), bytes)] =>
      match @protocol.decode_control(bytes) {
        Complete(RequestUpdate(update), _) => {
          assert_eq(update.request_id, 0UL)
          assert_eq(update.parameters, [
            { kind: 0x21, value: LocationFilter(NextObject), },
          ])
        }
        _ => fail("expected REQUEST_UPDATE")
      }
    _ => fail("expected one REQUEST_UPDATE")
  }
  let ok = @protocol.RequestOkMessage::{
    parameters: [{ kind: 0x09, value: Location(7, 1), }],
    properties: b"",
  }
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_request_ok_for(ok, RequestUpdate).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscriptionUpdateAcceptedNotice(1, 0, ok)),
  ])
}

///|
test "publisher rejects TRACK_STATUS without changing track state" {
  let publisher = client_session_with_filter_budget()
  let track = client_track(b"video")
  ignore(
    publisher
    .receive(InboundStreamStarted(StreamId(40), Bidirectional))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .receive(
      StreamData(
        StreamId(40),
        @protocol.encode_track_status({ request_id: 1, track, parameters: [], }).unwrap(),
      ),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  let error = @protocol.RequestErrorMessage::{
    code: 0x10,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  assert_eq(
    publisher.reject_track_status(@session.InboundRequest::new(1, 40), error),
    Ok([SendFin(StreamId(40), @protocol.encode_request_error(error).unwrap())]),
  )
  assert_eq(publisher.take_notices(), [
    TrackStatus(
      PeerTrackStatusRejectedNotice(@session.InboundRequest::new(1, 40), error),
    ),
  ])

  assert_eq(publisher.receive(InboundStreamFinished(StreamId(40))), Ok([]))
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
  ignore(
    subscriber.accept_publication(@session.InboundRequest::new(1, 40)).unwrap(),
  )
  ignore(subscriber.take_notices())
  let notify = @protocol.PublishStateNotifyMessage::{
    parameters: [
      { kind: 0x09, value: Location(8, 2), },
      { kind: 0x10, value: Byte(0), },
    ],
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
    .update_subscription(RequestId(1), [{ kind: 0x10, value: Byte(1), }])
    .unwrap()
  assert_eq(update_id, RequestId(0))
  assert_eq(actions.length(), 1)
}

///|
test "cancelled inbound TRACK_STATUS rejects late answers and releases drain" {
  let publisher = client_session_ready()
  let track = publisher_track()
  ignore(publisher.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_track_status({ request_id: 1, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.send_goaway(0UL),
    Ok([
      SendChunk(
        StreamId(10),
        @protocol.encode_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap(),
      ),
    ]),
  )
  assert_eq(publisher.state(), Draining)
  assert_eq(
    publisher.cancel_request(RequestId(1UL)),
    Ok([AbortSend(StreamId(40), 1UL), StopReceiving(StreamId(40), 1UL)]),
  )
  let response = @protocol.RequestOkMessage::{
    parameters: [],
    properties: b"",
  }
  let error = @protocol.RequestErrorMessage::{
    code: 0x10,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  assert_eq(
    publisher.accept_track_status(@session.InboundRequest::new(1, 40), response),
    Err(UnexpectedMessage),
  )
  assert_eq(
    publisher.reject_track_status(@session.InboundRequest::new(1, 40), error),
    Err(UnexpectedMessage),
  )
  assert_eq(publisher.take_notices(), [])
  assert_eq(
    publisher.receive(SendCompleted(StreamId(10), Sent)),
    Ok([CloseConnection(0UL, b"")]),
  )
  assert_eq(publisher.take_notices(), [
    Stream(StreamSendFinishedNotice(10, Sent)),
    Lifecycle(SessionEndedNotice(Local(0UL, b""))),
  ])
  assert_eq(publisher.state(), Closed)
}

///|
test "reset and stopped inbound TRACK_STATUS reject late answers" {
  let publisher = client_session_ready()
  let track = publisher_track()
  let response = @protocol.RequestOkMessage::{
    parameters: [],
    properties: b"",
  }
  let error = @protocol.RequestErrorMessage::{
    code: 0x10,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  ignore(publisher.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_track_status({ request_id: 1, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(StreamReset(StreamId(40), 7UL)),
    Ok([AbortSend(StreamId(40), 7UL)]),
  )
  assert_eq(
    publisher.accept_track_status(@session.InboundRequest::new(1, 40), response),
    Err(UnexpectedMessage),
  )
  assert_eq(
    publisher.reject_track_status(@session.InboundRequest::new(1, 40), error),
    Err(UnexpectedMessage),
  )
  assert_eq(publisher.receive(StreamReset(StreamId(40), 7UL)), Ok([]))
  assert_eq(publisher.receive(InboundStreamFinished(StreamId(40))), Ok([]))
  assert_eq(publisher.receive(SendCompleted(StreamId(40), Sent)), Ok([]))
  assert_eq(publisher.take_notices(), [])

  ignore(publisher.receive(InboundStreamStarted(StreamId(42), Bidirectional)))
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(42),
        @protocol.encode_track_status({ request_id: 3, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(SendStopped(StreamId(42), 9UL)),
    Ok([AbortSend(StreamId(42), 9UL), StopReceiving(StreamId(42), 9UL)]),
  )
  assert_eq(
    publisher.accept_track_status(@session.InboundRequest::new(3, 42), response),
    Err(UnexpectedMessage),
  )
  assert_eq(
    publisher.reject_track_status(@session.InboundRequest::new(3, 42), error),
    Err(UnexpectedMessage),
  )
  assert_eq(publisher.receive(SendStopped(StreamId(42), 9UL)), Ok([]))
  assert_eq(publisher.receive(InboundStreamFinished(StreamId(42))), Ok([]))
  assert_eq(publisher.take_notices(), [])
}

///|
test "peer FIN alone still lets a publisher answer inbound TRACK_STATUS" {
  let publisher = client_session_ready()
  let track = publisher_track()
  ignore(publisher.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_track_status({ request_id: 1, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(publisher.take_notices())
  assert_eq(publisher.receive(InboundStreamFinished(StreamId(40))), Ok([]))
  let response = @protocol.RequestOkMessage::{
    parameters: [],
    properties: b"",
  }
  assert_eq(
    publisher.accept_track_status(@session.InboundRequest::new(1, 40), response),
    Ok([
      SendFin(
        StreamId(40),
        @protocol.encode_request_ok_for(response, TrackStatus).unwrap(),
      ),
    ]),
  )
  assert_eq(publisher.take_notices(), [
    TrackStatus(
      PeerTrackStatusAcceptedNotice(@session.InboundRequest::new(1, 40)),
    ),
  ])
}

///|
fn accepted_peer_publication_for_ended_test() -> (
  @session.Session,
  @protocol.TrackName,
) raise {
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
    subscriber.accept_publication(@session.InboundRequest::new(1, 40)),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_request_ok_for(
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
test "peer PUBLISH FIN without PUBLISH_DONE ends the publication" {
  let (subscriber, _track) = accepted_peer_publication_for_ended_test()
  assert_eq(
    subscriber.receive(InboundStreamFinished(StreamId(40))),
    Ok([SendFin(StreamId(40), b"")]),
  )
  assert_eq(subscriber.take_notices(), [
    Publish(PeerPublicationEndedNotice(@session.InboundRequest::new(1, 40))),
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
    Publish(PeerPublicationEndedNotice(@session.InboundRequest::new(1, 40))),
  ])
  assert_eq(subscriber.state(), Active)
}

///|
fn server_session_with_filter_budget() -> @session.Session raise {
  let server = @session.Session::new(Server, Draft22, {
    options: [{ kind: 0x06, value: Integer(64UL), }],
  }).unwrap()
  server.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  ignore(
    server.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=65535),
    ),
  )
  ignore(server.take_notices())
  ignore(server.start())
  ignore(server.take_notices())
  ignore(server.receive(StreamOpened(Control, StreamId(10))))
  ignore(server.take_notices())
  ignore(server.receive(InboundStreamStarted(StreamId(11), Unidirectional)))
  ignore(server.take_notices())
  let peer_setup = @protocol.encode_setup({
    options: [{ kind: 0x06, value: Integer(64UL), }],
  }).unwrap()
  ignore(server.receive(StreamData(StreamId(11), peer_setup)))
  ignore(server.take_notices())
  ignore(server.receive(SendCompleted(StreamId(10), Sent)))
  ignore(server.take_notices())
  assert_eq(server.state(), Active)
  server
}

///|
test "peer SUBSCRIBE INCLUDE_PROPERTIES=0 empties SUBSCRIBE_OK properties but keeps filter resolution" {
  let server = server_session_with_filter_budget()
  let track = client_track(b"video")
  let properties = b"\x0e\x0a"
  let (request_id, track_alias) = server
    .register_published_track(track, properties~, parameters=[
      { kind: 0x06UL, value: VarInt(25UL), },
    ])
    .unwrap()
  assert_eq(request_id, RequestId(1UL))
  let parameters : Array[@protocol.MessageParameter] = [
    range_filter(0x27, 1, None, [filter_range(10, Some(10))]),
    { kind: 0x35UL, value: Byte(0), },
  ]
  let request = @session.InboundRequest::new(2UL, 40)
  assert_eq(
    server.receive(InboundStreamStarted(StreamId(40), Bidirectional)),
    Ok([]),
  )
  assert_eq(
    server.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe({ request_id: 2UL, track, parameters, }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(server.take_notices())
  assert_eq(
    server.accept_subscription(request),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_subscribe_ok({
          track_alias: track_alias.to_uint64(),
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ]),
  )
  ignore(server.take_notices())
  let header = @protocol.SubgroupHeader::{
    track_alias: track_alias.to_uint64(),
    group_id: 0UL,
    subgroup_id_mode: Zero,
    publisher_priority: None,
    end_of_group: true,
    first_object: true,
    has_properties: false,
  }
  let (token, actions) = server
    .open_object_stream(StreamId(40), header)
    .unwrap()
  assert_eq(actions, [OpenStream(Unidirectional, Object(token))])
  assert_eq(
    server.receive(StreamOpened(Object(token), StreamId(50))),
    Ok([SendChunk(StreamId(50), @protocol.encode_subgroup_header(header))]),
  )
  ignore(server.take_notices())
  let object = @protocol.SubgroupFrame::{
    object_id: 0UL,
    status: Normal,
    properties: b"",
    payload: b"ok",
  }
  assert_true(server.send_object(StreamId(50), object) is Ok(_))
}

///|
test "peer SUBSCRIBE INCLUDE_PROPERTIES absent or one keeps SUBSCRIBE_OK properties" {
  let track = client_track(b"video")
  let properties = b"\x0e\x0a"
  let parameter_sets : Array[Array[@protocol.MessageParameter]] = [
    [],
    [{ kind: 0x35UL, value: Byte(1), }],
  ]
  for parameters in parameter_sets {
    let server = server_session_ready()
    let (_, track_alias) = server
      .register_published_track(track, properties~)
      .unwrap()
    let request = @session.InboundRequest::new(2UL, 40)
    assert_eq(
      server.receive(InboundStreamStarted(StreamId(40), Bidirectional)),
      Ok([]),
    )
    assert_eq(
      server.receive(
        StreamData(
          StreamId(40),
          @protocol.encode_subscribe({ request_id: 2UL, track, parameters, }).unwrap(),
        ),
      ),
      Ok([]),
    )
    ignore(server.take_notices())
    assert_eq(
      server.accept_subscription(request),
      Ok([
        SendChunk(
          StreamId(40),
          @protocol.encode_subscribe_ok({
            track_alias: track_alias.to_uint64(),
            parameters: [],
            properties,
          }).unwrap(),
        ),
      ]),
    )
  }
}

///|
test "local PUBLISH encodes Publish-scope parameters" {
  let publisher = client_session_ready()
  let track = client_track(b"video")
  let parameters : Array[@protocol.MessageParameter] = [
    { kind: 0x06UL, value: VarInt(25UL), },
    { kind: 0x10UL, value: Byte(1), },
    { kind: 0x20UL, value: Byte(4), },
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
