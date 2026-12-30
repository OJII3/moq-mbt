///|
fn registry_session_ready() -> Session {
  let session = Session::new(
    Client,
    Draft22,
    { options: [], },
    config=SessionConfig::default(),
  ).unwrap()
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
  ignore(session.receive(StreamData(StreamId(11), b"\xaf\x00\x00\x00")))
  ignore(session.take_notices())
  session
}

///|
test "request family metadata and keys are total" {
  let families = RequestFamily::all()
  assert_eq(families.length(), 11)
  for family in families {
    let key = RequestKey::from_family(family, RequestId(7UL), StreamId(9L))
    assert_true(key.family() == family)
  }
  let owners : Array[RequestStreamOwner] = [
    TrackResponse(RequestId(1UL)),
    PublicationResponse(RequestId(1UL)),
    InboundSubscription(RequestId(1UL)),
    FetchResponse(RequestId(1UL)),
    NamespacePublicationResponse(RequestId(1UL)),
    PeerNamespacePublication(RequestId(1UL)),
    NamespaceSubscriptionResponse(RequestId(1UL)),
    InboundNamespaceSubscription(RequestId(1UL)),
    TrackStatusResponse(RequestId(1UL)),
    InboundTrackStatus(RequestId(1UL)),
    SubscribeTracksResponse(RequestId(1UL)),
    InboundSubscribeTracks(RequestId(1UL)),
  ]
  for owner in owners {
    let family = owner.family()
    assert_true(families.contains(family))
    assert_true(owner.key(StreamId(9L)).family() == family)
    assert_eq(owner.request_id(), RequestId(1UL))
  }
  assert_true(
    match TrackResponse(RequestId(1UL)).key(StreamId(9L)) {
      TrackRequestRecord(id) => id == RequestId(1UL)
      _ => false
    },
  )
  assert_true(
    match
      RequestStreamOwner::InboundSubscription(RequestId(1UL)).key(StreamId(9L)) {
      InboundSubscriptionRecord(stream) => stream == StreamId(9L)
      _ => false
    },
  )
  assert_true(
    PublicationResponse(RequestId(1UL)).inbound_route_family() ==
    Some(PeerPublicationRoute),
  )
  assert_true(TrackResponse(RequestId(1UL)).inbound_route_family() is None)
}

///|
test "request removal releases tracked response buffers across families" {
  let session = registry_session_ready()
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let start = @protocol.FetchLocation::{ group: 0UL, object: 0UL, }
  let end = @protocol.FetchLocation::{ group: 1UL, object: 0UL, }
  let (track_status_id, _) = session.track_status(track).unwrap()
  let (subscribe_tracks_id, _) = session.subscribe_tracks(prefix).unwrap()
  let (namespace_subscription_id, _) = session
    .subscribe_namespace(prefix)
    .unwrap()
  let (fetch_id, _) = session.fetch_track(track, start, end, []).unwrap()
  let (namespace_request_id, _) = session.publish_namespace(prefix, []).unwrap()
  let (track_request_id, _) = session
    .publish_track(track, TrackAlias(1UL))
    .unwrap()
  let entries : Array[(RequestKey, RequestId, StreamId)] = [
    (TrackStatusRequestRecord(track_status_id), track_status_id, StreamId(20)),
    (
      SubscribeTracksRequestRecord(subscribe_tracks_id),
      subscribe_tracks_id,
      StreamId(22),
    ),
    (
      NamespaceSubscriptionRecord(namespace_subscription_id),
      namespace_subscription_id,
      StreamId(24),
    ),
    (FetchRecord(fetch_id), fetch_id, StreamId(26)),
    (
      NamespaceRequestRecord(namespace_request_id),
      namespace_request_id,
      StreamId(28),
    ),
    (TrackRequestRecord(track_request_id), track_request_id, StreamId(30)),
  ]
  for entry in entries {
    let (key, request_id, stream) = entry
    let before = session.buffer_counter.bytes
    ignore(session.receive(StreamOpened(Request(request_id), stream)).unwrap())
    ignore(session.take_notices())
    ignore(session.receive(StreamData(stream, b"\x07")).unwrap())
    ignore(session.take_notices())
    let core = session.request_core(key).unwrap()
    assert_eq(core.response_buffer.retained_bytes(), 1)
    assert_true(session.buffer_counter.bytes == before + 1UL)
    session.remove_request_record(key)
    assert_true(session.request_core(key) is None)
    assert_true(session.buffer_counter.bytes == before)
  }
}

///|
test "release_all_response_buffers clears every retained response buffer" {
  let session = registry_session_ready()
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let (request_id, _) = session.track_status(track).unwrap()
  let stream = StreamId(20)
  ignore(session.receive(StreamOpened(Request(request_id), stream)).unwrap())
  ignore(session.take_notices())
  ignore(session.receive(StreamData(stream, b"\x07")).unwrap())
  ignore(session.take_notices())
  let core = session.request_core(TrackStatusRequestRecord(request_id)).unwrap()
  assert_eq(core.response_buffer.retained_bytes(), 1)
  assert_eq(session.buffer_counter.bytes, 1UL)
  session.requests.release_all_response_buffers()
  assert_eq(core.response_buffer.retained_bytes(), 0)
  assert_eq(session.buffer_counter.bytes, 0UL)
}
