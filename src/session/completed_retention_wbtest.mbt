///|
fn retention_session_config(max_completed_requests : UInt64) -> SessionConfig {
  {
    control_stream_buffer_limit: 1024UL * 1024UL,
    request_stream_buffer_limit: @protocol.max_control_message_bytes(),
    fetch_data_buffer_limit: 1024UL * 1024UL,
    unclassified_stream_buffer_limit: 1024UL * 1024UL,
    max_object_buffer_bytes: 16UL * 1024UL * 1024UL,
    max_early_datagram_count: 256UL,
    max_early_datagram_bytes: 1024UL * 1024UL,
    max_early_object_streams: 0UL,
    publish_done_drain_timeout_ms: 10000UL,
    max_closed_request_stream_routes: 1024UL,
    max_completed_requests,
    max_peer_update_ids: 1024UL,
    max_request_updates: 16UL,
    max_active_namespaces: 1024UL,
    max_datagram_token_tracks: 256UL,
    max_track_validation_entries: 4096UL,
    max_session_buffered_bytes: 64UL * 1024UL * 1024UL,
  }
}

///|
fn retention_session_ready(max_completed_requests : UInt64) -> Session {
  let session = Session::new(
    Client,
    Draft22,
    { options: [], },
    config=retention_session_config(max_completed_requests),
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
test "completed request records evict past bound while active requests remain" {
  let session = retention_session_ready(2UL)
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let (active_id, _) = session.track_status(track).unwrap()
  ignore(
    session.receive(StreamOpened(Request(active_id), StreamId(20))).unwrap(),
  )
  ignore(session.take_notices())

  let completed_ids : Array[RequestId] = []
  let completed_streams : Array[StreamId] = []
  for stream in [22L, 24L, 26L, 28L, 30L] {
    let (request_id, _) = session.track_status(track).unwrap()
    completed_ids.push(request_id)
    let stream_id = StreamId(stream)
    completed_streams.push(stream_id)
    ignore(
      session.receive(StreamOpened(Request(request_id), stream_id)).unwrap(),
    )
    ignore(session.take_notices())
    ignore(session.cancel_request(request_id))
    ignore(session.take_notices())
  }
  assert_true(session.requests.track_status_request(active_id) is Some(_))
  for index in 0..<3 {
    assert_true(
      session.requests.track_status_request(completed_ids[index]) is None,
    )
  }
  for index in 3..<5 {
    assert_true(
      session.requests.track_status_request(completed_ids[index]) is Some(_),
    )
  }
  assert_eq(session.requests.track_status.track_status_requests.length(), 3)
  assert_eq(session.completed_requests.length(), 2)

  let evicted_stream = completed_streams[0]
  assert_eq(session.receive(StreamData(evicted_stream, b"late")), Ok([]))
  assert_eq(session.receive(InboundStreamFinished(evicted_stream)), Ok([]))
  assert_eq(session.receive(StreamReset(evicted_stream, 1UL)), Ok([]))
  assert_eq(session.receive(SendCompleted(evicted_stream, Sent)), Ok([]))
  assert_eq(session.cancel_request(completed_ids[0]), Err(UnknownRequest))
  assert_eq(session.take_notices(), [])
  assert_true(session.requests.track_status_request(active_id) is Some(_))
}

///|
test "zero completed request bound retains records until close" {
  let session = retention_session_ready(0UL)
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let ids : Array[RequestId] = []
  for stream in [22L, 24L, 26L] {
    let (request_id, _) = session.track_status(track).unwrap()
    ids.push(request_id)
    ignore(
      session
      .receive(StreamOpened(Request(request_id), StreamId(stream)))
      .unwrap(),
    )
    ignore(session.take_notices())
    ignore(session.cancel_request(request_id))
    ignore(session.take_notices())
  }
  assert_eq(session.requests.track_status.track_status_requests.length(), 3)
  assert_eq(session.completed_requests.length(), 0)
  for id in ids {
    assert_true(session.requests.track_status_request(id) is Some(_))
  }
  ignore(session.receive(PeerClosed(0UL)))
  assert_true(session.requests.track_status.track_status_requests.is_empty())
  assert_eq(session.completed_requests.length(), 0)
}

///|
test "retention skips collection when total records fit the bound" {
  let session = retention_session_ready(2UL)
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let (request_id, _) = session.track_status(track).unwrap()
  ignore(
    session.receive(StreamOpened(Request(request_id), StreamId(20))).unwrap(),
  )
  ignore(session.take_notices())
  ignore(session.cancel_request(request_id))
  ignore(session.take_notices())
  assert_true(session.requests.track_status_request(request_id) is Some(_))
  assert_eq(session.completed_requests.length(), 0)
}

///|
test "completed records across families stay bounded and clean companions" {
  let session = retention_session_ready(1UL)
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let start = @protocol.FetchLocation::{ group: 0UL, object: 0UL, }
  let end = @protocol.FetchLocation::{ group: 1UL, object: 0UL, }

  let (fetch_id, _) = session.fetch_track(track, start, end, []).unwrap()
  ignore(
    session.receive(StreamOpened(Request(fetch_id), StreamId(20))).unwrap(),
  )
  ignore(session.take_notices())
  ignore(session.cancel_fetch(fetch_id))
  ignore(session.take_notices())
  let (namespace_id, _) = session.subscribe_namespace(prefix).unwrap()
  ignore(
    session.receive(StreamOpened(Request(namespace_id), StreamId(22))).unwrap(),
  )
  ignore(session.take_notices())
  ignore(session.cancel_request(namespace_id))
  ignore(session.take_notices())
  let (tracks_id, _) = session.subscribe_tracks(prefix).unwrap()
  ignore(
    session.receive(StreamOpened(Request(tracks_id), StreamId(24))).unwrap(),
  )
  ignore(session.take_notices())
  ignore(session.cancel_request(tracks_id))
  ignore(session.take_notices())
  let (publish_id, _) = session.publish_track(track, TrackAlias(1UL)).unwrap()
  ignore(
    session.receive(StreamOpened(Request(publish_id), StreamId(26))).unwrap(),
  )
  ignore(session.take_notices())
  ignore(session.cancel_request(publish_id))
  ignore(session.take_notices())

  assert_true(session.requests.fetch_record(fetch_id) is None)
  assert_true(session.requests.namespaces.namespace_subscriptions.is_empty())
  assert_true(
    session.requests.subscription_tracks.subscribe_tracks_requests.is_empty(),
  )
  assert_eq(session.requests.track_requests.requests.length(), 1)
  assert_true(session.requests.track_request(publish_id) is Some(_))
  assert_eq(session.completed_requests.length(), 1)
  match session.completed_requests[0] {
    TrackRequestRecord(id) => assert_eq(id, publish_id)
    _ => fail("expected TrackRequestRecord")
  }
}

///|
test "evicted fetch still discards late fill headers safely" {
  let session = retention_session_ready(1UL)
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"archive",
  }
  let start = @protocol.FetchLocation::{ group: 0UL, object: 0UL, }
  let end = @protocol.FetchLocation::{ group: 1UL, object: 0UL, }
  let (first_id, _) = session.fetch_track(track, start, end, []).unwrap()
  ignore(
    session.receive(StreamOpened(Request(first_id), StreamId(20))).unwrap(),
  )
  ignore(session.take_notices())
  ignore(session.cancel_fetch(first_id))
  ignore(session.take_notices())
  let (second_id, _) = session.fetch_track(track, start, end, []).unwrap()
  ignore(
    session.receive(StreamOpened(Request(second_id), StreamId(22))).unwrap(),
  )
  ignore(session.take_notices())
  ignore(session.cancel_fetch(second_id))
  ignore(session.take_notices())
  assert_true(session.requests.fetch_record(first_id) is None)
  assert_true(session.requests.fetch_record(second_id) is Some(_))

  ignore(session.receive(InboundStreamStarted(StreamId(30), Unidirectional)))
  assert_eq(
    session.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_fetch_header({ request_id: first_id.to_uint64(), }),
      ),
    ),
    Ok([]),
  )
  assert_eq(session.receive(StreamData(StreamId(30), b"late")), Ok([]))
  assert_eq(session.receive(InboundStreamFinished(StreamId(30))), Ok([]))
  assert_eq(session.cancel_request(first_id), Err(UnknownRequest))
  assert_eq(session.state(), Active)
}

///|
test "cancelling streamless fill fetches triggers retention collection" {
  let session = retention_session_ready(1UL)
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"archive",
  }
  let fill : Array[@protocol.MessageParameter] = [
    FillParameters([LocationFilter(AbsoluteStart(0UL, 0UL))]),
  ]
  let (first_id, _) = session.subscribe_track(track, parameters=fill).unwrap()
  let (second_id, _) = session.subscribe_track(track, parameters=fill).unwrap()
  ignore(session.take_notices())
  assert_true(session.requests.fetch_record(first_id) is Some(_))
  assert_true(session.requests.fetch_record(second_id) is Some(_))

  ignore(session.cancel_fetch(first_id))
  assert_true(session.requests.fetch_record(first_id) is Some(_))
  assert_eq(session.completed_requests.length(), 1)

  ignore(session.cancel_fetch(second_id))
  assert_true(session.requests.fetch_record(first_id) is None)
  assert_true(session.requests.fetch_record(second_id) is Some(_))
  assert_eq(session.requests.fetch.evicted_fetches.length(), 1)
  assert_eq(session.completed_requests.length(), 1)
  assert_eq(session.state(), Active)
}

///|
test "evicting publisher record removes published subscription and largest location" {
  let session = retention_session_ready(1UL)
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let finish_publish = fn(stream : Int64) -> RequestId {
    let (request_id, _) = session
      .publish_track(track, TrackAlias(stream.reinterpret_as_uint64()))
      .unwrap()
    let stream_id = StreamId(stream)
    ignore(
      session.receive(StreamOpened(Request(request_id), stream_id)).unwrap(),
    )
    ignore(session.take_notices())
    let publish_ok = @protocol.encode_request_ok(
      { parameters: [], properties: b"", },
      Publish,
    ).unwrap()
    ignore(session.receive(StreamData(stream_id, publish_ok)).unwrap())
    ignore(session.take_notices())
    ignore(session.publish_done(stream_id, 0UL, b"").unwrap())
    ignore(session.take_notices())
    ignore(session.receive(InboundStreamFinished(stream_id)).unwrap())
    ignore(session.take_notices())
    request_id
  }
  let first_id = finish_publish(20L)
  session.requests.track_requests.largest_published_locations[first_id] = (
    3UL, 4UL,
  )
  let second_id = finish_publish(22L)
  assert_true(session.requests.track_request(first_id) is None)
  assert_true(session.requests.largest_published_location(first_id) is None)
  assert_true(session.requests.published_subscription(StreamId(20)) is None)
  assert_true(session.requests.track_request(second_id) is Some(_))
  assert_true(
    session.requests.track_requests.published_subscriptions.length().to_uint64() <=
    1UL,
  )
}

///|
test "evicted inbound peer request ignores late stream data safely" {
  let session = retention_session_ready(1UL)
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  ignore(session.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  ignore(session.take_notices())
  ignore(
    session.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_track_status({
          request_id: 1UL,
          track,
          parameters: [],
        }).unwrap(),
      ),
    ),
  )
  ignore(session.take_notices())
  ignore(session.cancel_request(RequestId(1UL)))
  ignore(session.take_notices())
  let (other_id, _) = session.track_status(track).unwrap()
  ignore(
    session.receive(StreamOpened(Request(other_id), StreamId(42))).unwrap(),
  )
  ignore(session.take_notices())
  ignore(session.cancel_request(other_id))
  ignore(session.take_notices())
  assert_true(session.requests.inbound_track_status(StreamId(40)) is None)
  assert_eq(session.receive(StreamData(StreamId(40), b"late")), Ok([]))
  assert_eq(session.receive(InboundStreamFinished(StreamId(40))), Ok([]))
  assert_eq(session.state(), Active)
}

///|
test "cancelled request before StreamOpened is retained until the delayed stream closes" {
  let session = retention_session_ready(1UL)
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let (subscribe_id, _) = session.subscribe_track(track).unwrap()
  let (publish_id, _) = session.publish_track(track, TrackAlias(1UL)).unwrap()
  assert_eq(session.cancel_request(subscribe_id), Ok([]))
  assert_eq(session.cancel_request(publish_id), Ok([]))
  ignore(session.take_notices())
  assert_true(session.requests.track_request(subscribe_id) is Some(_))
  assert_true(session.requests.track_request(publish_id) is Some(_))
  assert_eq(session.completed_requests.length(), 0)

  assert_eq(
    session.receive(StreamOpened(Request(subscribe_id), StreamId(20))),
    Ok([AbortSend(StreamId(20), 1UL), StopReceiving(StreamId(20), 1UL)]),
  )
  ignore(session.take_notices())
  assert_eq(session.state(), Active)
  assert_true(session.requests.track_request(subscribe_id) is Some(_))

  assert_eq(
    session.receive(StreamOpened(Request(publish_id), StreamId(22))),
    Ok([AbortSend(StreamId(22), 1UL), StopReceiving(StreamId(22), 1UL)]),
  )
  ignore(session.take_notices())
  assert_eq(session.state(), Active)
  assert_true(session.requests.track_request(subscribe_id) is None)
  assert_true(session.requests.track_request(publish_id) is Some(_))

  let (status_id, _) = session.track_status(track).unwrap()
  ignore(
    session.receive(StreamOpened(Request(status_id), StreamId(24))).unwrap(),
  )
  ignore(session.take_notices())
  ignore(session.cancel_request(status_id))
  ignore(session.take_notices())
  assert_true(session.requests.track_request(publish_id) is None)
  assert_true(session.requests.track_status_request(status_id) is Some(_))
  assert_eq(session.state(), Active)
}

///|
test "evicted cancelled subscriptions release aliases and stop late object streams safely" {
  let session = retention_session_ready(1UL)
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  for index in 0..<4 {
    let (request_id, _) = session.subscribe_track(track).unwrap()
    let stream = StreamId(20L + index.to_int64() * 2L)
    ignore(session.receive(StreamOpened(Request(request_id), stream)).unwrap())
    ignore(session.take_notices())
    let subscribe_ok = @protocol.encode_subscribe_ok({
      track_alias: (index + 1).to_uint64(),
      parameters: [],
      properties: b"",
    }).unwrap()
    ignore(session.receive(StreamData(stream, subscribe_ok)).unwrap())
    ignore(session.take_notices())
    assert_true(
      session.requests.track_alias_request(TrackAlias((index + 1).to_uint64()))
      is Some(_),
    )
    ignore(session.cancel_request(request_id))
    ignore(session.take_notices())
  }
  assert_true(
    session.requests.track_requests.aliases.length().to_uint64() <= 1UL,
  )
  assert_true(
    session.requests.track_requests.requests.length().to_uint64() <= 1UL,
  )
  assert_true(session.requests.track_alias_request(TrackAlias(1UL)) is None)

  ignore(session.receive(InboundStreamStarted(StreamId(60), Unidirectional)))
  let header = @protocol.encode_subgroup_header({
    track_alias: 1UL,
    group_id: 0UL,
    subgroup_id_mode: Zero,
    publisher_priority: None,
    end_of_group: false,
    first_object: true,
    has_properties: false,
  })
  assert_eq(
    session.receive(StreamData(StreamId(60), header)),
    Ok([StopReceiving(StreamId(60), 3UL)]),
  )
  assert_eq(session.receive(InboundStreamFinished(StreamId(60))), Ok([]))
  assert_eq(session.state(), Active)
}

///|
test "fetch data streams accept only explicit evicted tombstones, not ID parity" {
  let session = retention_session_ready(1UL)
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"archive",
  }
  let start = @protocol.FetchLocation::{ group: 0UL, object: 0UL, }
  let end = @protocol.FetchLocation::{ group: 1UL, object: 0UL, }

  let (other_id, _) = session.track_status(track).unwrap()
  assert_eq(other_id, RequestId(0UL))

  assert_eq(
    session.start_inbound_fetch_data(StreamId(70), RequestId(0UL)),
    Err(UnknownRequest),
  )
  assert_eq(
    session.start_inbound_fetch_data(StreamId(71), RequestId(1UL)),
    Err(UnknownRequest),
  )
  assert_eq(
    session.start_outbound_fetch_data(StreamId(72), RequestId(0UL)),
    Err(UnexpectedStream),
  )
  assert_eq(
    session.start_outbound_fetch_data(StreamId(73), RequestId(1UL)),
    Err(UnexpectedStream),
  )

  let (first_id, _) = session.fetch_track(track, start, end, []).unwrap()
  ignore(
    session.receive(StreamOpened(Request(first_id), StreamId(20))).unwrap(),
  )
  ignore(session.take_notices())
  ignore(session.cancel_fetch(first_id))
  ignore(session.take_notices())
  let (second_id, _) = session.fetch_track(track, start, end, []).unwrap()
  ignore(
    session.receive(StreamOpened(Request(second_id), StreamId(22))).unwrap(),
  )
  ignore(session.take_notices())
  ignore(session.cancel_fetch(second_id))
  ignore(session.take_notices())
  assert_true(session.requests.fetch_record(first_id) is None)
  assert_eq(session.requests.fetch.evicted_fetches.length(), 1)

  assert_eq(session.start_inbound_fetch_data(StreamId(74), first_id), Ok([]))
  assert_true(
    session.router.inbound_stream_kinds.get(StreamId(74)) is Some(Discarded),
  )
  assert_eq(
    session.start_outbound_fetch_data(StreamId(75), first_id),
    Ok([StopReceiving(StreamId(75), 1UL)]),
  )

  let (third_id, _) = session.fetch_track(track, start, end, []).unwrap()
  ignore(
    session.receive(StreamOpened(Request(third_id), StreamId(24))).unwrap(),
  )
  ignore(session.take_notices())
  ignore(session.cancel_fetch(third_id))
  ignore(session.take_notices())
  assert_eq(session.requests.fetch.evicted_fetches.length(), 1)
  assert_eq(
    session.start_inbound_fetch_data(StreamId(76), first_id),
    Err(UnknownRequest),
  )
  assert_eq(
    session.start_outbound_fetch_data(StreamId(77), first_id),
    Err(UnexpectedStream),
  )
  assert_eq(session.start_inbound_fetch_data(StreamId(78), second_id), Ok([]))
  assert_eq(session.state(), Active)
}
