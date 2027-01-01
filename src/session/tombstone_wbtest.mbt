///|
fn test_route_count(session : Session) -> Int32 {
  let mut count = 0
  for (_, entry) in session.streams.entries {
    if entry.route is Some(_) {
      count += 1
    }
  }
  count
}

///|
fn test_unclassified_buffer_count(session : Session) -> Int32 {
  let mut count = 0
  for (_, entry) in session.streams.entries {
    if entry.kind is None && entry.buffer is Some(_) {
      count += 1
    }
  }
  count
}

///|
fn test_incoming_object_stream_count(session : Session) -> Int32 {
  let mut count = 0
  for (_, entry) in session.streams.entries {
    if entry.incoming is Some(_) {
      count += 1
    }
  }
  count
}

///|
fn test_discarded_kind_count(session : Session) -> Int32 {
  let mut count = 0
  for (_, entry) in session.streams.entries {
    if entry.kind is Some(Discarded) {
      count += 1
    }
  }
  count
}

///|
fn tombstone_session_config(
  max_closed_request_stream_routes : UInt64,
) -> SessionConfig {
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
    max_closed_request_stream_routes,
    max_completed_requests: 1024UL,
    max_peer_update_ids: 1024UL,
    max_request_updates: 16UL,
    max_active_namespaces: 1024UL,
    max_datagram_token_tracks: 256UL,
    max_track_validation_entries: 4096UL,
    max_session_buffered_bytes: 64UL * 1024UL * 1024UL,
  }
}

///|
fn tombstone_session_ready(
  max_closed_request_stream_routes : UInt64,
) -> Session {
  let session = Session::new(
    Client,
    Draft22,
    { options: [], },
    config=tombstone_session_config(max_closed_request_stream_routes),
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
test "closed request-stream routes evict oldest tombstones but keep active routes" {
  let session = tombstone_session_ready(2UL)
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let (active_id, _) = session.track_status(track).unwrap()
  ignore(
    session.receive(StreamOpened(Request(active_id), StreamId(20))).unwrap(),
  )
  ignore(session.take_notices())
  for stream in [22L, 24L, 26L] {
    let (request_id, _) = session.track_status(track).unwrap()
    ignore(
      session
      .receive(StreamOpened(Request(request_id), StreamId(stream)))
      .unwrap(),
    )
    ignore(session.take_notices())
    ignore(session.cancel_request(request_id))
    ignore(session.take_notices())
  }
  let first_stream = StreamId(22)
  let second_stream = StreamId(24)
  let third_stream = StreamId(26)
  assert_true(session.streams.has_route(StreamId(20)))
  assert_true(!session.streams.has_route(first_stream))
  assert_true(session.streams.has_route(second_stream))
  assert_true(session.streams.has_route(third_stream))
  assert_eq(test_route_count(session), 3)
  assert_eq(session.streams.closed_routes, [second_stream, third_stream])
  assert_true(!session.streams.closed_routes.contains(StreamId(20)))

  assert_eq(session.receive(StreamData(first_stream, b"late")), Ok([]))
  assert_eq(session.receive(SendCompleted(first_stream, Sent)), Ok([]))
  assert_eq(session.receive(InboundStreamFinished(first_stream)), Ok([]))
  assert_eq(session.receive(StreamReset(first_stream, 1UL)), Ok([]))
  assert_eq(session.receive(SendStopped(first_stream, 1UL)), Ok([]))
  assert_eq(session.take_notices(), [])

  assert_eq(session.receive(StreamData(second_stream, b"late")), Ok([]))
  assert_eq(session.receive(StreamData(third_stream, b"late")), Ok([]))
  assert_eq(session.take_notices(), [])

  ignore(session.receive(PeerClosed(0UL)))
  ignore(session.take_notices())
  assert_true(test_route_count(session) == 0)
  assert_true(session.streams.closed_routes.is_empty())
}

///|
test "evicted peer request stream cannot be misdelivered as a new peer request" {
  let session = tombstone_session_ready(1UL)
  let announcement = @protocol.TrackNamespace::{ fields: [b"demo"], }
  for (stream_id, request_id) in [(40L, 1UL), (42L, 3UL), (44L, 5UL)] {
    let stream = StreamId(stream_id)
    ignore(session.receive(InboundStreamStarted(stream, Bidirectional)))
    ignore(session.take_notices())
    ignore(
      session
      .receive(
        StreamData(
          stream,
          @protocol.encode_publish_namespace({
            request_id,
            track_namespace: announcement,
            parameters: [],
          }).unwrap(),
        ),
      )
      .unwrap(),
    )
    ignore(session.take_notices())
    ignore(session.cancel_request(RequestId(request_id)).unwrap())
    ignore(session.take_notices())
  }
  let pruned = StreamId(40)
  let evicted = StreamId(42)
  let newest = StreamId(44)
  assert_true(!session.streams.has_route(evicted))
  assert_true(session.streams.has_route(newest))
  assert_true(session.streams.stream_kind(pruned) is None)
  assert_eq(test_route_count(session), 1)
  assert_eq(session.streams.closed_routes, [newest])
  assert_true(session.requests.peer_request_ids.get(RequestId(1UL)) is None)
  assert_true(session.requests.peer_request_ids.get(RequestId(3UL)) is None)
  assert_eq(session.requests.peer_request_ids.get(RequestId(5UL)), Some(newest))

  let late_new_request = @protocol.encode_subscribe({
    request_id: 7UL,
    track: { namespace_fields: [b"demo"], name: b"late", },
    parameters: [],
  }).unwrap()
  assert_eq(session.receive(StreamData(evicted, late_new_request)), Ok([]))
  assert_eq(session.take_notices(), [])
  assert_true(!session.streams.has_route(evicted))
  assert_true(session.requests.peer_request_ids.get(RequestId(7UL)) is None)

  let late_newest_request = @protocol.encode_subscribe({
    request_id: 9UL,
    track: { namespace_fields: [b"demo"], name: b"late", },
    parameters: [],
  }).unwrap()
  assert_eq(session.receive(StreamData(newest, late_newest_request)), Ok([]))
  assert_eq(session.take_notices(), [])
  assert_true(session.requests.peer_request_ids.get(RequestId(9UL)) is None)
}

///|
test "many evictions keep discarded markers bounded and newest tombstones absorb late events" {
  let session = tombstone_session_ready(2UL)
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let streams : Array[StreamId] = []
  for index = 0; index < 12; index = index + 1 {
    let stream = StreamId(100L + index.to_int64() * 2L)
    streams.push(stream)
    let (request_id, _) = session.track_status(track).unwrap()
    ignore(session.receive(StreamOpened(Request(request_id), stream)).unwrap())
    ignore(session.take_notices())
    ignore(session.cancel_request(request_id))
    ignore(session.take_notices())
  }
  assert_eq(session.streams.closed_routes.length(), 2)
  assert_eq(session.streams.discarded_routes.length(), 2)
  assert_eq(test_route_count(session), 2)
  assert_eq(test_discarded_kind_count(session), 2)
  assert_true(session.streams.stream_kind(streams[0]) is None)
  assert_true(session.streams.stream_kind(streams[3]) is None)
  assert_true(!session.streams.discarded_routes.contains(streams[0]))

  for index = 8; index < 12; index = index + 1 {
    assert_eq(session.receive(StreamData(streams[index], b"late")), Ok([]))
  }
  assert_eq(session.take_notices(), [])
}

///|
test "evicting a peer request stream clears request GOAWAY indexes" {
  let session = tombstone_session_ready(1UL)
  ignore(session.receive(Clock(0UL)))
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let goaway = @protocol.encode_goaway({ uri: b"", timeout_ms: 5UL, }).unwrap()
  for (stream_id, request_id) in [(50L, 1UL), (52L, 3UL)] {
    let stream = StreamId(stream_id)
    ignore(session.receive(InboundStreamStarted(stream, Bidirectional)))
    ignore(session.take_notices())
    ignore(
      session
      .receive(
        StreamData(
          stream,
          @protocol.encode_publish_namespace({
            request_id,
            track_namespace: prefix,
            parameters: [],
          }).unwrap(),
        ),
      )
      .unwrap(),
    )
    ignore(session.take_notices())
    assert_eq(session.receive(StreamData(stream, goaway)), Ok([]))
    ignore(session.take_notices())
    assert_true(session.goaways.has_request_goaway(stream))
    assert_true(session.deadlines.has(ReceivedRequestGoAway(stream)))
    ignore(session.cancel_request(RequestId(request_id)).unwrap())
    ignore(session.take_notices())
  }
  let evicted = StreamId(50)
  let newest = StreamId(52)
  assert_true(!session.streams.has_route(evicted))
  assert_true(!session.goaways.has_request_goaway(evicted))
  assert_true(!session.deadlines.has(ReceivedRequestGoAway(evicted)))
  assert_true(session.requests.peer_request_ids.get(RequestId(1UL)) is None)
  assert_eq(session.requests.peer_request_ids.get(RequestId(3UL)), Some(newest))
  assert_true(session.goaways.has_request_goaway(newest))
}

///|
test "evicted peer request IDs can no longer be cancelled" {
  let session = tombstone_session_ready(1UL)
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  for (stream_id, request_id) in [(60L, 1UL), (62L, 3UL)] {
    let stream = StreamId(stream_id)
    ignore(session.receive(InboundStreamStarted(stream, Bidirectional)))
    ignore(session.take_notices())
    ignore(
      session
      .receive(
        StreamData(
          stream,
          @protocol.encode_track_status({ request_id, track, parameters: [], }).unwrap(),
        ),
      )
      .unwrap(),
    )
    ignore(session.take_notices())
    ignore(session.cancel_request(RequestId(request_id)).unwrap())
    ignore(session.take_notices())
  }
  assert_true(session.requests.peer_request_ids.get(RequestId(1UL)) is None)
  assert_eq(
    session.requests.peer_request_ids.get(RequestId(3UL)),
    Some(StreamId(62)),
  )
  assert_eq(session.cancel_request(RequestId(1UL)), Err(UnknownRequest))
}

///|
test "zero closed request route bound keeps all tombstones for the session" {
  let session = tombstone_session_ready(0UL)
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  for stream in [22L, 24L, 26L] {
    let (request_id, _) = session.track_status(track).unwrap()
    ignore(
      session
      .receive(StreamOpened(Request(request_id), StreamId(stream)))
      .unwrap(),
    )
    ignore(session.take_notices())
    ignore(session.cancel_request(request_id))
    ignore(session.take_notices())
  }
  assert_eq(test_route_count(session), 3)
  assert_eq(session.streams.closed_routes.length(), 3)
}
