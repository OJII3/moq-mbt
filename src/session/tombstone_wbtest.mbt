///|
fn tombstone_session_config(
  max_closed_request_stream_routes : UInt64,
) -> SessionConfig {
  {
    control_stream_buffer_limit: 1024UL * 1024UL,
    request_stream_buffer_limit: 65546UL,
    fetch_data_buffer_limit: 1024UL * 1024UL,
    unclassified_stream_buffer_limit: 1024UL * 1024UL,
    max_object_buffer_bytes: 16UL * 1024UL * 1024UL,
    max_closed_request_stream_routes,
    max_completed_requests: 1024UL,
    max_peer_update_ids: 1024UL,
    max_pending_peer_updates: 16UL,
    max_active_namespaces: 1024UL,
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
  assert_true(
    session.request_routing.request_stream_routes.get(StreamId(20)) is Some(_),
  )
  assert_true(
    session.request_routing.request_stream_routes.get(first_stream) is None,
  )
  assert_true(
    session.request_routing.request_stream_routes.get(second_stream) is Some(_),
  )
  assert_true(
    session.request_routing.request_stream_routes.get(third_stream) is Some(_),
  )
  assert_eq(session.request_routing.request_stream_routes.length(), 3)
  assert_eq(session.request_routing.closed_request_stream_routes, [
    second_stream, third_stream,
  ])
  assert_true(
    !session.request_routing.closed_request_stream_routes.contains(StreamId(20)),
  )

  // The evicted stream ignores late events without parsing them as a new request.
  assert_eq(session.receive(StreamData(first_stream, b"late")), Ok([]))
  assert_eq(session.receive(SendCompleted(first_stream, Sent)), Ok([]))
  assert_eq(session.receive(InboundStreamFinished(first_stream)), Ok([]))
  assert_eq(session.receive(StreamReset(first_stream, 1UL)), Ok([]))
  assert_eq(session.receive(SendStopped(first_stream, 1UL)), Ok([]))
  assert_eq(session.take_notices(), [])

  // Newest closed tombstones still absorb late events.
  assert_eq(session.receive(StreamData(second_stream, b"late")), Ok([]))
  assert_eq(session.receive(StreamData(third_stream, b"late")), Ok([]))
  assert_eq(session.take_notices(), [])

  ignore(session.receive(PeerClosed(0UL)))
  ignore(session.take_notices())
  assert_true(session.request_routing.request_stream_routes.is_empty())
  assert_true(session.request_routing.closed_request_stream_routes.is_empty())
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
  assert_true(
    session.request_routing.request_stream_routes.get(evicted) is None,
  )
  assert_true(
    session.request_routing.request_stream_routes.get(newest) is Some(_),
  )
  assert_true(session.inbound_stream_kinds.get(pruned) is None)
  assert_eq(session.request_routing.request_stream_routes.length(), 1)
  assert_eq(session.request_routing.closed_request_stream_routes, [newest])
  assert_true(
    session.request_routing.peer_request_ids.get(RequestId(1UL)) is None,
  )
  assert_true(
    session.request_routing.peer_request_ids.get(RequestId(3UL)) is None,
  )
  assert_eq(
    session.request_routing.peer_request_ids.get(RequestId(5UL)),
    Some(newest),
  )

  let late_new_request = @protocol.encode_subscribe({
    request_id: 7UL,
    track: { namespace_fields: [b"demo"], name: b"late", },
    parameters: [],
  }).unwrap()
  assert_eq(session.receive(StreamData(evicted, late_new_request)), Ok([]))
  assert_eq(session.take_notices(), [])
  assert_true(
    session.request_routing.request_stream_routes.get(evicted) is None,
  )
  assert_true(
    session.request_routing.peer_request_ids.get(RequestId(7UL)) is None,
  )

  // The newest closed route still absorbs late bytes rather than creating a request.
  let late_newest_request = @protocol.encode_subscribe({
    request_id: 9UL,
    track: { namespace_fields: [b"demo"], name: b"late", },
    parameters: [],
  }).unwrap()
  assert_eq(session.receive(StreamData(newest, late_newest_request)), Ok([]))
  assert_eq(session.take_notices(), [])
  assert_true(
    session.request_routing.peer_request_ids.get(RequestId(9UL)) is None,
  )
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
  assert_eq(session.request_routing.closed_request_stream_routes.length(), 2)
  assert_eq(session.request_routing.discarded_request_stream_routes.length(), 2)
  assert_eq(session.request_routing.request_stream_routes.length(), 2)
  let mut discarded_count = 0
  for (_, kind) in session.inbound_stream_kinds {
    if kind is Discarded {
      discarded_count += 1
    }
  }
  assert_eq(discarded_count, 2)
  assert_true(session.inbound_stream_kinds.get(streams[0]) is None)
  assert_true(session.inbound_stream_kinds.get(streams[3]) is None)
  assert_true(
    !session.request_routing.discarded_request_stream_routes.contains(
      streams[0],
    ),
  )

  // The newest evicted discarded markers and retained closed routes still
  // absorb late data without turning it into a new peer request.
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
    assert_true(
      session.request_routing.request_goaway_streams.get(stream) is Some(_),
    )
    assert_true(
      session.request_routing.request_goaway_deadlines.get(stream) is Some(_),
    )
    ignore(session.cancel_request(RequestId(request_id)).unwrap())
    ignore(session.take_notices())
  }
  let evicted = StreamId(50)
  let newest = StreamId(52)
  assert_true(
    session.request_routing.request_stream_routes.get(evicted) is None,
  )
  assert_true(
    session.request_routing.request_goaway_streams.get(evicted) is None,
  )
  assert_true(
    session.request_routing.request_goaway_deadlines.get(evicted) is None,
  )
  assert_true(
    session.request_routing.peer_request_ids.get(RequestId(1UL)) is None,
  )
  assert_eq(
    session.request_routing.peer_request_ids.get(RequestId(3UL)),
    Some(newest),
  )
  assert_true(
    session.request_routing.request_goaway_streams.get(newest) is Some(_),
  )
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
  assert_true(
    session.request_routing.peer_request_ids.get(RequestId(1UL)) is None,
  )
  assert_eq(
    session.request_routing.peer_request_ids.get(RequestId(3UL)),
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
  assert_eq(session.request_routing.request_stream_routes.length(), 3)
  assert_eq(session.request_routing.closed_request_stream_routes.length(), 3)
}
