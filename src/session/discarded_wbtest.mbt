///|
test "evicted request-stream discarded markers clear on FIN and reset" {
  let session = tombstone_session_ready(2UL)
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let streams = [StreamId(50), StreamId(52), StreamId(54), StreamId(56)]
  for stream in streams {
    let (request_id, _) = session.track_status(track).unwrap()
    ignore(session.receive(StreamOpened(Request(request_id), stream)).unwrap())
    ignore(session.take_notices())
    ignore(session.cancel_request(request_id))
    ignore(session.take_notices())
  }
  assert_true(
    session.router.inbound_stream_kinds.get(StreamId(50)) is Some(Discarded),
  )
  assert_true(
    session.router.inbound_stream_kinds.get(StreamId(52)) is Some(Discarded),
  )

  assert_eq(session.receive(InboundStreamFinished(StreamId(50))), Ok([]))
  assert_true(session.router.inbound_stream_kinds.get(StreamId(50)) is None)
  assert_true(
    !session.router.discarded_request_stream_routes.contains(StreamId(50)),
  )
  assert_eq(session.receive(StreamReset(StreamId(52), 1UL)), Ok([]))
  assert_true(session.router.inbound_stream_kinds.get(StreamId(52)) is None)
  assert_true(session.router.discarded_request_stream_routes.is_empty())
  assert_true(session.router.request_stream_routes.get(StreamId(54)) is Some(_))
  assert_true(session.router.request_stream_routes.get(StreamId(56)) is Some(_))
}

///|
test "cancelled fetch discarded markers clear on FIN and reset" {
  let session = tombstone_session_ready(1024UL)
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"archive",
  }
  let start = @protocol.FetchLocation::{ group: 0UL, object: 0UL, }
  let end = @protocol.FetchLocation::{ group: 1UL, object: 0UL, }

  let (first_request, _) = session.fetch_track(track, start, end, []).unwrap()
  ignore(session.cancel_fetch(first_request))
  ignore(session.take_notices())
  ignore(session.receive(InboundStreamStarted(StreamId(60), Unidirectional)))
  assert_eq(
    session.receive(
      StreamData(
        StreamId(60),
        @protocol.encode_fetch_header({ request_id: first_request.to_uint64(), }),
      ),
    ),
    Ok([]),
  )
  assert_true(
    session.router.inbound_stream_kinds.get(StreamId(60)) is Some(Discarded),
  )
  assert_eq(session.receive(InboundStreamFinished(StreamId(60))), Ok([]))
  assert_true(session.router.inbound_stream_kinds.get(StreamId(60)) is None)

  let (second_request, _) = session.fetch_track(track, start, end, []).unwrap()
  ignore(session.cancel_fetch(second_request))
  ignore(session.take_notices())
  ignore(session.receive(InboundStreamStarted(StreamId(62), Unidirectional)))
  assert_eq(
    session.receive(
      StreamData(
        StreamId(62),
        @protocol.encode_fetch_header({
          request_id: second_request.to_uint64(),
        }),
      ),
    ),
    Ok([]),
  )
  assert_true(
    session.router.inbound_stream_kinds.get(StreamId(62)) is Some(Discarded),
  )
  assert_eq(session.receive(StreamReset(StreamId(62), 1UL)), Ok([]))
  assert_true(session.router.inbound_stream_kinds.get(StreamId(62)) is None)
}

///|
test "object stream discarded markers clear on FIN and reset" {
  let session = tombstone_session_ready(1024UL)
  let header = @protocol.encode_subgroup_header({
    track_alias: 99UL,
    group_id: 0UL,
    subgroup_id_mode: Zero,
    publisher_priority: None,
    end_of_group: false,
    first_object: true,
    has_properties: false,
  })

  ignore(session.receive(InboundStreamStarted(StreamId(70), Unidirectional)))
  assert_eq(
    session.receive(StreamData(StreamId(70), header)),
    Ok([StopReceiving(StreamId(70), 3UL)]),
  )
  assert_true(
    session.router.inbound_stream_kinds.get(StreamId(70)) is Some(Discarded),
  )
  assert_eq(session.receive(InboundStreamFinished(StreamId(70))), Ok([]))
  assert_true(session.router.inbound_stream_kinds.get(StreamId(70)) is None)

  ignore(session.receive(InboundStreamStarted(StreamId(72), Unidirectional)))
  assert_eq(
    session.receive(StreamData(StreamId(72), header)),
    Ok([StopReceiving(StreamId(72), 3UL)]),
  )
  assert_true(
    session.router.inbound_stream_kinds.get(StreamId(72)) is Some(Discarded),
  )
  assert_eq(session.receive(StreamReset(StreamId(72), 1UL)), Ok([]))
  assert_true(session.router.inbound_stream_kinds.get(StreamId(72)) is None)
}
