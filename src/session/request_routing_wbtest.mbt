///|
test "protocol error disposition is keyed by route owner family" {
  let session = tombstone_session_ready(1024UL)
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let start = @protocol.FetchLocation::{ group: 0UL, object: 0UL, }
  let end = @protocol.FetchLocation::{ group: 1UL, object: 0UL, }

  let (fetch_id, _) = session.fetch_track(track, start, end, []).unwrap()
  ignore(session.receive(StreamOpened(Request(fetch_id), StreamId(20))))
  ignore(session.take_notices())
  assert_true(
    session.request_stream_error_disposition(StreamId(20)) is StopStreamOnly,
  )

  let (status_id, _) = session.track_status(track).unwrap()
  ignore(session.receive(StreamOpened(Request(status_id), StreamId(22))))
  ignore(session.take_notices())
  assert_true(
    session.request_stream_error_disposition(StreamId(22)) is CancelRequest,
  )

  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let (namespace_subscription_id, _) = session
    .subscribe_namespace(prefix)
    .unwrap()
  ignore(
    session.receive(
      StreamOpened(Request(namespace_subscription_id), StreamId(24)),
    ),
  )
  ignore(session.take_notices())
  assert_true(
    session.request_stream_error_disposition(StreamId(24)) is CloseSession,
  )

  let (namespace_publication_id, _) = session
    .publish_namespace(prefix, [])
    .unwrap()
  ignore(
    session.receive(
      StreamOpened(Request(namespace_publication_id), StreamId(26)),
    ),
  )
  ignore(session.take_notices())
  assert_true(
    session.request_stream_error_disposition(StreamId(26)) is CloseSession,
  )

  ignore(session.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  ignore(session.take_notices())
  ignore(
    session.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_publish_namespace({
          request_id: 1UL,
          track_namespace: prefix,
          parameters: [],
        }).unwrap(),
      ),
    ),
  )
  ignore(session.take_notices())
  assert_true(
    session.request_stream_error_disposition(StreamId(40)) is CancelRequest,
  )
  assert_true(
    session.request_stream_error_disposition(StreamId(99)) is StopStreamOnly,
  )
}

///|
test "namespace reset preserves request GOAWAY deadline while track reset clears it" {
  let session = tombstone_session_ready(1024UL)
  ignore(session.receive(Clock(0UL)))
  let prefix = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let (namespace_subscription_id, _) = session
    .subscribe_namespace(prefix)
    .unwrap()
  ignore(
    session.receive(
      StreamOpened(Request(namespace_subscription_id), StreamId(30)),
    ),
  )
  ignore(session.take_notices())
  ignore(
    session.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_request_ok_for(
          { parameters: [], properties: b"", },
          Namespace,
        ).unwrap(),
      ),
    ),
  )
  ignore(session.take_notices())
  let goaway = @protocol.encode_goaway({ uri: b"", timeout_ms: 5UL, }).unwrap()
  assert_eq(session.receive(StreamData(StreamId(30), goaway)), Ok([]))
  ignore(session.take_notices())
  assert_true(
    session.request_routing.request_goaway_deadlines.get(StreamId(30))
    is Some(_),
  )
  ignore(session.receive(StreamReset(StreamId(30), 7UL)))
  ignore(session.take_notices())
  assert_true(
    session.request_routing.request_goaway_deadlines.get(StreamId(30))
    is Some(_),
  )

  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let (track_id, _) = session.subscribe_track(track).unwrap()
  ignore(session.receive(StreamOpened(Request(track_id), StreamId(32))))
  ignore(session.take_notices())
  assert_eq(session.receive(StreamData(StreamId(32), goaway)), Ok([]))
  ignore(session.take_notices())
  assert_true(
    session.request_routing.request_goaway_deadlines.get(StreamId(32))
    is Some(_),
  )
  ignore(session.receive(StreamReset(StreamId(32), 7UL)))
  ignore(session.take_notices())
  assert_true(
    session.request_routing.request_goaway_deadlines.get(StreamId(32)) is None,
  )
}
