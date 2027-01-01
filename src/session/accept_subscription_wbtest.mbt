///|
fn accept_wbtest_server() -> Session raise {
  let server = Session::new(Server, Draft22, { options: [], }).unwrap()
  server.set_stream_delivery_capability(committed=true, abort_after_fin=true)
  assert_eq(
    server.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=65535),
    ),
    Ok([]),
  )
  assert_eq(server.start(), Ok([OpenStream(Unidirectional, Control)]))
  assert_eq(
    server.receive(StreamOpened(Control, StreamId(10))),
    Ok([SendChunk(StreamId(10), b"\xaf\x00\x00\x02\x08\x10")]),
  )
  assert_eq(
    server.receive(InboundStreamStarted(StreamId(11), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    server.receive(StreamData(StreamId(11), b"\xaf\x00\x00\x00")),
    Ok([]),
  )
  ignore(server.take_notices())
  ignore(server.receive(SendCompleted(StreamId(10), Sent)))
  ignore(server.take_notices())
  server
}

///|
test "accept_subscription leaves state unchanged when SUBSCRIBE_OK encoding fails" {
  let server = accept_wbtest_server()
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let (bad_publisher, _) = server.insert_local_published_track(
    track,
    0UL,
    b"\xff",
    [],
    false,
    false,
  )
  let (good_publisher, good_alias) = server
    .register_published_track(track)
    .unwrap()
  let stream = StreamId(40)
  assert_eq(server.receive(InboundStreamStarted(stream, Bidirectional)), Ok([]))
  assert_eq(
    server.receive(
      StreamData(
        stream,
        @protocol.encode_subscribe({ request_id: 2UL, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(server.take_notices())
  let request = InboundRequest::new(2UL, stream)
  assert_eq(
    server.accept_subscription(request, publisher=Some(bad_publisher)),
    Err(
      Encoding(
        @protocol.EncodeError::at(
          InvalidTrackProperties,
          ObjectPropertiesField,
          0,
        ),
      ),
    ),
  )
  let inbound = server.requests.inbound_subscription(stream).unwrap()
  assert_true(inbound.core.state.is_pending())
  assert_true(inbound.publisher_request_id is None)
  assert_true(server.requests.published_subscription(stream) is None)
  assert_eq(server.take_notices(), [])

  let actions = server
    .accept_subscription(request, publisher=Some(good_publisher))
    .unwrap()
  assert_eq(actions, [
    SendChunk(
      stream,
      @protocol.encode_subscribe_ok({
        track_alias: good_alias.to_uint64(),
        parameters: [],
        properties: b"",
      }).unwrap(),
    ),
  ])
  let inbound = server.requests.inbound_subscription(stream).unwrap()
  assert_eq(inbound.publisher_request_id, Some(good_publisher))
  assert_true(server.requests.published_subscription(stream) is Some(_))
}

///|
test "accept_subscription previews namespace publisher allocation before committing" {
  let server = accept_wbtest_server()
  let namespace_name = @protocol.TrackNamespace::{ fields: [b"demo"], }
  let (namespace_request, _) = server
    .publish_namespace(namespace_name, [])
    .unwrap()
  ignore(server.receive(StreamOpened(Request(namespace_request), StreamId(20))))
  ignore(server.take_notices())
  let accepted = @protocol.encode_request_ok(
    { parameters: [], properties: b"", },
    Namespace,
  ).unwrap()
  ignore(server.receive(StreamData(StreamId(20), accepted)))
  ignore(server.take_notices())
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let stream = StreamId(40)
  ignore(server.receive(InboundStreamStarted(stream, Bidirectional)))
  assert_eq(
    server.receive(
      StreamData(
        stream,
        @protocol.encode_subscribe({ request_id: 2UL, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(server.take_notices())
  let next_request_id = server.next_request_id
  let next_track_alias = server.requests.track_requests.next_track_alias
  let (preview_id, preview_alias) = server.preview_namespace_publisher()
  assert_eq(server.next_request_id, next_request_id)
  assert_eq(server.requests.track_requests.next_track_alias, next_track_alias)
  let actions = server
    .accept_subscription(InboundRequest::new(2UL, stream))
    .unwrap()
  let inbound = server.requests.inbound_subscription(stream).unwrap()
  assert_eq(inbound.publisher_request_id, Some(preview_id))
  let publisher = server.requests.track_request(preview_id).unwrap()
  assert_true(publisher.namespace_publisher)
  assert_eq(publisher.track_alias, Some(preview_alias))
  assert_eq(actions, [
    SendChunk(
      stream,
      @protocol.encode_subscribe_ok({
        track_alias: preview_alias.to_uint64(),
        parameters: [],
        properties: b"",
      }).unwrap(),
    ),
  ])
}
