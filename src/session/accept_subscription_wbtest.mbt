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
    Ok([SendChunk(StreamId(10), b"\xaf\x00\x00\x00")]),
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
    Err(Encoding(InvalidTrackProperties)),
  )
  let inbound = server.track_requests.inbound_subscriptions.get(stream).unwrap()
  assert_true(inbound.state.is_pending())
  assert_true(inbound.publisher_request_id is None)
  assert_true(server.track_requests.published_subscriptions.get(stream) is None)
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
  let inbound = server.track_requests.inbound_subscriptions.get(stream).unwrap()
  assert_eq(inbound.publisher_request_id, Some(good_publisher))
  assert_true(
    server.track_requests.published_subscriptions.get(stream) is Some(_),
  )
}
