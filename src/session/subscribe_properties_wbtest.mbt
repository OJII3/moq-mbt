///|
fn server_session_with_filter_budget() -> Session raise {
  let server = Session::new(Server, Draft22, {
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
      SubgroupDeliveryTimeout(25UL),
    ])
    .unwrap()
  assert_eq(request_id, RequestId(1UL))
  let parameters : Array[@protocol.MessageParameter] = [
    range_filter(0x27, 1, None, [filter_range(10, Some(10))]),
    IncludeProperties(false),
  ]
  let request = InboundRequest::new(2UL, 40)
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
    [IncludeProperties(true)],
  ]
  for parameters in parameter_sets {
    let server = server_session_ready()
    let (_, track_alias) = server
      .register_published_track(track, properties~)
      .unwrap()
    let request = InboundRequest::new(2UL, 40)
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
