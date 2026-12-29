///|
test "abort_fetch aborts an opened peer fill fetch and keeps the subscription" {
  let publisher = fill_test_peer_initial_fill_subscription()
  assert_eq(
    publisher.receive(StreamOpened(FetchData(RequestId(3UL)), StreamId(60))),
    Ok([
      SendChunk(
        StreamId(60),
        @protocol.encode_fetch_header({ request_id: 3UL, }),
      ),
    ]),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.abort_fetch(RequestId(3UL), 7UL),
    Ok([AbortSend(StreamId(60), 7UL)]),
  )
  let update = @protocol.encode_request_update(
    { request_id: 5UL, parameters: fill_test_parameters(), },
    RequestStream,
  ).unwrap()
  assert_eq(publisher.receive(StreamData(StreamId(42), update)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionUpdateRequestedNotice(
        InboundRequestUpdate::new(3UL, 5UL, 42),
        fill_test_parameters(),
        [],
      ),
    ),
  ])
}

///|
test "abort_fetch aborts a peer fill fetch whose data stream opens later" {
  let publisher = fill_test_peer_initial_fill_subscription()
  assert_eq(publisher.abort_fetch(RequestId(3UL), 9UL), Ok([]))
  assert_eq(
    publisher.receive(StreamOpened(FetchData(RequestId(3UL)), StreamId(60))),
    Ok([AbortSend(StreamId(60), 9UL)]),
  )
}

///|
test "abort_fetch resets a standalone peer FETCH without FIN" {
  let server = accepted_peer_fetch_before_data_stream()
  assert_eq(
    server.receive(StreamOpened(FetchData(RequestId(1UL)), StreamId(30))),
    Ok([
      SendChunk(
        StreamId(30),
        @protocol.encode_fetch_header({ request_id: 1UL, }),
      ),
    ]),
  )
  ignore(server.take_notices())
  assert_eq(
    server.abort_fetch(RequestId(1UL), 5UL),
    Ok([
      AbortSend(StreamId(20), 5UL),
      StopReceiving(StreamId(20), 5UL),
      AbortSend(StreamId(30), 5UL),
    ]),
  )
  assert_eq(server.take_notices(), [
    Fetch(PeerFetchCancelledNotice(InboundRequest::new(1UL, 20), 5UL)),
  ])
}

///|
test "abort_fetch rejects unknown and locally initiated requests" {
  let client = client_session_ready()
  let (local_id, _) = client
    .fetch_track(
      client_track(b"archive"),
      { group: 0UL, object: 0UL, },
      { group: 1UL, object: 0UL, },
      [],
    )
    .unwrap()
  assert_eq(client.abort_fetch(local_id, 1UL), Err(UnknownRequest))
  assert_eq(client.abort_fetch(RequestId(99UL), 1UL), Err(UnknownRequest))
  let publisher = publisher_started()
  assert_eq(publisher.abort_fetch(RequestId(1UL), 1UL), Err(UnknownRequest))
}

///|
fn fill_group_order_publisher(
  parameters : Array[@protocol.MessageParameter],
) -> Session raise {
  let publisher = publisher_announced()
  ignore(
    publisher.set_largest_published_location(RequestId(0UL), 1UL, 0UL).unwrap(),
  )
  let actions = accept_peer_filter_subscription(publisher, 3UL, 42, parameters)
  assert_true(
    actions.contains(OpenStream(Unidirectional, FetchData(RequestId(3UL)))),
  )
  ignore(
    publisher
    .receive(StreamOpened(FetchData(RequestId(3UL)), StreamId(60)))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  publisher
}

///|
fn fill_fetch_object(group_id : UInt64) -> @protocol.FetchObject {
  { ..fill_test_object(), group_id, }
}

///|
test "fill fetch inherits GroupOrder from its subscription" {
  let publisher = fill_group_order_publisher([
    GroupOrder(Descending),
    FillParameters([LocationFilter(AbsoluteStart(0UL, 0UL))]),
  ])
  assert_true(
    publisher.send_fetch_object(RequestId(3UL), fill_fetch_object(1UL)) is Ok(_),
  )
  assert_true(
    publisher.send_fetch_object(RequestId(3UL), fill_fetch_object(0UL)) is Ok(_),
  )
}

///|
test "fill fetch encodes ascending when the subscription has no GroupOrder" {
  let publisher = fill_group_order_publisher([
    FillParameters([LocationFilter(AbsoluteStart(0UL, 0UL))]),
  ])
  assert_true(
    publisher.send_fetch_object(RequestId(3UL), fill_fetch_object(1UL)) is Ok(_),
  )
  assert_true(
    publisher.send_fetch_object(RequestId(3UL), fill_fetch_object(0UL))
    is Err(Encoding(_)),
  )
}

///|
test "inner FILL_PARAMETERS GroupOrder overrides the subscription order" {
  let publisher = fill_group_order_publisher([
    GroupOrder(Ascending),
    FillParameters([
      LocationFilter(AbsoluteStart(0UL, 0UL)),
      GroupOrder(Descending),
    ]),
  ])
  assert_true(
    publisher.send_fetch_object(RequestId(3UL), fill_fetch_object(1UL)) is Ok(_),
  )
  assert_true(
    publisher.send_fetch_object(RequestId(3UL), fill_fetch_object(0UL)) is Ok(_),
  )
}

///|
fn peer_fetch_publisher(largest : (UInt64, UInt64)?) -> Session raise {
  let publisher = publisher_announced()
  match largest {
    Some((group_id, object_id)) =>
      ignore(
        publisher
        .set_largest_published_location(RequestId(0UL), group_id, object_id)
        .unwrap(),
      )
    None => ()
  }
  publisher
}

///|
fn peer_fetch_parameters(
  filter : @protocol.LocationFilter,
) -> Array[@protocol.MessageParameter] {
  [LocationFilter(filter)]
}

///|
fn start_peer_fetch_stream(publisher : Session, stream : Int64) -> Unit {
  ignore(
    publisher
    .receive(InboundStreamStarted(StreamId(stream), Bidirectional))
    .unwrap(),
  )
  ignore(publisher.take_notices())
}

///|
fn receive_peer_fetch(
  publisher : Session,
  request_id : UInt64,
  stream : Int64,
  filter : @protocol.LocationFilter,
) -> Array[SessionNotice] raise {
  let fetch = @protocol.FetchMessage::{
    request_id,
    track: publisher_track(),
    parameters: peer_fetch_parameters(filter),
  }
  assert_eq(
    publisher.receive(
      StreamData(StreamId(stream), @protocol.encode_fetch(fetch).unwrap()),
    ),
    Ok([]),
  )
  publisher.take_notices()
}

///|
test "peer FETCH RelativeStart resolves against the largest published location" {
  let publisher = peer_fetch_publisher(Some((2UL, 3UL)))
  start_peer_fetch_stream(publisher, 60)
  let notices = receive_peer_fetch(publisher, 1UL, 60, RelativeStart(1UL))
  assert_eq(notices, [
    Fetch(
      PeerFetchRequestedNotice(
        InboundRequest::new(1UL, 60),
        publisher_track(),
        Resolved({ group: 2UL, object: 0UL, }, { group: 2UL, object: 4UL, }),
        peer_fetch_parameters(RelativeStart(1UL)),
      ),
    ),
  ])
  start_peer_fetch_stream(publisher, 62)
  let notices = receive_peer_fetch(publisher, 3UL, 62, RelativeStart(2UL))
  assert_eq(notices, [
    Fetch(
      PeerFetchRequestedNotice(
        InboundRequest::new(3UL, 62),
        publisher_track(),
        Resolved({ group: 1UL, object: 0UL, }, { group: 2UL, object: 4UL, }),
        peer_fetch_parameters(RelativeStart(2UL)),
      ),
    ),
  ])
}

///|
test "peer FETCH RelativeStart(0) and NextObject reject as invalid ranges" {
  let publisher = peer_fetch_publisher(Some((2UL, 3UL)))
  let error = @protocol.RequestErrorMessage::{
    code: 0x11UL,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  let error_bytes = @protocol.encode_request_error(error).unwrap()
  start_peer_fetch_stream(publisher, 60)
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(60),
        @protocol.encode_fetch({
          request_id: 1UL,
          track: publisher_track(),
          parameters: peer_fetch_parameters(RelativeStart(0UL)),
        }).unwrap(),
      ),
    ),
    Ok([SendFin(StreamId(60), error_bytes)]),
  )
  assert_eq(publisher.take_notices(), [
    Fetch(PeerFetchRejectedNotice(InboundRequest::new(1UL, 60), error)),
  ])
  start_peer_fetch_stream(publisher, 62)
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(62),
        @protocol.encode_fetch({
          request_id: 3UL,
          track: publisher_track(),
          parameters: peer_fetch_parameters(NextObject),
        }).unwrap(),
      ),
    ),
    Ok([SendFin(StreamId(62), error_bytes)]),
  )
  assert_eq(publisher.take_notices(), [
    Fetch(PeerFetchRejectedNotice(InboundRequest::new(3UL, 62), error)),
  ])
}

///|
test "peer FETCH relative filters reject without a largest published location" {
  let publisher = peer_fetch_publisher(None)
  let error = @protocol.RequestErrorMessage::{
    code: 0x11UL,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  let error_bytes = @protocol.encode_request_error(error).unwrap()
  start_peer_fetch_stream(publisher, 60)
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(60),
        @protocol.encode_fetch({
          request_id: 1UL,
          track: publisher_track(),
          parameters: peer_fetch_parameters(RelativeStart(1UL)),
        }).unwrap(),
      ),
    ),
    Ok([SendFin(StreamId(60), error_bytes)]),
  )
  assert_eq(publisher.take_notices(), [
    Fetch(PeerFetchRejectedNotice(InboundRequest::new(1UL, 60), error)),
  ])
  start_peer_fetch_stream(publisher, 62)
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(62),
        @protocol.encode_fetch({
          request_id: 3UL,
          track: publisher_track(),
          parameters: peer_fetch_parameters(NextObject),
        }).unwrap(),
      ),
    ),
    Ok([SendFin(StreamId(62), error_bytes)]),
  )
  assert_eq(publisher.take_notices(), [
    Fetch(PeerFetchRejectedNotice(InboundRequest::new(3UL, 62), error)),
  ])
}

///|
test "peer FETCH relative filters stay open without a local publisher" {
  let client = client_session_ready()
  let track = client_track(b"relay")
  let parameters = peer_fetch_parameters(RelativeStart(1UL))
  ignore(client.receive(InboundStreamStarted(StreamId(60), Bidirectional)))
  ignore(client.take_notices())
  assert_eq(
    client.receive(
      StreamData(
        StreamId(60),
        @protocol.encode_fetch({ request_id: 1UL, track, parameters, }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(client.take_notices(), [
    Fetch(
      PeerFetchRequestedNotice(
        InboundRequest::new(1UL, 60),
        track,
        Unresolved,
        parameters,
      ),
    ),
  ])
  let next_parameters = peer_fetch_parameters(NextObject)
  ignore(client.receive(InboundStreamStarted(StreamId(62), Bidirectional)))
  ignore(client.take_notices())
  assert_eq(
    client.receive(
      StreamData(
        StreamId(62),
        @protocol.encode_fetch({
          request_id: 3UL,
          track,
          parameters: next_parameters,
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(client.take_notices(), [
    Fetch(
      PeerFetchRequestedNotice(
        InboundRequest::new(3UL, 62),
        track,
        Unresolved,
        next_parameters,
      ),
    ),
  ])
}

///|
test "track_request_pending distinguishes pending from accepted or rejected" {
  let client = client_session_ready()
  let (request_id, _) = client
    .subscribe_track(client_track(b"pending"))
    .unwrap()
  assert_true(client.track_request_pending(request_id))
  ignore(client.receive(StreamOpened(Request(request_id), StreamId(20))))
  let response = @protocol.SubscribeOkMessage::{
    track_alias: 1UL,
    parameters: [],
    properties: b"",
  }
  ignore(
    client.receive(
      StreamData(StreamId(20), @protocol.encode_subscribe_ok(response).unwrap()),
    ),
  )
  assert_false(client.track_request_pending(request_id))
  let (rejected_id, _) = client
    .subscribe_track(client_track(b"rejected"))
    .unwrap()
  assert_true(client.track_request_pending(rejected_id))
  ignore(client.receive(StreamOpened(Request(rejected_id), StreamId(22))))
  let error = @protocol.RequestErrorMessage::{
    code: 0x10UL,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  ignore(
    client.receive(
      StreamData(StreamId(22), @protocol.encode_request_error(error).unwrap()),
    ),
  )
  assert_false(client.track_request_pending(rejected_id))
}

///|
test "abort_fetch is a no-op after the fetch data stream sent FIN" {
  let server = accepted_peer_fetch_before_data_stream()
  ignore(server.receive(StreamOpened(FetchData(RequestId(1UL)), StreamId(30))))
  ignore(server.take_notices())
  assert_eq(
    server.finish_fetch(RequestId(1UL)),
    Ok([SendFin(StreamId(30), b"")]),
  )
  assert_eq(server.abort_fetch(RequestId(1UL), 5UL), Ok([]))
  assert_eq(server.take_notices(), [])
}
