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
