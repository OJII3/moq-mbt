///|
test "inbound request tokens reject cross-family and stale operations" {
  let publisher = publisher_announced()
  let track = client_track(b"video")
  let start = @protocol.FetchLocation::{ group: 0UL, object: 0UL, }
  let end = @protocol.FetchLocation::{ group: 1UL, object: 0UL, }

  ignore(publisher.receive(InboundStreamStarted(StreamId(60), Bidirectional)))
  ignore(publisher.take_notices())
  let fetch = fetch_message(1UL, track, start, end)
  assert_eq(
    publisher.receive(
      StreamData(StreamId(60), @protocol.encode_fetch(fetch).unwrap()),
    ),
    Ok([]),
  )
  let fetch_token = match publisher.take_notices() {
    [Fetch(PeerFetchRequestedNotice(token, _, _, _, _))] => token
    _ => fail("expected peer FETCH notice")
  }
  assert_eq(fetch_token.request_id(), RequestId(1UL))
  assert_eq(fetch_token.stream(), StreamId(60))

  ignore(publisher.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  ignore(publisher.take_notices())
  let subscribe = @protocol.SubscribeMessage::{
    request_id: 3UL,
    track,
    parameters: [],
  }
  assert_eq(
    publisher.receive(
      StreamData(StreamId(40), @protocol.encode_subscribe(subscribe).unwrap()),
    ),
    Ok([]),
  )
  let subscribe_token = match publisher.take_notices() {
    [Subscribe(PeerSubscriptionRequestedNotice(token, _, _))] => token
    _ => fail("expected peer SUBSCRIBE notice")
  }
  assert_eq(subscribe_token.request_id(), RequestId(3UL))
  assert_eq(subscribe_token.stream(), StreamId(40))

  assert_eq(publisher.accept_subscription(fetch_token), Err(UnknownStream))
  let error = @protocol.RequestErrorMessage::{
    code: 3UL,
    retry_interval: 0UL,
    reason: b"wrong family",
    redirect: b"",
  }
  assert_eq(publisher.reject_fetch(subscribe_token, error), Err(UnknownRequest))
  assert_eq(
    publisher.reject_fetch(
      @session.InboundRequest::new(RequestId(1UL), StreamId(40)),
      error,
    ),
    Err(UnknownStream),
  )
  assert_eq(
    publisher.accept_subscription(
      @session.InboundRequest::new(RequestId(9UL), StreamId(40)),
    ),
    Err(UnknownRequest),
  )
  assert_eq(
    publisher.accept_subscription(
      @session.InboundRequest::new(RequestId(3UL), StreamId(99)),
    ),
    Err(UnknownStream),
  )
  assert_eq(publisher.take_notices(), [])

  ignore(publisher.accept_subscription(subscribe_token).unwrap())
  assert_eq(publisher.take_notices(), [
    Subscribe(PeerSubscriptionAcceptedNotice(subscribe_token, TrackAlias(1UL))),
  ])
  assert_eq(
    publisher.accept_subscription(subscribe_token),
    Err(UnexpectedMessage),
  )

  assert_eq(
    publisher.reject_fetch(fetch_token, error),
    Ok([SendFin(StreamId(60), @protocol.encode_request_error(error).unwrap())]),
  )
  assert_eq(publisher.take_notices(), [
    Fetch(PeerFetchRejectedNotice(fetch_token, error)),
  ])
  assert_eq(publisher.reject_fetch(fetch_token, error), Err(UnknownRequest))
}

///|
test "inbound update tokens validate against pending updates and stay usable" {
  let publisher = publisher_started()
  let update = @protocol.RequestUpdateMessage::{
    request_id: 3UL,
    parameters: [],
  }
  assert_eq(
    publisher.receive(
      StreamData(StreamId(40), @protocol.encode_request_update(update).unwrap()),
    ),
    Ok([]),
  )
  let update_token = match publisher.take_notices() {
    [Subscribe(PeerSubscriptionUpdateRequestedNotice(token, [], []))] => token
    _ => fail("expected peer REQUEST_UPDATE notice")
  }
  assert_eq(update_token.request_id(), RequestId(1UL))
  assert_eq(update_token.update_id(), RequestId(3UL))
  assert_eq(update_token.stream(), StreamId(40))

  let ok = @protocol.RequestOkMessage::{ parameters: [], properties: b"", }
  assert_eq(
    publisher.accept_subscription_update(
      @session.InboundRequestUpdate::new(
        RequestId(9UL),
        RequestId(3UL),
        StreamId(40),
      ),
      ok,
    ),
    Err(UnknownRequest),
  )
  assert_eq(
    publisher.accept_subscription_update(
      @session.InboundRequestUpdate::new(
        RequestId(1UL),
        RequestId(9UL),
        StreamId(40),
      ),
      ok,
    ),
    Err(RequestUpdatePending),
  )
  assert_eq(
    publisher.accept_subscription_update(
      @session.InboundRequestUpdate::new(
        RequestId(1UL),
        RequestId(3UL),
        StreamId(99),
      ),
      ok,
    ),
    Err(UnknownStream),
  )
  assert_eq(
    publisher.reject_subscription_update(
      @session.InboundRequestUpdate::new(
        RequestId(1UL),
        RequestId(9UL),
        StreamId(40),
      ),
      { code: 1UL, retry_interval: 0UL, reason: b"", redirect: b"", },
    ),
    Err(RequestUpdatePending),
  )
  assert_eq(publisher.take_notices(), [])

  ignore(publisher.accept_subscription_update(update_token, ok).unwrap())
  assert_eq(publisher.take_notices(), [
    Subscribe(PeerSubscriptionUpdateAcceptedNotice(update_token, [])),
  ])
  assert_eq(
    publisher.accept_subscription_update(update_token, ok),
    Err(RequestUpdatePending),
  )
  assert_eq(
    publisher.reject_subscription_update(update_token, {
      code: 1UL,
      retry_interval: 0UL,
      reason: b"",
      redirect: b"",
    }),
    Err(RequestUpdatePending),
  )
}
