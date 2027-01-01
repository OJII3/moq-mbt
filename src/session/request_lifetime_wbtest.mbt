///|
fn assert_request_lifetime_actions(
  actual : @moq_lifecycle.RequestLifetimeActions,
  expected : (Bool, Bool, Bool),
) -> Unit raise {
  assert_eq(actual.abort_send, expected.0)
  assert_eq(actual.stop_receiving, expected.1)
  assert_eq(actual.notify_end, expected.2)
}

///|
test "request lifetime applies crossed terminal events once" {
  let none = (false, false, false)
  let cancel = (true, true, true)
  let reset = (true, false, true)
  let stop = (false, true, true)
  let peer_stop = (true, true, true)
  let notify_only = (false, false, true)
  let cases : Array[
    (Array[@moq_lifecycle.RequestLifetimeEvent], Array[(Bool, Bool, Bool)]),
  ] = [
    (
      [Cancel(1UL), PeerReset(1UL), PeerStop(1UL), PeerFin],
      [cancel, none, none, none],
    ),
    (
      [PeerReset(2UL), PeerStop(2UL), PeerStop(2UL), PeerFin],
      [reset, none, none, none],
    ),
    (
      [PeerStop(3UL), PeerReset(3UL), PeerFin, Cancel(3UL)],
      [peer_stop, none, none, none],
    ),
    (
      [PeerFin, Cancel(4UL), PeerReset(4UL), PeerStop(4UL)],
      [none, reset, none, none],
    ),
    ([LocalFin, Cancel(5UL), PeerReset(5UL)], [none, stop, none]),
    ([PeerFin, PeerStop(6UL)], [none, reset]),
    ([LocalFin, PeerStop(7UL)], [none, stop]),
    ([LocalFin, PeerFin, Cancel(8UL)], [none, none, notify_only]),
  ]
  for (events, expected) in cases {
    let mut lifetime = @moq_lifecycle.RequestLifetime::new()
    for index in 0..<events.length() {
      let update = lifetime.transition(events[index], true)
      lifetime = update.state
      assert_request_lifetime_actions(update.actions, expected[index])
    }
  }
}

///|
test "request lifetime defers transport actions until a canceled stream opens" {
  let mut lifetime = @moq_lifecycle.RequestLifetime::new()
  let first = lifetime.transition(Cancel(1UL), false)
  lifetime = first.state
  assert_request_lifetime_actions(first.actions, (false, false, false))
  let second = lifetime.transition(Cancel(1UL), true)
  lifetime = second.state
  assert_request_lifetime_actions(second.actions, (true, true, true))
  let third = lifetime.transition(Cancel(1UL), true)
  lifetime = third.state
  assert_request_lifetime_actions(third.actions, (false, false, false))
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
