///|
test "resubscribe validation fails before starting any desired request" {
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let filter = @protocol.TrackPropertyFilter({
    set_id: Some(1),
    property_type: Some(0x0eUL),
    ranges: [{ start: 100UL, end: Some(200UL), }],
  })
  let desired : Array[DesiredSubscription] = [
    { track, parameters: [], },
    {
      track: { namespace_fields: [b"demo"], name: b"audio", },
      parameters: [filter],
    },
  ]
  let session = Session::new(
    Client,
    Draft22,
    { options: [], },
    desired_subscriptions=desired,
  ).unwrap()
  session.lifecycle = Ready
  session.peer_max_filter_ranges = 0UL
  assert_eq(session.resubscribe_desired(), Err(InvalidFilter))
  assert_true(session.requests.track_requests.requests.is_empty())
  assert_eq(session.next_request_id, 0UL)
}

///|
test "desired subscription identity is the track, not the parameters" {
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let session = Session::new(Client, Draft22, { options: [], }, desired_subscriptions=[
    { track, parameters: [SubscriberPriority(1)], },
    { track, parameters: [SubscriberPriority(2)], },
  ]).unwrap()
  assert_eq(session.desired_subscriptions(), [
    { track, parameters: [SubscriberPriority(2)], },
  ])
  session.update_desired_subscription_parameters(track, [SubscriberPriority(3)])
  assert_eq(session.desired_subscriptions(), [
    { track, parameters: [SubscriberPriority(3)], },
  ])
  session.forget_desired_subscription(track)
  assert_eq(session.desired_subscriptions(), [])
}
