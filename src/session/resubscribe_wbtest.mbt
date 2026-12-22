///|
test "resubscribe validation fails before starting any desired request" {
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let filter = @protocol.MessageParameter::{
    kind: 0x29UL,
    value: RangeFilter({
      set_id: Some(1),
      property_type: Some(0x0eUL),
      ranges: [{ start: 100UL, end: Some(200UL), }],
    }),
  }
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
  session.ready = true
  session.peer_max_filter_ranges = 0UL
  assert_eq(session.resubscribe_desired(), Err(InvalidFilter))
  assert_true(session.track_requests.requests.is_empty())
  assert_eq(session.next_request_id, 0UL)
}
