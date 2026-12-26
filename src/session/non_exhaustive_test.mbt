///|
test "SessionNotice keeps a forward-compatible fallback arm" {
  let notice : @session.SessionNotice = Lifecycle(
    SessionEndedNotice(Local(1UL, b"bye")),
  )
  // Every existing notice family is matched explicitly; the final `Type::..`
  // arm is what `#non_exhaustive` requires from a downstream package so a new
  // family does not turn into a breaking change.
  let label = match notice {
    Control(_) => "control"
    Publish(_) => "publish"
    Subscribe(_) => "subscribe"
    SubscribeTracks(_) => "subscribe-tracks"
    Fetch(_) => "fetch"
    Namespace(_) => "namespace"
    TrackStatus(_) => "track-status"
    Object(_) => "object"
    Datagram(_) => "datagram"
    Stream(_) => "stream"
    Lifecycle(_) => "lifecycle"
    @session.SessionNotice::.. => "future"
  }
  assert_eq(label, "lifecycle")
}
