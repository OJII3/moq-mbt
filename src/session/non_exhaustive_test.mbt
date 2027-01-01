///|
test "SessionNotice keeps a forward-compatible fallback arm" {
  let notice : @session.SessionNotice = Lifecycle(
    SessionEndedNotice(Local(1UL, b"bye")),
  )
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
    Track(_) => "track"
    @session.SessionNotice::.. => "future"
  }
  assert_eq(label, "lifecycle")
}
