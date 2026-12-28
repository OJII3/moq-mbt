///|
test "closing a session releases request and buffer state but keeps reconnect intent" {
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let session = Session::new(Client, Draft22, { options: [], }).unwrap()
  ignore(
    session.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=65535),
    ),
  )
  ignore(session.take_notices())
  ignore(session.start())
  ignore(session.take_notices())
  ignore(session.receive(StreamOpened(Control, StreamId(10))))
  ignore(session.take_notices())
  ignore(session.receive(InboundStreamStarted(StreamId(11), Unidirectional)))
  ignore(session.take_notices())
  ignore(session.receive(StreamData(StreamId(11), b"\xaf\x00\x00\x00")))
  ignore(session.take_notices())
  let (request_id, _) = session.subscribe_track(track).unwrap()
  ignore(session.receive(StreamOpened(Request(request_id), StreamId(30))))
  ignore(session.take_notices())
  let subscribe_ok = @protocol.encode_subscribe_ok({
    track_alias: 1UL,
    parameters: [],
    properties: b"",
  }).unwrap()
  ignore(session.receive(StreamData(StreamId(30), subscribe_ok)))
  ignore(session.take_notices())
  ignore(session.receive(InboundStreamStarted(StreamId(40), Unidirectional)))
  ignore(session.take_notices())
  ignore(session.receive(StreamData(StreamId(40), b"\x80")))
  ignore(session.take_notices())
  assert_true(!session.requests.track_requests.requests.is_empty())
  assert_true(!session.requests.track_requests.aliases.is_empty())
  assert_true(!session.router.request_stream_routes.is_empty())
  assert_true(!session.pending_sends.is_empty())
  assert_true(!session.router.inbound_unclassified_buffers.is_empty())
  assert_eq(session.desired_subscriptions.length(), 1)

  assert_eq(session.receive(PeerClosed(0UL)), Ok([]))
  assert_eq(session.take_notices(), [Lifecycle(SessionEndedNotice(Peer(0UL)))])

  assert_eq(session.state(), Closed)
  assert_true(session.requests.track_requests.requests.is_empty())
  assert_true(session.requests.track_requests.aliases.is_empty())
  assert_true(session.router.request_stream_routes.is_empty())
  assert_true(session.pending_sends.is_empty())
  assert_true(session.router.inbound_unclassified_buffers.is_empty())
  assert_true(session.router.inbound_stream_kinds.is_empty())
  assert_true(session.objects.incoming_object_streams.is_empty())
  assert_eq(session.desired_subscriptions.length(), 1)
}
