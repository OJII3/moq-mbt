///|
test "namespace subscription enumerates previously published application namespaces" {
  let publisher = client_session_ready()
  let prefix = test_namespace([b"root"])
  let ns = test_namespace([b"root", b"child"])
  let outside = test_namespace([b"other", b"child"])
  ignore(publisher.publish_application_namespace(ns).unwrap())
  ignore(publisher.take_notices())
  ignore(publisher.publish_application_namespace(ns).unwrap())
  ignore(publisher.take_notices())
  ignore(publisher.publish_application_namespace(outside).unwrap())
  ignore(publisher.take_notices())

  ignore(publisher.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  ignore(publisher.take_notices())
  ignore(
    publisher.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe_namespace({
          request_id: 1UL,
          track_namespace: prefix,
          parameters: [],
        }).unwrap(),
      ),
    ),
  )
  ignore(publisher.take_notices())

  assert_eq(
    publisher
    .accept_namespace_subscription(@session.InboundRequest::new(1UL, 40), [])
    .unwrap(),
    [
      SendChunk(
        StreamId(40),
        @protocol.encode_request_ok_for(
          { parameters: [], properties: b"", },
          Namespace,
        ).unwrap(),
      ),
      SendChunk(
        StreamId(40),
        @protocol.encode_namespace({
          track_namespace: test_namespace([b"child"]),
        }).unwrap(),
      ),
    ],
  )
  assert_eq(publisher.take_notices(), [
    Namespace(
      PeerNamespaceSubscriptionAcceptedNotice(
        @session.InboundRequest::new(1UL, 40),
      ),
    ),
    Namespace(
      PeerNamespaceDiscoveredNotice(@session.InboundRequest::new(1UL, 40), ns),
    ),
  ])
}
