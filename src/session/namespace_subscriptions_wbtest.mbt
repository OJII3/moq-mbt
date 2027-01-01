///|
fn test_namespace(fields : Array[Bytes]) -> @protocol.TrackNamespace {
  { fields, }
}

///|
fn has_close_connection(actions : Array[SessionAction]) -> Bool {
  for action in actions {
    match action {
      CloseConnection(3UL, _) => return true
      _ => ()
    }
  }
  false
}

///|
fn has_rejection_send(actions : Array[SessionAction]) -> Bool {
  for action in actions {
    match action {
      SendFin(StreamId(42), _) => return true
      _ => ()
    }
  }
  false
}

///|
fn has_fin_send(actions : Array[SessionAction], stream : Int64) -> Bool {
  for action in actions {
    match action {
      SendFin(StreamId(actual), _) if actual == stream => return true
      _ => ()
    }
  }
  false
}

///|
fn has_namespace_rejection(notices : Array[SessionNotice]) -> Bool {
  for notice in notices {
    match notice {
      Namespace(PeerNamespaceSubscriptionRejectedNotice(token, _)) if token
        .request_id()
        .to_uint64() ==
        3UL &&
        token.stream().to_int64() == 42L => return true
      _ => ()
    }
  }
  false
}

///|
test "SUBSCRIBE_NAMESPACE restores full names, including empty suffixes, then withdraws them" {
  let client = client_session_ready()
  let prefix = test_namespace([b"example"])
  let full = test_namespace([b"example", b"room"])
  let (request_id, opened) = client.subscribe_namespace(prefix).unwrap()
  assert_eq(request_id, RequestId(0UL))
  assert_eq(opened, [OpenStream(Bidirectional, Request(request_id))])
  assert_eq(
    client.receive(StreamOpened(Request(request_id), StreamId(30))),
    Ok([
      SendChunk(
        StreamId(30),
        @protocol.encode_subscribe_namespace({
          request_id: request_id.to_uint64(),
          track_namespace: prefix,
          parameters: [],
        }).unwrap(),
      ),
    ]),
  )
  let ok = @protocol.encode_request_ok(
    { parameters: [], properties: b"", },
    Namespace,
  ).unwrap()
  assert_eq(client.receive(StreamData(StreamId(30), ok)), Ok([]))
  assert_eq(client.take_notices(), [
    Namespace(LocalNamespaceSubscriptionEstablishedNotice(request_id, 30)),
  ])

  assert_eq(
    client.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_namespace({
          track_namespace: test_namespace([b"room"]),
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(client.take_notices(), [
    Namespace(LocalNamespaceDiscoveredNotice(request_id, full)),
  ])

  assert_eq(
    client.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_namespace({
          track_namespace: test_namespace([b"room"]),
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(
    client.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_namespace({ track_namespace: test_namespace([]), }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(client.take_notices(), [
    Namespace(LocalNamespaceDiscoveredNotice(request_id, prefix)),
  ])

  assert_eq(
    client.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_namespace_done({ track_namespace: test_namespace([]), }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(client.take_notices(), [
    Namespace(LocalNamespaceNoLongerAvailableNotice(request_id, prefix)),
  ])

  assert_eq(
    client.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_namespace_done({
          track_namespace: test_namespace([b"room"]),
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(client.take_notices(), [
    Namespace(LocalNamespaceNoLongerAvailableNotice(request_id, full)),
  ])
}

///|
test "namespace subscription rejects DONE before NAMESPACE and closes on FIN with active names" {
  let client = client_session_ready()
  let prefix = test_namespace([b"a"])
  let full = test_namespace([b"a", b"b"])
  let (request_id, _) = client.subscribe_namespace(prefix).unwrap()
  ignore(client.receive(StreamOpened(Request(request_id), StreamId(30))))
  ignore(client.take_notices())
  let ok = @protocol.encode_request_ok(
    { parameters: [], properties: b"", },
    Namespace,
  ).unwrap()
  ignore(client.receive(StreamData(StreamId(30), ok)))
  ignore(client.take_notices())
  let done_first = client
    .receive(
      StreamData(
        StreamId(30),
        @protocol.encode_namespace_done({
          track_namespace: test_namespace([b"b"]),
        }).unwrap(),
      ),
    )
    .unwrap()
  assert_true(has_close_connection(done_first))

  let second = client_session_ready()
  let (second_id, _) = second.subscribe_namespace(prefix).unwrap()
  ignore(second.receive(StreamOpened(Request(second_id), StreamId(31))))
  ignore(second.take_notices())
  ignore(second.receive(StreamData(StreamId(31), ok)))
  ignore(second.take_notices())
  ignore(
    second.receive(
      StreamData(
        StreamId(31),
        @protocol.encode_namespace({ track_namespace: test_namespace([b"b"]), }).unwrap(),
      ),
    ),
  )
  ignore(second.take_notices())
  assert_eq(
    second.receive(InboundStreamFinished(StreamId(31))),
    Ok([SendFin(StreamId(31), b"")]),
  )
  assert_eq(second.take_notices(), [
    Namespace(LocalNamespaceNoLongerAvailableNotice(second_id, full)),
    Namespace(LocalNamespaceSubscriptionEndedNotice(second_id, 31)),
  ])

  let peer_cancel = client_session_ready()
  ignore(peer_cancel.receive(InboundStreamStarted(StreamId(33), Bidirectional)))
  ignore(peer_cancel.take_notices())
  ignore(
    peer_cancel.receive(
      StreamData(
        StreamId(33),
        @protocol.encode_subscribe_namespace({
          request_id: 1UL,
          track_namespace: prefix,
          parameters: [],
        }).unwrap(),
      ),
    ),
  )
  ignore(peer_cancel.take_notices())
  ignore(
    peer_cancel
    .accept_namespace_subscription(InboundRequest::new(1UL, 33), [])
    .unwrap(),
  )
  ignore(peer_cancel.take_notices())
  assert_eq(
    peer_cancel.receive(InboundStreamFinished(StreamId(33))),
    Ok([SendFin(StreamId(33), b"")]),
  )
  assert_eq(peer_cancel.take_notices(), [
    Namespace(
      PeerNamespaceSubscriptionEndedNotice(InboundRequest::new(1UL, 33)),
    ),
  ])

  let canceled = client_session_ready()
  let (cancel_id, _) = canceled.subscribe_namespace(prefix).unwrap()
  ignore(canceled.receive(StreamOpened(Request(cancel_id), StreamId(32))))
  ignore(canceled.take_notices())
  ignore(canceled.receive(StreamData(StreamId(32), ok)))
  ignore(canceled.take_notices())
  ignore(
    canceled.receive(
      StreamData(
        StreamId(32),
        @protocol.encode_namespace({ track_namespace: test_namespace([b"b"]), }).unwrap(),
      ),
    ),
  )
  ignore(canceled.take_notices())
  assert_eq(
    canceled.cancel_request(cancel_id),
    Ok([SendFin(StreamId(32), b""), StopReceiving(StreamId(32), 1UL)]),
  )
  assert_eq(canceled.take_notices(), [
    Namespace(LocalNamespaceNoLongerAvailableNotice(cancel_id, full)),
    Namespace(LocalNamespaceSubscriptionEndedNotice(cancel_id, 32)),
  ])

  assert_eq(canceled.cancel_request(cancel_id), Ok([]))
}

///|
test "peer namespace subscriptions enumerate app names and reject tuple prefix overlap" {
  let publisher = client_session_ready()
  let prefix = test_namespace([b"root"])
  let child = test_namespace([b"root", b"child"])
  ignore(publisher.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  ignore(publisher.take_notices())
  let request = @protocol.NamespaceRequestMessage::{
    request_id: 1UL,
    track_namespace: prefix,
    parameters: [],
  }
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe_namespace(request).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    Namespace(
      PeerNamespaceSubscriptionRequestedNotice(
        InboundRequest::new(1UL, 40),
        prefix,
        [],
      ),
    ),
  ])

  let actions = publisher
    .accept_namespace_subscription(InboundRequest::new(1UL, 40), [child])
    .unwrap()
  assert_eq(actions, [
    SendChunk(
      StreamId(40),
      @protocol.encode_request_ok(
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
  ])
  assert_eq(publisher.take_notices(), [
    Namespace(
      PeerNamespaceSubscriptionAcceptedNotice(InboundRequest::new(1UL, 40)),
    ),
    Namespace(
      PeerNamespaceDiscoveredNotice(InboundRequest::new(1UL, 40), child),
    ),
  ])

  ignore(publisher.receive(InboundStreamStarted(StreamId(42), Bidirectional)))
  ignore(publisher.take_notices())
  let overlapping = @protocol.NamespaceRequestMessage::{
    request_id: 3UL,
    track_namespace: child,
    parameters: [],
  }
  let reject = publisher
    .receive(
      StreamData(
        StreamId(42),
        @protocol.encode_subscribe_namespace(overlapping).unwrap(),
      ),
    )
    .unwrap()
  assert_true(has_rejection_send(reject))
  assert_true(has_namespace_rejection(publisher.take_notices()))
}

///|
test "namespace prefix update switches suffix interpretation at REQUEST_OK in one chunk" {
  let client = client_session_ready()
  let old_prefix = test_namespace([b"old"])
  let new_prefix = test_namespace([b"new"])
  let old_name = test_namespace([b"old", b"before"])
  let new_name = test_namespace([b"new", b"after"])
  let (request_id, _) = client.subscribe_namespace(old_prefix).unwrap()
  ignore(client.receive(StreamOpened(Request(request_id), StreamId(70))))
  ignore(client.take_notices())
  let established = @protocol.encode_request_ok(
    { parameters: [], properties: b"", },
    Namespace,
  ).unwrap()
  ignore(client.receive(StreamData(StreamId(70), established)))
  ignore(client.take_notices())
  let (update_id, update_actions) = client
    .update_namespace_subscription(request_id, new_prefix)
    .unwrap()
  assert_eq(update_id, RequestId(2UL))
  assert_true(update_actions.length() == 1)
  let old_namespace = @protocol.encode_namespace({
    track_namespace: test_namespace([b"before"]),
  }).unwrap()
  let update_ok = @protocol.encode_request_ok(
    { parameters: [], properties: b"", },
    RequestUpdate,
  ).unwrap()
  let new_namespace = @protocol.encode_namespace({
    track_namespace: test_namespace([b"after"]),
  }).unwrap()
  assert_eq(
    client.receive(
      StreamData(StreamId(70), old_namespace + update_ok + new_namespace),
    ),
    Ok([]),
  )
  assert_eq(client.take_notices(), [
    Namespace(LocalNamespaceDiscoveredNotice(request_id, old_name)),
    Namespace(
      LocalNamespaceSubscriptionUpdateAcceptedNotice(request_id, update_id, {
        parameters: [],
        properties: b"",
      }),
    ),
    Namespace(LocalNamespaceNoLongerAvailableNotice(request_id, old_name)),
    Namespace(LocalNamespaceDiscoveredNotice(request_id, new_name)),
  ])
}

///|
test "namespace prefix update response split across chunks uses new prefix afterward" {
  let client = client_session_ready()
  let old_prefix = test_namespace([b"before"])
  let new_prefix = test_namespace([b"after"])
  let (request_id, _) = client.subscribe_namespace(old_prefix).unwrap()
  ignore(client.receive(StreamOpened(Request(request_id), StreamId(71))))
  ignore(client.take_notices())
  ignore(
    client.receive(
      StreamData(
        StreamId(71),
        @protocol.encode_request_ok(
          { parameters: [], properties: b"", },
          Namespace,
        ).unwrap(),
      ),
    ),
  )
  ignore(client.take_notices())
  let (update_id, _) = client
    .update_namespace_subscription(request_id, new_prefix)
    .unwrap()
  let update_ok = @protocol.encode_request_ok(
    { parameters: [], properties: b"", },
    RequestUpdate,
  ).unwrap()
  assert_true(update_ok.length() > 1)
  let split = update_ok.length() / 2
  assert_eq(
    client.receive(StreamData(StreamId(71), update_ok[:split].to_owned())),
    Ok([]),
  )
  assert_eq(
    client.receive(
      StreamData(
        StreamId(71),
        update_ok[split:].to_owned() +
        @protocol.encode_namespace({
          track_namespace: test_namespace([b"child"]),
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(client.take_notices(), [
    Namespace(
      LocalNamespaceSubscriptionUpdateAcceptedNotice(request_id, update_id, {
        parameters: [],
        properties: b"",
      }),
    ),
    Namespace(
      LocalNamespaceDiscoveredNotice(
        request_id,
        test_namespace([b"after", b"child"]),
      ),
    ),
  ])
}

///|
test "peer namespace prefix update is accepted and re-enumerates under new prefix" {
  let publisher = client_session_ready()
  let old_prefix = test_namespace([b"old"])
  let new_prefix = test_namespace([b"new"])
  let current = test_namespace([b"new", b"room"])
  ignore(publisher.publish_application_namespace(current).unwrap())
  ignore(publisher.take_notices())
  ignore(publisher.receive(InboundStreamStarted(StreamId(72), Bidirectional)))
  ignore(publisher.take_notices())
  ignore(
    publisher.receive(
      StreamData(
        StreamId(72),
        @protocol.encode_subscribe_namespace({
          request_id: 1UL,
          track_namespace: old_prefix,
          parameters: [],
        }).unwrap(),
      ),
    ),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .accept_namespace_subscription(InboundRequest::new(1UL, 72), [])
    .unwrap(),
  )
  ignore(publisher.take_notices())
  let update_id = 3UL
  let update = @protocol.encode_request_update(
    { request_id: update_id, parameters: [TrackNamespacePrefix(new_prefix)], },
    RequestStream,
  ).unwrap()
  assert_eq(publisher.receive(StreamData(StreamId(72), update)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Namespace(
      PeerNamespaceSubscriptionUpdateRequestedNotice(
        InboundRequestUpdate::new(1UL, update_id, 72),
        new_prefix,
        [TrackNamespacePrefix(new_prefix)],
      ),
    ),
  ])

  assert_eq(
    publisher.accept_namespace_subscription_update(
      InboundRequestUpdate::new(1UL, update_id, 72),
      { parameters: [], properties: b"", },
    ),
    Ok([
      SendChunk(
        StreamId(72),
        @protocol.encode_request_ok(
          { parameters: [], properties: b"", },
          RequestUpdate,
        ).unwrap(),
      ),
      SendChunk(
        StreamId(72),
        @protocol.encode_namespace({
          track_namespace: test_namespace([b"room"]),
        }).unwrap(),
      ),
    ]),
  )
  assert_eq(publisher.take_notices(), [
    Namespace(
      PeerNamespaceSubscriptionUpdateAcceptedNotice(
        InboundRequestUpdate::new(1UL, update_id, 72),
        { parameters: [], properties: b"", },
      ),
    ),
    Namespace(
      PeerNamespaceDiscoveredNotice(InboundRequest::new(1UL, 72), current),
    ),
  ])
}

///|
test "namespace prefix updates reject overlap and rejection leaves other subscriptions active" {
  let client = client_session_ready()
  let (first_id, _) = client
    .subscribe_namespace(test_namespace([b"first"]))
    .unwrap()
  let (second_id, _) = client
    .subscribe_namespace(test_namespace([b"root", b"child"]))
    .unwrap()
  ignore(client.receive(StreamOpened(Request(first_id), StreamId(73))))
  ignore(client.take_notices())
  ignore(client.receive(StreamOpened(Request(second_id), StreamId(74))))
  ignore(client.take_notices())
  let established = @protocol.encode_request_ok(
    { parameters: [], properties: b"", },
    Namespace,
  ).unwrap()
  ignore(client.receive(StreamData(StreamId(73), established)))
  ignore(client.take_notices())
  ignore(client.receive(StreamData(StreamId(74), established)))
  ignore(client.take_notices())
  assert_eq(
    client.update_namespace_subscription(first_id, test_namespace([b"root"])),
    Err(PrefixOverlap),
  )
  assert_eq(
    client.update_namespace_subscription(
      first_id,
      test_namespace([b"root", b"child", b"x"]),
    ),
    Err(PrefixOverlap),
  )

  let publisher = client_session_ready()
  let old_prefix = test_namespace([b"old"])
  let active_name = test_namespace([b"old", b"room"])
  ignore(publisher.receive(InboundStreamStarted(StreamId(75), Bidirectional)))
  ignore(publisher.take_notices())
  ignore(publisher.receive(InboundStreamStarted(StreamId(76), Bidirectional)))
  ignore(publisher.take_notices())
  ignore(
    publisher.receive(
      StreamData(
        StreamId(75),
        @protocol.encode_subscribe_namespace({
          request_id: 1UL,
          track_namespace: old_prefix,
          parameters: [],
        }).unwrap(),
      ),
    ),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher.receive(
      StreamData(
        StreamId(76),
        @protocol.encode_subscribe_namespace({
          request_id: 3UL,
          track_namespace: test_namespace([b"independent"]),
          parameters: [],
        }).unwrap(),
      ),
    ),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .accept_namespace_subscription(InboundRequest::new(1UL, 75), [active_name])
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .accept_namespace_subscription(InboundRequest::new(3UL, 76), [])
    .unwrap(),
  )
  ignore(publisher.take_notices())
  let update_id = 5UL
  ignore(
    publisher.receive(
      StreamData(
        StreamId(75),
        @protocol.encode_request_update(
          {
            request_id: update_id,
            parameters: [TrackNamespacePrefix(test_namespace([b"new"]))],
          },
          RequestStream,
        ).unwrap(),
      ),
    ),
  )
  ignore(publisher.take_notices())
  let error = @protocol.RequestErrorMessage::{
    code: 0x30UL,
    retry_interval: 0UL,
    reason: b"overlap",
    redirect: b"",
  }
  let rejected = publisher
    .reject_namespace_subscription_update(
      InboundRequestUpdate::new(1UL, update_id, 75),
      error,
    )
    .unwrap()
  assert_true(
    rejected.contains(
      SendFin(StreamId(75), @protocol.encode_request_error(error).unwrap()),
    ),
  )
  assert_true(rejected.contains(StopReceiving(StreamId(75), 1UL)))
  let notices = publisher.take_notices()
  assert_true(
    notices.contains(
      Namespace(
        PeerNamespaceNoLongerAvailableNotice(
          InboundRequest::new(1UL, 75),
          active_name,
        ),
      ),
    ),
  )
  assert_true(
    notices.contains(
      Namespace(
        PeerNamespaceSubscriptionUpdateRejectedNotice(
          InboundRequestUpdate::new(1UL, update_id, 75),
          error,
        ),
      ),
    ),
  )
  assert_true(
    notices.contains(
      Namespace(
        PeerNamespaceSubscriptionEndedNotice(InboundRequest::new(1UL, 75)),
      ),
    ),
  )
  assert_true(
    publisher
    .publish_application_namespace(test_namespace([b"independent", b"next"]))
    .unwrap()
    .contains(
      SendChunk(
        StreamId(76),
        @protocol.encode_namespace({
          track_namespace: test_namespace([b"next"]),
        }).unwrap(),
      ),
    ),
  )
}

///|
test "canceling namespace discovery leaves an independent track subscription active" {
  let client = client_session_ready()
  let prefix = test_namespace([b"room"])
  let (namespace_id, _) = client.subscribe_namespace(prefix).unwrap()
  let track = @protocol.TrackName::{
    namespace_fields: [b"independent"],
    name: b"live",
  }
  let (track_id, _) = client.subscribe_track(track).unwrap()
  ignore(client.receive(StreamOpened(Request(namespace_id), StreamId(30))))
  ignore(client.take_notices())
  ignore(client.receive(StreamOpened(Request(track_id), StreamId(32))))
  ignore(client.take_notices())
  ignore(
    client.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_request_ok(
          { parameters: [], properties: b"", },
          Namespace,
        ).unwrap(),
      ),
    ),
  )
  ignore(client.take_notices())
  ignore(
    client.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_namespace({ track_namespace: test_namespace([]), }).unwrap(),
      ),
    ),
  )
  ignore(client.take_notices())
  ignore(
    client.receive(
      StreamData(
        StreamId(32),
        @protocol.encode_subscribe_ok({
          track_alias: 10UL,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
  )
  ignore(client.take_notices())
  ignore(client.cancel_request(namespace_id).unwrap())
  assert_true(
    client
    .take_notices()
    .contains(
      Namespace(LocalNamespaceSubscriptionEndedNotice(namespace_id, 30)),
    ),
  )
  let header = client_subgroup_header(10UL, 0UL)
  let frame = client_object(0UL, b"still-live")
  ignore(client.receive(InboundStreamStarted(StreamId(60), Unidirectional)))
  ignore(client.take_notices())
  ignore(
    client.receive(
      StreamData(StreamId(60), @protocol.encode_subgroup_header(header)),
    ),
  )
  ignore(client.take_notices())
  assert_eq(
    client.receive(
      StreamData(
        StreamId(60),
        @protocol.encode_subgroup_frame(header, None, frame).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(client.take_notices(), [
    Object(ObjectReceivedNotice(track_id, 60, track, header, [frame])),
  ])
}

///|
test "canceling a namespace subscription during prefix update ignores a late response" {
  let client = client_session_ready()
  let (request_id, _) = client
    .subscribe_namespace(test_namespace([b"old"]))
    .unwrap()
  ignore(client.receive(StreamOpened(Request(request_id), StreamId(77))))
  ignore(client.take_notices())
  ignore(
    client.receive(
      StreamData(
        StreamId(77),
        @protocol.encode_request_ok(
          { parameters: [], properties: b"", },
          Namespace,
        ).unwrap(),
      ),
    ),
  )
  ignore(client.take_notices())
  ignore(
    client
    .update_namespace_subscription(request_id, test_namespace([b"new"]))
    .unwrap(),
  )
  ignore(client.take_notices())
  assert_true(client.cancel_request(request_id) is Ok(_))
  assert_eq(
    client.receive(
      StreamData(
        StreamId(77),
        @protocol.encode_request_ok(
          { parameters: [], properties: b"", },
          RequestUpdate,
        ).unwrap(),
      ),
    ),
    Ok([]),
  )
}

///|
test "rejected namespace prefix update terminates only its request" {
  let client = client_session_ready()
  let old_prefix = test_namespace([b"old"])
  let active_name = test_namespace([b"old", b"room"])
  let (request_id, _) = client.subscribe_namespace(old_prefix).unwrap()
  ignore(client.receive(StreamOpened(Request(request_id), StreamId(78))))
  ignore(client.take_notices())
  ignore(
    client.receive(
      StreamData(
        StreamId(78),
        @protocol.encode_request_ok(
          { parameters: [], properties: b"", },
          Namespace,
        ).unwrap(),
      ),
    ),
  )
  ignore(client.take_notices())
  ignore(
    client.receive(
      StreamData(
        StreamId(78),
        @protocol.encode_namespace({
          track_namespace: test_namespace([b"room"]),
        }).unwrap(),
      ),
    ),
  )
  ignore(client.take_notices())
  let (update_id, _) = client
    .update_namespace_subscription(request_id, test_namespace([b"new"]))
    .unwrap()
  let error = @protocol.RequestErrorMessage::{
    code: 0x30UL,
    retry_interval: 0UL,
    reason: b"overlap",
    redirect: b"",
  }
  let actions = client
    .receive(
      StreamData(StreamId(78), @protocol.encode_request_error(error).unwrap()),
    )
    .unwrap()
  let notices = client.take_notices()
  assert_true(
    notices.contains(
      Namespace(LocalNamespaceNoLongerAvailableNotice(request_id, active_name)),
    ),
  )
  assert_true(
    notices.contains(
      Namespace(LocalNamespaceSubscriptionEndedNotice(request_id, 78)),
    ),
  )
  assert_true(
    notices.contains(
      Namespace(
        LocalNamespaceSubscriptionUpdateRejectedNotice(
          request_id, update_id, error,
        ),
      ),
    ),
  )
  assert_true(actions.contains(AbortSend(StreamId(78), 1UL)))
  assert_true(actions.contains(StopReceiving(StreamId(78), 1UL)))
  assert_eq(
    client.update_namespace_subscription(request_id, test_namespace([b"later"])),
    Err(SubscriptionNotAccepted),
  )
}

///|
test "namespace prefix matching treats sibling tuple branches as disjoint" {
  let publisher = client_session_ready()
  let left = test_namespace([b"root", b"left"])
  let right = test_namespace([b"root", b"right"])
  ignore(publisher.receive(InboundStreamStarted(StreamId(50), Bidirectional)))
  ignore(publisher.take_notices())
  ignore(
    publisher.receive(
      StreamData(
        StreamId(50),
        @protocol.encode_subscribe_namespace({
          request_id: 1UL,
          track_namespace: left,
          parameters: [],
        }).unwrap(),
      ),
    ),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .accept_namespace_subscription(InboundRequest::new(1UL, 50), [])
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(publisher.receive(InboundStreamStarted(StreamId(52), Bidirectional)))
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(52),
        @protocol.encode_subscribe_namespace({
          request_id: 3UL,
          track_namespace: right,
          parameters: [],
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    Namespace(
      PeerNamespaceSubscriptionRequestedNotice(
        InboundRequest::new(3UL, 52),
        right,
        [],
      ),
    ),
  ])

  ignore(publisher.receive(InboundStreamStarted(StreamId(54), Bidirectional)))
  ignore(publisher.take_notices())
  let same_prefix = publisher
    .receive(
      StreamData(
        StreamId(54),
        @protocol.encode_subscribe_namespace({
          request_id: 5UL,
          track_namespace: left,
          parameters: [],
        }).unwrap(),
      ),
    )
    .unwrap()
  assert_true(has_fin_send(same_prefix, 54))
  ignore(publisher.receive(InboundStreamStarted(StreamId(56), Bidirectional)))
  ignore(publisher.take_notices())
  let ancestor = publisher
    .receive(
      StreamData(
        StreamId(56),
        @protocol.encode_subscribe_namespace({
          request_id: 7UL,
          track_namespace: test_namespace([b"root"]),
          parameters: [],
        }).unwrap(),
      ),
    )
    .unwrap()
  assert_true(has_fin_send(ancestor, 56))
}

///|
test "accepted local namespace publications are enumerated and withdrawn to peer subscriptions" {
  let publisher = client_session_ready()
  let full = test_namespace([b"catalog", b"series"])
  let (publish_id, _) = publisher.publish_namespace(full, []).unwrap()
  ignore(publisher.receive(StreamOpened(Request(publish_id), StreamId(30))))
  ignore(publisher.take_notices())
  let ok = @protocol.encode_request_ok(
    { parameters: [], properties: b"", },
    Namespace,
  ).unwrap()
  ignore(publisher.receive(StreamData(StreamId(30), ok)))
  ignore(publisher.take_notices())

  ignore(publisher.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  ignore(publisher.take_notices())
  ignore(
    publisher.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe_namespace({
          request_id: 1UL,
          track_namespace: test_namespace([b"catalog"]),
          parameters: [],
        }).unwrap(),
      ),
    ),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher
    .accept_namespace_subscription(InboundRequest::new(1UL, 40), [])
    .unwrap(),
    [
      SendChunk(StreamId(40), ok),
      SendChunk(
        StreamId(40),
        @protocol.encode_namespace({
          track_namespace: test_namespace([b"series"]),
        }).unwrap(),
      ),
    ],
  )
  assert_eq(publisher.take_notices(), [
    Namespace(
      PeerNamespaceSubscriptionAcceptedNotice(InboundRequest::new(1UL, 40)),
    ),
    Namespace(PeerNamespaceDiscoveredNotice(InboundRequest::new(1UL, 40), full)),
  ])

  assert_eq(
    publisher.cancel_request(publish_id),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_namespace_done({
          track_namespace: test_namespace([b"series"]),
        }).unwrap(),
      ),
      AbortSend(StreamId(30), 1UL),
      StopReceiving(StreamId(30), 1UL),
    ]),
  )
  assert_eq(publisher.take_notices(), [
    Namespace(
      PeerNamespaceNoLongerAvailableNotice(InboundRequest::new(1UL, 40), full),
    ),
    Namespace(LocalNamespaceWithdrawnNotice(publish_id, 30)),
  ])
}

///|
test "empty namespace prefix overlaps every active namespace subscription" {
  let publisher = client_session_ready()
  ignore(publisher.receive(InboundStreamStarted(StreamId(60), Bidirectional)))
  ignore(publisher.take_notices())
  ignore(
    publisher.receive(
      StreamData(
        StreamId(60),
        @protocol.encode_subscribe_namespace({
          request_id: 1UL,
          track_namespace: test_namespace([]),
          parameters: [],
        }).unwrap(),
      ),
    ),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .accept_namespace_subscription(InboundRequest::new(1UL, 60), [])
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(publisher.receive(InboundStreamStarted(StreamId(62), Bidirectional)))
  ignore(publisher.take_notices())
  let overlap = publisher
    .receive(
      StreamData(
        StreamId(62),
        @protocol.encode_subscribe_namespace({
          request_id: 3UL,
          track_namespace: test_namespace([b"any"]),
          parameters: [],
        }).unwrap(),
      ),
    )
    .unwrap()
  assert_true(has_fin_send(overlap, 62))
}

///|
test "namespace subscription caps active namespaces" {
  let client = client_session_ready(config={
    ..SessionConfig::default(),
    max_active_namespaces: 1UL,
  })
  let prefix = test_namespace([b"example"])
  let (request_id, _) = client.subscribe_namespace(prefix).unwrap()
  ignore(client.receive(StreamOpened(Request(request_id), StreamId(30))))
  ignore(client.take_notices())
  let ok = @protocol.encode_request_ok(
    { parameters: [], properties: b"", },
    Namespace,
  ).unwrap()
  ignore(client.receive(StreamData(StreamId(30), ok)))
  ignore(client.take_notices())
  assert_eq(
    client.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_namespace({ track_namespace: test_namespace([b"a"]), }).unwrap(),
      ),
    ),
    Ok([]),
  )
  ignore(client.take_notices())
  assert_eq(
    client.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_namespace({ track_namespace: test_namespace([b"b"]), }).unwrap(),
      ),
    ),
    Ok([CloseConnection(3UL, b"")]),
  )
  assert_eq(client.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(3UL, b""))),
  ])
}

///|
test "pending namespace subscription updates beyond MAX_REQUEST_UPDATES close the session" {
  let publisher = client_session_ready(config={
    ..SessionConfig::default(),
    max_request_updates: 1UL,
  })
  let old_prefix = test_namespace([b"old"])
  ignore(publisher.receive(InboundStreamStarted(StreamId(72), Bidirectional)))
  ignore(publisher.take_notices())
  ignore(
    publisher.receive(
      StreamData(
        StreamId(72),
        @protocol.encode_subscribe_namespace({
          request_id: 1UL,
          track_namespace: old_prefix,
          parameters: [],
        }).unwrap(),
      ),
    ),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .accept_namespace_subscription(InboundRequest::new(1UL, 72), [])
    .unwrap(),
  )
  ignore(publisher.take_notices())
  let first = @protocol.encode_request_update(
    { request_id: 3UL, parameters: [TrackNamespacePrefix(old_prefix)], },
    RequestStream,
  ).unwrap()
  let second = @protocol.encode_request_update(
    { request_id: 5UL, parameters: [TrackNamespacePrefix(old_prefix)], },
    RequestStream,
  ).unwrap()
  assert_eq(publisher.receive(StreamData(StreamId(72), first)), Ok([]))
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(StreamData(StreamId(72), second)),
    Ok([CloseConnection(0x1BUL, b"")]),
  )
  let notices = publisher.take_notices()
  assert_eq(notices, [Lifecycle(SessionEndedNotice(Local(0x1BUL, b"")))])
  assert_eq(publisher.state(), Closed)
}

///|
test "timed request GOAWAY on a namespace subscription requires an initialized clock" {
  let client = client_session_ready()
  let prefix = test_namespace([b"example"])
  let (request_id, _) = client.subscribe_namespace(prefix).unwrap()
  ignore(client.receive(StreamOpened(Request(request_id), StreamId(30))))
  ignore(client.take_notices())
  let ok = @protocol.encode_request_ok(
    { parameters: [], properties: b"", },
    Namespace,
  ).unwrap()
  ignore(client.receive(StreamData(StreamId(30), ok)))
  ignore(client.take_notices())
  let goaway = @protocol.encode_goaway({ uri: b"", timeout_ms: 5UL, }).unwrap()
  assert_eq(
    client.receive(StreamData(StreamId(30), goaway)),
    Err(ClockNotInitialized),
  )
  assert_eq(client.take_notices(), [])
  assert_eq(client.next_deadline_ms(), None)
  ignore(client.receive(Clock(100UL)))
  assert_eq(client.receive(StreamData(StreamId(30), b"")), Ok([]))
  assert_eq(client.take_notices(), [
    Lifecycle(RequestGoAwayReceivedNotice(request_id, 30, b"", 5UL)),
  ])
  assert_eq(client.next_deadline_ms(), Some(105UL))
}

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
    .accept_namespace_subscription(InboundRequest::new(1UL, 40), [])
    .unwrap(),
    [
      SendChunk(
        StreamId(40),
        @protocol.encode_request_ok(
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
      PeerNamespaceSubscriptionAcceptedNotice(InboundRequest::new(1UL, 40)),
    ),
    Namespace(PeerNamespaceDiscoveredNotice(InboundRequest::new(1UL, 40), ns)),
  ])
}

///|
test "request GOAWAY migrates a pending SUBSCRIBE_NAMESPACE request" {
  let client = client_session_ready()
  let prefix = test_namespace([b"example"])
  let (request_id, _) = client.subscribe_namespace(prefix).unwrap()
  ignore(
    client.receive(StreamOpened(Request(request_id), StreamId(30))).unwrap(),
  )
  ignore(client.take_notices())
  let goaway = @protocol.encode_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap()
  assert_eq(client.receive(StreamData(StreamId(30), goaway)), Ok([]))
  assert_eq(client.take_notices(), [
    Lifecycle(RequestGoAwayReceivedNotice(request_id, StreamId(30), b"", 0UL)),
  ])
  assert_eq(client.state(), Active)
}
