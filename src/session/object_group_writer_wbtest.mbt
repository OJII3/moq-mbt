///|
fn writer_group_open(
  publisher : Session,
  group_id : UInt64,
) -> (ObjectGroupWriter, ObjectStreamToken) raise {
  let (group, actions) = publisher
    .open_object_group(StreamId(40), group_id)
    .unwrap()
  let token = match actions {
    [OpenStream(Unidirectional, Object(token))] => token
    _ => fail("expected one object stream open")
  }
  assert_eq(group.token(), token)
  (group, token)
}

///|
fn writer_object_ids(
  actions : Array[SessionAction],
) -> (UInt64, Array[UInt64]) raise {
  let mut decoder : @protocol.SubgroupDecoder? = None
  let mut group_id = 0UL
  let ids : Array[UInt64] = []
  for action in actions {
    match action {
      SendChunk(StreamId(_), bytes) if !bytes.is_empty() =>
        match decoder {
          None =>
            match @protocol.decode_subgroup_header(bytes) {
              Complete(header, consumed) => {
                group_id = header.group_id
                let value = @protocol.SubgroupDecoder::new(header)
                decoder = Some(value)
                let mut remaining = bytes[consumed:].to_owned()
                while !remaining.is_empty() {
                  match value.decode_next(remaining) {
                    Complete(frame, used) => {
                      ids.push(frame.object_id)
                      remaining = remaining[used:].to_owned()
                    }
                    _ => fail("expected a complete queued Object")
                  }
                }
              }
              _ => fail("expected a subgroup header")
            }
          Some(value) => {
            let mut remaining = bytes
            while !remaining.is_empty() {
              match value.decode_next(remaining) {
                Complete(frame, used) => {
                  ids.push(frame.object_id)
                  remaining = remaining[used:].to_owned()
                }
                _ => fail("expected a complete Object")
              }
            }
          }
        }
      _ => ()
    }
  }
  (group_id, ids)
}

///|
test "object group writer rejects Objects before the stream opens" {
  let publisher = publisher_started()
  let (group, token) = writer_group_open(publisher, 0UL)
  assert_eq(group.send(b"one"), Err(ObjectStreamNotReady))
  assert_eq(group.send(b"two"), Err(ObjectStreamNotReady))
  assert_eq(group.finish(), Ok([]))
  let actions = publisher
    .receive(StreamOpened(Object(token), StreamId(50)))
    .unwrap()
  assert_eq(actions.length(), 2)
  assert_true(actions[1] is SendFin(StreamId(50), b""))
}

///|
test "object group writer sends immediately after the stream opens" {
  let publisher = publisher_started()
  let (group, token) = writer_group_open(publisher, 4UL)
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50))))
  ignore(publisher.take_notices())
  match group.send(b"payload") {
    Ok([SendChunk(StreamId(50), bytes)]) => {
      assert_true(!bytes.is_empty())
      assert_true(group.send(b"next") is Ok(_))
    }
    _ => fail("expected an immediate Object send")
  }
}

///|
test "object group writer rejects an out-of-order object id" {
  let publisher = publisher_started()
  let (group, _token) = writer_group_open(publisher, 0UL)
  assert_eq(
    group.send_frame({
      object_id: 3UL,
      status: Normal,
      properties: b"",
      payload: b"skip",
    }),
    Err(Track(ObjectIdNotIncreasing)),
  )
}

///|
test "object group writer rotates to the next group" {
  let publisher = publisher_started()
  let (group, token) = writer_group_open(publisher, 7UL)
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50))))
  ignore(publisher.take_notices())
  ignore(group.send(b"first"))
  let rotate = group.rotate().unwrap()
  let next_token = match rotate {
    [SendFin(StreamId(50), _), OpenStream(Unidirectional, Object(token))] =>
      token
    _ => fail("expected FIN and the next OpenStream")
  }
  assert_eq(group.token(), next_token)
  assert_eq(group.send(b"second"), Err(ObjectStreamNotReady))
  let opened = publisher
    .receive(StreamOpened(Object(next_token), StreamId(52)))
    .unwrap()
  let actions = opened + group.send(b"second").unwrap()
  let (group_id, ids) = writer_object_ids(actions)
  assert_eq(group_id, 8UL)
  assert_eq(ids, [0UL])
}

///|
test "object group writer aborts a pending stream on open" {
  let publisher = publisher_started()
  let (group, token) = writer_group_open(publisher, 0UL)
  assert_eq(group.send(b"queued"), Err(ObjectStreamNotReady))
  assert_eq(group.abort(5UL), Ok([]))
  assert_true(publisher.objects.group_states.is_empty())
  assert_eq(
    publisher.receive(StreamOpened(Object(token), StreamId(50))),
    Ok([AbortSend(StreamId(50), 5UL)]),
  )
}

///|
test "object group writer aborts an open stream without FIN" {
  let publisher = publisher_started()
  let (group, token) = writer_group_open(publisher, 0UL)
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50))))
  ignore(publisher.take_notices())
  ignore(group.send(b"payload"))
  assert_eq(group.abort(6UL), Ok([AbortSend(StreamId(50), 6UL)]))
  assert_true(publisher.objects.group_states.is_empty())
  assert_eq(publisher.take_notices(), [
    Stream(StreamSendFinishedNotice(50, Reset)),
  ])

  assert_eq(group.send(b"late"), Err(ObjectStreamNotReady))
}

///|
fn accept_datagram_subscription(
  publisher : Session,
  request_id : UInt64,
  stream : Int64,
  track : @protocol.TrackName,
  track_alias : UInt64,
  publisher_request_id : RequestId,
  response_parameters~ : Array[@protocol.MessageParameter] = [],
) -> Unit raise {
  assert_eq(
    publisher.receive(InboundStreamStarted(StreamId(stream), Bidirectional)),
    Ok([]),
  )
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(stream),
        @protocol.encode_subscribe({ request_id, track, parameters: [], }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionRequestedNotice(
        InboundRequest::new(request_id, stream),
        track,
        [],
      ),
    ),
  ])
  assert_eq(
    publisher.accept_subscription(
      InboundRequest::new(request_id, stream),
      publisher=Some(publisher_request_id),
    ),
    Ok([
      SendChunk(
        StreamId(stream),
        @protocol.encode_subscribe_ok({
          track_alias,
          parameters: response_parameters,
          properties: b"",
        }).unwrap(),
      ),
    ]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionAcceptedNotice(
        InboundRequest::new(request_id, stream),
        track_alias,
      ),
    ),
  ])
}

///|
test "send_object_datagram_for_track fans out across duplicate local publications" {
  let publisher = client_session_ready()
  let track = publisher_track()
  let pub_a = cancellation_publish_track(publisher, track, 1UL, 20)
  let pub_b = cancellation_publish_track(publisher, track, 2UL, 22)
  accept_datagram_subscription(publisher, 1UL, 40, track, 1UL, RequestId(pub_a))
  accept_datagram_subscription(publisher, 3UL, 42, track, 2UL, RequestId(pub_b))
  let (tokens, actions) = publisher
    .send_object_datagram_for_track(
      track,
      update_datagram(0UL, 0UL, b"payload"),
    )
    .unwrap()
  assert_eq(tokens.length(), 2)
  let aliases : Array[UInt64] = []
  for action in actions {
    match action {
      SendDatagram(_, bytes) =>
        match @protocol.decode_datagram(bytes) {
          Complete(Object(datagram), _) => {
            assert_eq(datagram.payload, b"payload")
            aliases.push(datagram.track_alias)
          }
          _ => fail("expected an Object Datagram")
        }
      _ => fail("expected only datagrams")
    }
  }
  assert_eq(aliases.length(), 2)
  assert_true(aliases.contains(1UL))
  assert_true(aliases.contains(2UL))
  assert_eq(publisher.take_notices(), [
    Datagram(DatagramQueuedNotice(tokens[0])),
    Datagram(DatagramQueuedNotice(tokens[1])),
  ])

  let location : Array[@protocol.MessageParameter] = [LargestObject(1UL, 0UL)]
  accept_datagram_subscription(
    publisher,
    5UL,
    44,
    track,
    1UL,
    RequestId(pub_a),
    response_parameters=location,
  )
  accept_datagram_subscription(
    publisher,
    7UL,
    46,
    track,
    2UL,
    RequestId(pub_b),
    response_parameters=location,
  )
}

///|
test "send_object_datagram_for_track fans out to every subscription" {
  let publisher = publisher_announced()
  let track = publisher_track()
  cancellation_accept_peer_subscription(publisher, 1UL, 40, track, 1UL)
  cancellation_accept_peer_subscription(publisher, 3UL, 42, track, 1UL)
  let (tokens, actions) = publisher
    .send_object_datagram_for_track(
      track,
      update_datagram(1UL, 0UL, b"payload"),
    )
    .unwrap()
  assert_eq(tokens.length(), 2)
  let sent = actions.filter(fn(action) {
    match action {
      SendDatagram(DatagramToken(_), _) => true
      _ => false
    }
  })
  assert_eq(sent.length(), 2)
  for action in sent {
    match action {
      SendDatagram(DatagramToken(_), bytes) =>
        match @protocol.decode_datagram(bytes) {
          Complete(Object(datagram), _) => {
            assert_eq(datagram.track_alias, 1UL)
            assert_eq(datagram.object_id, 0UL)
            assert_eq(datagram.payload, b"payload")
          }
          _ => fail("expected an Object Datagram")
        }
      _ => fail("expected only datagrams")
    }
  }
}

///|
test "send_object_datagram_for_track preserves fanout token and notice order" {
  let publisher = publisher_announced()
  let track = publisher_track()
  cancellation_accept_peer_subscription(publisher, 1UL, 40, track, 1UL)
  cancellation_accept_peer_subscription(publisher, 3UL, 42, track, 1UL)
  let (tokens, actions) = publisher
    .send_object_datagram_for_track(
      track,
      update_datagram(1UL, 0UL, b"payload"),
    )
    .unwrap()
  assert_eq(tokens.length(), 2)
  assert_true(tokens[0] != tokens[1])
  assert_eq(publisher.take_notices(), [
    Datagram(DatagramQueuedNotice(tokens[0])),
    Datagram(DatagramQueuedNotice(tokens[1])),
  ])
  match actions {
    [SendDatagram(t0, bytes0), SendDatagram(t1, bytes1)] => {
      assert_eq(t0, tokens[0])
      assert_eq(t1, tokens[1])
      assert_eq(bytes0, bytes1)
      match @protocol.decode_datagram(bytes0) {
        Complete(Object(datagram), _) => {
          assert_eq(datagram.track_alias, 1UL)
          assert_eq(datagram.payload, b"payload")
        }
        _ => fail("expected an Object Datagram")
      }
    }
    _ => fail("expected two datagram actions")
  }
}

///|
test "send_object_datagram_for_track reports an unknown track" {
  let publisher = publisher_started()
  assert_eq(
    publisher.send_object_datagram_for_track(
      { namespace_fields: [b"demo"], name: b"missing", },
      update_datagram(1UL, 0UL, b"payload"),
    ),
    Err(UnknownRequest),
  )
}

///|
test "session queries resolve tracks and aliases for routing" {
  let publisher = publisher_announced()
  let track = publisher_track()
  assert_eq(publisher.track_for_request(0UL), Some(track))
  assert_eq(publisher.track_alias_for_request(0UL), Some(1UL))
  assert_eq(publisher.track_for_request(99UL), None)
  cancellation_accept_peer_subscription(publisher, 1UL, 40, track, 1UL)
  assert_eq(publisher.subscription_track(40), Some(track))
  assert_eq(publisher.subscription_track(99L), None)
}

///|
test "rotation replaces the old group state and close empties group_states" {
  let publisher = publisher_started()
  let (group, token) = writer_group_open(publisher, 0UL)
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50))))
  ignore(publisher.take_notices())
  ignore(group.send(b"first"))
  let rotate = group.rotate().unwrap()
  let next_token = match rotate {
    [SendFin(StreamId(50), _), OpenStream(Unidirectional, Object(token))] =>
      token
    _ => fail("expected FIN and the next OpenStream")
  }
  assert_eq(publisher.objects.group_states.length(), 1)
  assert_true(publisher.objects.group_states.get(token) is None)
  assert_eq(
    publisher.objects.group_states.get(next_token).unwrap().group_id,
    1UL,
  )
  assert_eq(group.group_id(), 1UL)
  ignore(publisher.receive(StreamOpened(Object(next_token), StreamId(52))))
  ignore(publisher.take_notices())
  ignore(group.finish().unwrap())
  ignore(publisher.receive(StreamDataCommitted(StreamId(52))).unwrap())
  assert_true(publisher.objects.group_states.is_empty())
  assert_true(publisher.objects.group_states.get(next_token) is None)
}
