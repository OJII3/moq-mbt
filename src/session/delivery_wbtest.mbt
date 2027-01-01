///|
fn delivery_publisher_with_clock(initialize_clock : Bool) -> Session raise {
  let publisher = publisher_announced()
  if initialize_clock {
    ignore(publisher.receive(Clock(0UL)).unwrap())
    ignore(publisher.take_notices())
  }
  ignore(
    publisher
    .receive(InboundStreamStarted(StreamId(40), Bidirectional))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subscribe({
          request_id: 1UL,
          track: publisher_track(),
          parameters: [
            ObjectDeliveryTimeout(10UL),
            SubgroupDeliveryTimeout(20UL),
          ],
        }).unwrap(),
      ),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(publisher.accept_subscription(InboundRequest::new(1UL, 40)).unwrap())
  ignore(publisher.take_notices())
  publisher
}

///|
fn delivery_publisher() -> Session raise {
  delivery_publisher_with_clock(true)
}

///|
fn delivery_publisher_without_clock() -> Session raise {
  delivery_publisher_with_clock(false)
}

///|
let object_timeout_property_kind : UInt64 = 0x02

///|
let subgroup_timeout_property_kind : UInt64 = 0x06

///|
fn track_timeout_properties(
  object_timeout : UInt64,
  subgroup_timeout : UInt64,
) -> Bytes {
  @protocol.encode_vi64(object_timeout_property_kind) +
  @protocol.encode_vi64(object_timeout) +
  @protocol.encode_vi64(
    subgroup_timeout_property_kind - object_timeout_property_kind,
  ) +
  @protocol.encode_vi64(subgroup_timeout)
}

///|
test "raw session requires fresh Clock events for timed operations" {
  let publisher = delivery_publisher_without_clock()
  let (group, token) = writer_group_open(publisher, 0UL)
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50))).unwrap())
  ignore(publisher.take_notices())
  assert_eq(group.send(b"payload"), Err(ClockNotInitialized))
  ignore(publisher.receive(Clock(100UL)).unwrap())
  let actions = group.send(b"payload").unwrap()
  assert_true(actions[0] is SendObjectChunk(StreamId(50), _, 110UL))
  ignore(publisher.receive(Clock(105UL)).unwrap())
  let (_, datagram_actions) = publisher
    .send_object_datagram(StreamId(40), update_datagram(1UL, 0UL, b"payload"))
    .unwrap()
  assert_true(
    datagram_actions[0] is SendObjectDatagram(DatagramToken(_), _, 115UL),
  )
  ignore(group.finish().unwrap())
  assert_eq(publisher.receive(Clock(124UL)), Ok([]))
  let expired = publisher.receive(Clock(125UL)).unwrap()
  assert_true(expired.contains(AbortSend(StreamId(50), 2UL)))
}

///|
test "object delivery deadline starts after stream opens" {
  let publisher = delivery_publisher()
  ignore(publisher.receive(Clock(100UL)).unwrap())
  ignore(publisher.take_notices())
  let (group, token) = writer_group_open(publisher, 0UL)
  assert_eq(group.send(b"payload"), Err(ObjectStreamNotReady))
  ignore(publisher.receive(Clock(108UL)).unwrap())
  ignore(publisher.take_notices())
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50))).unwrap())
  ignore(publisher.take_notices())
  let actions = group.send(b"payload").unwrap()
  assert_true(actions[0] is SendObjectChunk(StreamId(50), _, 118UL))
}

///|
test "subgroup timeout waits for committed data after local FIN completion" {
  let publisher = delivery_publisher()
  ignore(publisher.receive(Clock(100UL)).unwrap())
  ignore(publisher.take_notices())
  let (group, token) = writer_group_open(publisher, 0UL)
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50))).unwrap())
  ignore(publisher.take_notices())
  ignore(group.send(b"payload").unwrap())
  ignore(group.finish().unwrap())
  for _ in 0..<3 {
    ignore(publisher.receive(SendCompleted(StreamId(50), Sent)).unwrap())
    ignore(publisher.take_notices())
  }
  assert_eq(publisher.receive(Clock(119UL)), Ok([]))
  let expired = publisher.receive(Clock(120UL)).unwrap()
  assert_true(expired.contains(AbortSend(StreamId(50), 2UL)))
  assert_eq(publisher.receive(StreamDataCommitted(StreamId(50))), Ok([]))
}

///|
test "committed subgroup cancels deadline and finish permits safe abort" {
  let publisher = delivery_publisher()
  let (group, token) = writer_group_open(publisher, 0UL)
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50))).unwrap())
  ignore(publisher.take_notices())
  ignore(group.finish().unwrap())
  let aborted = group.abort(7UL).unwrap()
  assert_true(aborted.contains(AbortSend(StreamId(50), 7UL)))
  assert_eq(group.abort(7UL), Ok([]))
  assert_eq(publisher.receive(StreamDataCommitted(StreamId(50))), Ok([]))
  assert_eq(publisher.receive(Clock(50UL)), Ok([]))
}

///|
test "commit before deadline makes later abort harmless" {
  let publisher = delivery_publisher()
  let (group, token) = writer_group_open(publisher, 0UL)
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50))).unwrap())
  ignore(publisher.take_notices())
  ignore(group.finish().unwrap())
  ignore(publisher.receive(StreamDataCommitted(StreamId(50))).unwrap())
  ignore(publisher.take_notices())
  assert_eq(group.abort(7UL), Ok([]))
  assert_eq(publisher.receive(Clock(50UL)), Ok([]))
}

///|
test "pending FIN deadline expires before stream opens" {
  let publisher = delivery_publisher()
  ignore(publisher.receive(Clock(100UL)).unwrap())
  ignore(publisher.take_notices())
  let (group, token) = writer_group_open(publisher, 0UL)
  assert_eq(group.send(b"queued"), Err(ObjectStreamNotReady))
  ignore(group.finish().unwrap())
  ignore(publisher.receive(Clock(120UL)).unwrap())
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(StreamOpened(Object(token), StreamId(50))),
    Ok([AbortSend(StreamId(50), 2UL)]),
  )
}

///|
test "datagram uses smaller nonzero timeout and clock never rewinds" {
  let publisher = delivery_publisher()
  ignore(publisher.receive(Clock(100UL)).unwrap())
  ignore(publisher.take_notices())
  ignore(publisher.receive(Clock(90UL)).unwrap())
  ignore(publisher.take_notices())
  let (_, actions) = publisher
    .send_object_datagram(StreamId(40), update_datagram(1UL, 0UL, b"payload"))
    .unwrap()
  assert_true(actions[0] is SendObjectDatagram(DatagramToken(_), _, 110UL))
}

///|
test "deadline expiry event aborts a queued object chunk like a local send stop" {
  let publisher = delivery_publisher()
  ignore(publisher.receive(Clock(100UL)).unwrap())
  ignore(publisher.take_notices())
  let (group, token) = writer_group_open(publisher, 0UL)
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50))).unwrap())
  ignore(publisher.take_notices())
  let actions = group.send(b"payload").unwrap()
  assert_true(actions[0] is SendObjectChunk(StreamId(50), _, 110UL))
  let expired = publisher
    .receive(ActionDeadlineExpired(StreamSend(StreamId(50))))
    .unwrap()
  assert_eq(expired, [AbortSend(StreamId(50), 2UL)])
  assert_eq(publisher.take_notices(), [
    Stream(StreamSendFinishedNotice(StreamId(50), Reset)),
  ])
}

///|
test "deadline expiry event clears a pending object datagram without a notice" {
  let publisher = delivery_publisher()
  ignore(publisher.receive(Clock(100UL)).unwrap())
  ignore(publisher.take_notices())
  let (token, actions) = publisher
    .send_object_datagram(StreamId(40), update_datagram(1UL, 0UL, b"payload"))
    .unwrap()
  match actions {
    [SendObjectDatagram(sent_token, _, 110UL)] => assert_eq(sent_token, token)
    _ => fail("expected one timed datagram")
  }
  assert_eq(publisher.take_notices(), [Datagram(DatagramQueuedNotice(token))])
  assert_eq(
    publisher.receive(ActionDeadlineExpired(DatagramSend(token))),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [])
}

///|
test "default transport capability refuses outgoing subgroups" {
  let publisher = delivery_publisher()
  publisher.set_stream_delivery_capability(
    committed=false,
    abort_after_fin=false,
  )
  assert_true(
    publisher.open_object_group(StreamId(40), 0UL)
    is Err(DeliveryTimeoutUnsupported),
  )
  publisher.set_stream_delivery_capability(
    committed=true,
    abort_after_fin=false,
  )
  assert_true(
    publisher.open_object_group(StreamId(40), 0UL)
    is Err(DeliveryTimeoutUnsupported),
  )
}

///|
test "zero timeout object streams need no committed delivery capability" {
  let publisher = publisher_started()
  publisher.set_stream_delivery_capability(
    committed=false,
    abort_after_fin=false,
  )
  let (group, token) = writer_group_open(publisher, 0UL)
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50))).unwrap())
  ignore(publisher.take_notices())
  ignore(group.send(b"payload").unwrap())
  assert_eq(group.finish(), Ok([SendFin(StreamId(50), b"")]))
}

///|
test "local FIN completion without timeout still permits abort" {
  let publisher = publisher_started()
  let (group, token) = writer_group_open(publisher, 0UL)
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50))).unwrap())
  ignore(publisher.take_notices())
  ignore(group.finish().unwrap())
  for _ in 0..<2 {
    ignore(publisher.receive(SendCompleted(StreamId(50), Sent)).unwrap())
    ignore(publisher.take_notices())
  }
  assert_true(group.abort(9UL).unwrap().contains(AbortSend(StreamId(50), 9UL)))
}

///|
test "abort after FIN explicitly rejects transports without support" {
  let publisher = publisher_started()
  publisher.set_stream_delivery_capability(
    committed=true,
    abort_after_fin=false,
  )
  let (group, token) = writer_group_open(publisher, 0UL)
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50))).unwrap())
  ignore(publisher.take_notices())
  ignore(group.finish().unwrap())
  assert_eq(group.abort(9UL), Err(DeliveryTimeoutUnsupported))
  ignore(publisher.receive(StreamDataCommitted(StreamId(50))).unwrap())
  ignore(publisher.take_notices())
  assert_eq(group.abort(9UL), Ok([]))
}

///|
fn delivery_properties_publisher(
  properties : Bytes,
  object_timeout : UInt64,
  subgroup_timeout : UInt64,
) -> Session raise {
  let publisher = client_session_ready()
  ignore(publisher.publish_track(publisher_track(), 1UL, properties~).unwrap())
  ignore(publisher.take_notices())
  let opened = publisher
    .receive(StreamOpened(Request(0UL), StreamId(20L)))
    .unwrap()
  assert_eq(opened, [
    SendChunk(
      StreamId(20L),
      @protocol.encode_publish({
        request_id: 0UL,
        track: publisher_track(),
        track_alias: 1UL,
        parameters: [],
        properties,
      }).unwrap(),
    ),
  ])
  ignore(
    publisher.receive(StreamData(StreamId(20L), b"\x07\x00\x01\x00")).unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(publisher.receive(Clock(100UL)).unwrap())
  ignore(publisher.take_notices())
  ignore(
    publisher
    .receive(InboundStreamStarted(StreamId(40L), Bidirectional))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .receive(
      StreamData(
        StreamId(40L),
        @protocol.encode_subscribe({
          request_id: 1UL,
          track: publisher_track(),
          parameters: [
            ObjectDeliveryTimeout(object_timeout),
            SubgroupDeliveryTimeout(subgroup_timeout),
          ],
        }).unwrap(),
      ),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  let accepted = publisher
    .accept_subscription(InboundRequest::new(1UL, 40L))
    .unwrap()
  assert_eq(
    accepted[0],
    SendChunk(
      StreamId(40L),
      @protocol.encode_subscribe_ok({
        track_alias: 1UL,
        parameters: [],
        properties,
      }).unwrap(),
    ),
  )
  publisher
}

///|
test "publisher Track Properties are sent and cap subscriber delivery timeouts" {
  let publisher = delivery_properties_publisher(
    track_timeout_properties(5UL, 7UL),
    10UL,
    20UL,
  )
  let (group, token) = writer_group_open(publisher, 0UL)
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50L))).unwrap())
  ignore(publisher.take_notices())
  assert_true(
    group.send(b"payload").unwrap()[0]
    is SendObjectChunk(StreamId(50L), _, 105UL),
  )
  ignore(group.finish().unwrap())
  assert_eq(publisher.receive(Clock(106UL)), Ok([]))
  assert_true(
    publisher
    .receive(Clock(107UL))
    .unwrap()
    .contains(AbortSend(StreamId(50L), 2UL)),
  )
}

///|
test "zero timeout on either endpoint preserves the other endpoint timeout" {
  let publisher = delivery_properties_publisher(
    track_timeout_properties(5UL, 0UL),
    0UL,
    20UL,
  )
  let (group, token) = writer_group_open(publisher, 0UL)
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50L))).unwrap())
  ignore(publisher.take_notices())
  assert_true(
    group.send(b"payload").unwrap()[0]
    is SendObjectChunk(StreamId(50L), _, 105UL),
  )
  ignore(group.finish().unwrap())
  assert_eq(publisher.receive(Clock(119UL)), Ok([]))
  assert_true(
    publisher
    .receive(Clock(120UL))
    .unwrap()
    .contains(AbortSend(StreamId(50L), 2UL)),
  )
}

///|
test "accepted REQUEST_UPDATE recomputes subscriber timeout under publisher cap" {
  let publisher = delivery_properties_publisher(
    track_timeout_properties(8UL, 30UL),
    10UL,
    20UL,
  )
  let update = @protocol.encode_request_update(
    {
      request_id: 3UL,
      parameters: [ObjectDeliveryTimeout(3UL), SubgroupDeliveryTimeout(50UL)],
    },
    RequestStream,
  ).unwrap()
  ignore(publisher.receive(StreamData(StreamId(40L), update)).unwrap())
  ignore(publisher.take_notices())
  ignore(
    publisher
    .accept_subscription_update(
      InboundRequestUpdate::new(1UL, 3UL, 40L),
      update_ok(),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  let (group, token) = writer_group_open(publisher, 0UL)
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50L))).unwrap())
  ignore(publisher.take_notices())
  assert_true(
    group.send(b"payload").unwrap()[0]
    is SendObjectChunk(StreamId(50L), _, 103UL),
  )
  ignore(group.finish().unwrap())
  assert_eq(publisher.receive(Clock(129UL)), Ok([]))
  assert_true(
    publisher
    .receive(Clock(130UL))
    .unwrap()
    .contains(AbortSend(StreamId(50L), 2UL)),
  )
}

///|
test "subscriber timeout wins when smaller and both zero leave writes unbounded" {
  let publisher = delivery_properties_publisher(
    track_timeout_properties(30UL, 40UL),
    10UL,
    20UL,
  )
  let (group, token) = writer_group_open(publisher, 0UL)
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50L))).unwrap())
  ignore(publisher.take_notices())
  assert_true(
    group.send(b"payload").unwrap()[0]
    is SendObjectChunk(StreamId(50L), _, 110UL),
  )
  let publisher = delivery_properties_publisher(
    track_timeout_properties(0UL, 0UL),
    0UL,
    0UL,
  )
  let (group, token) = writer_group_open(publisher, 0UL)
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50L))).unwrap())
  ignore(publisher.take_notices())
  assert_true(group.send(b"payload").unwrap()[0] is SendChunk(StreamId(50L), _))
}

///|
test "invalid publisher Track Properties do not allocate a PUBLISH request" {
  let publisher = client_session_ready()
  assert_eq(
    publisher.publish_track(publisher_track(), 1UL, properties=b"\x02"),
    Err(InvalidTrackProperties),
  )
  assert_eq(publisher.publish_track(publisher_track(), 1UL).unwrap().0, 0UL)
}

///|
test "finishing open group rejects timeout enabled after stream creation" {
  let publisher = publisher_started()
  ignore(publisher.receive(Clock(100UL)).unwrap())
  ignore(publisher.take_notices())
  publisher.set_stream_delivery_capability(
    committed=true,
    abort_after_fin=false,
  )
  let (group, token) = writer_group_open(publisher, 0UL)
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50L))).unwrap())
  ignore(publisher.take_notices())
  ignore(
    publisher
    .receive(
      StreamData(
        StreamId(40L),
        request_update_bytes(3UL, [SubgroupDeliveryTimeout(20UL)]),
      ),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .accept_subscription_update(
      InboundRequestUpdate::new(1UL, 3UL, 40L),
      update_ok(),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  assert_eq(group.finish(), Err(DeliveryTimeoutUnsupported))
  ignore(
    publisher
    .receive(
      StreamData(
        StreamId(40L),
        request_update_bytes(5UL, [SubgroupDeliveryTimeout(0UL)]),
      ),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .accept_subscription_update(
      InboundRequestUpdate::new(1UL, 5UL, 40L),
      update_ok(),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  assert_eq(group.finish(), Ok([SendFin(StreamId(50L), b"")]))
}

///|
test "finishing pending group rejects timeout enabled after open request" {
  let publisher = publisher_started()
  ignore(publisher.receive(Clock(100UL)).unwrap())
  ignore(publisher.take_notices())
  publisher.set_stream_delivery_capability(
    committed=true,
    abort_after_fin=false,
  )
  let (group, token) = writer_group_open(publisher, 0UL)
  ignore(
    publisher
    .receive(
      StreamData(
        StreamId(40L),
        request_update_bytes(3UL, [SubgroupDeliveryTimeout(20UL)]),
      ),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .accept_subscription_update(
      InboundRequestUpdate::new(1UL, 3UL, 40L),
      update_ok(),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  assert_eq(group.finish(), Err(DeliveryTimeoutUnsupported))
  let actions = publisher
    .receive(StreamOpened(Object(token), StreamId(50L)))
    .unwrap()
  assert_eq(actions.length(), 1)
  assert_true(actions[0] is SendChunk(StreamId(50L), _))
}

///|
test "deadline expiry removes the pending datagram token" {
  let session = Session::new(Client, Draft22, { options: [], }).unwrap()
  session.pending_datagram_sends[DatagramToken(7UL)] = true
  assert_eq(
    session.receive(ActionDeadlineExpired(DatagramSend(DatagramToken(7UL)))),
    Ok([]),
  )
  assert_true(session.pending_datagram_sends.is_empty())
}

///|
test "writer sends are accounted once in session pending sends" {
  let publisher = delivery_publisher_without_clock()
  let (group, token) = writer_group_open(publisher, 0UL)
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50))).unwrap())
  ignore(publisher.take_notices())
  assert_eq(publisher.pending_sends.get(StreamId(50)), Some(1UL))
  ignore(publisher.receive(Clock(100UL)).unwrap())
  ignore(group.send(b"payload").unwrap())
  assert_eq(publisher.pending_sends.get(StreamId(50)), Some(2UL))
  assert_eq(publisher.receive(SendCompleted(StreamId(50), Sent)), Ok([]))
  assert_eq(publisher.pending_sends.get(StreamId(50)), Some(1UL))
  assert_eq(publisher.receive(SendCompleted(StreamId(50), Sent)), Ok([]))
  assert_eq(publisher.pending_sends.get(StreamId(50)), None)
  assert_eq(publisher.receive(SendCompleted(StreamId(50), Sent)), Ok([]))
  assert_eq(publisher.pending_sends.get(StreamId(50)), None)
}

///|
test "object stream opens without committed delivery capability when timeout is zero" {
  let publisher = publisher_started()
  publisher.set_stream_delivery_capability(
    committed=false,
    abort_after_fin=false,
  )
  let (group, token) = writer_group_open(publisher, 0UL)
  let actions = publisher
    .receive(StreamOpened(Object(token), StreamId(50)))
    .unwrap()
  assert_eq(actions.length(), 1)
  assert_true(actions[0] is SendChunk(StreamId(50), _))
  assert_true(group.send(b"payload") is Ok(_))
}
