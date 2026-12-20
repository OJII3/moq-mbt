///|
fn m3_absolute_range(
  start_group : UInt64,
  start_object : UInt64,
  end_group : UInt64,
) -> @protocol.MessageParameter {
  {
    kind: 0x21,
    value: LocationFilter(
      AbsoluteGroupRange(start_group, start_object, end_group),
    ),
  }
}

///|
test "M3 accepted absolute range constrains publisher Object sends" {
  let publisher = publisher_started()
  let filter = [m3_absolute_range(10UL, 2UL, 12UL)]
  ignore(
    publisher
    .receive(StreamData(StreamId(40), request_update_bytes(3UL, filter)))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .accept_subscription_update(
      @session.InboundRequestUpdate::new(1, 3UL, 40),
      update_ok(),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(publisher_open(publisher, 40, 50, publisher_header(10UL, false)))
  assert_eq(
    publisher.send_object(StreamId(50), publisher_frame(0UL, b"outside")),
    Err(SubscriptionNotAccepted),
  )
  assert_true(
    publisher.send_object(StreamId(50), publisher_frame(2UL, b"inside"))
    is Ok(_),
  )
}

///|
test "M3 accepted absolute range constrains publisher Object Datagrams" {
  let publisher = publisher_started()
  let filter = [m3_absolute_range(10UL, 0UL, 12UL)]
  ignore(
    publisher
    .receive(StreamData(StreamId(40), request_update_bytes(3UL, filter)))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .accept_subscription_update(
      @session.InboundRequestUpdate::new(1, 3UL, 40),
      update_ok(),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.send_object_datagram(
      StreamId(40),
      update_datagram(1UL, 0UL, b"outside"),
    ),
    Err(SubscriptionNotAccepted),
  )
  let beyond_range = @protocol.ObjectDatagram::{
    track_alias: 1UL,
    group_id: 13UL,
    object_id: 0UL,
    publisher_priority: None,
    end_of_group: false,
    properties: b"",
    status: Normal,
    payload: b"outside",
  }
  assert_eq(
    publisher.send_object_datagram(StreamId(40), beyond_range),
    Err(SubscriptionNotAccepted),
  )
  let inside = @protocol.ObjectDatagram::{
    track_alias: 1UL,
    group_id: 12UL,
    object_id: 0UL,
    publisher_priority: None,
    end_of_group: false,
    properties: b"",
    status: Normal,
    payload: b"inside",
  }
  assert_true(publisher.send_object_datagram(StreamId(40), inside) is Ok(_))
}

///|
test "M3 publish done waits for an Object stream opening callback" {
  let publisher = publisher_started()
  ignore(
    publisher
    .open_object_stream(StreamId(40), publisher_header(1UL, false))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.publish_done(StreamId(40), 2UL, b""),
    Err(Track(ObjectStreamsStillOpen)),
  )
}

///|
test "M3 relative filter snapshots only when its filter parameter is updated" {
  let publisher = publisher_started()
  ignore(
    publisher
    .send_object_datagram(StreamId(40), update_datagram(1UL, 5UL, b"seed"))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  let largest_object : Array[@protocol.MessageParameter] = [
    { kind: 0x21UL, value: LocationFilter(NextObject), },
  ]
  ignore(
    publisher
    .receive(
      StreamData(StreamId(40), request_update_bytes(3UL, largest_object)),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .accept_subscription_update(
      @session.InboundRequestUpdate::new(1, 3UL, 40),
      update_ok(),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.send_object_datagram(
      StreamId(40),
      update_datagram(1UL, 5UL, b"old"),
    ),
    Err(SubscriptionNotAccepted),
  )
  ignore(
    publisher
    .send_object_datagram(
      StreamId(40),
      update_datagram(1UL, 8UL, b"new largest"),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  let priority = [subscriber_priority_parameter(4)]
  ignore(
    publisher
    .receive(StreamData(StreamId(40), request_update_bytes(5UL, priority)))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .accept_subscription_update(
      @session.InboundRequestUpdate::new(1, 5UL, 40),
      update_ok(),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  assert_true(
    publisher.send_object_datagram(
      40,
      update_datagram(1UL, 7UL, b"kept window"),
    )
    is Ok(_),
  )
  ignore(
    publisher
    .receive(
      StreamData(StreamId(40), request_update_bytes(7UL, largest_object)),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .accept_subscription_update(
      @session.InboundRequestUpdate::new(1, 7UL, 40),
      update_ok(),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.send_object_datagram(
      40,
      update_datagram(1UL, 7UL, b"refreshed window"),
    ),
    Err(SubscriptionNotAccepted),
  )
  assert_true(
    publisher.send_object_datagram(
      40,
      update_datagram(1UL, 9UL, b"after snapshot"),
    )
    is Ok(_),
  )
}
