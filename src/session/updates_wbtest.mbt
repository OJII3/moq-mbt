///|
fn request_update_bytes(
  request_id : RequestId,
  parameters : Array[@protocol.MessageParameter],
) -> Bytes {
  @protocol.encode_request_update(
    { request_id: request_id.to_uint64(), parameters, },
    RequestStream,
  ).unwrap()
}

///|
fn forward_parameter(value : Byte) -> @protocol.MessageParameter {
  @protocol.forward_parameter(value != 0)
}

///|
fn subscriber_priority_parameter(value : Byte) -> @protocol.MessageParameter {
  SubscriberPriority(value)
}

///|
fn update_ok() -> @protocol.RequestOkMessage {
  { parameters: [], properties: b"", }
}

///|
fn update_datagram(
  track_alias : UInt64,
  object_id : UInt64,
  payload : Bytes,
) -> @protocol.ObjectDatagram {
  {
    track_alias,
    group_id: 1,
    object_id,
    publisher_priority: None,
    end_of_group: false,
    properties: b"",
    status: Normal,
    payload,
  }
}

///|
test "subscriber keeps its request stream open and matches one update response" {
  let subscriber = subscriber_started()
  let parameters = [forward_parameter(0)]
  let (update_id, actions) = subscriber
    .update_subscription(RequestId(0), parameters)
    .unwrap()
  assert_eq(update_id, RequestId(2UL))
  assert_eq(actions, [
    SendChunk(StreamId(30), request_update_bytes(update_id, parameters)),
  ])
  assert_eq(
    subscriber.update_subscription(RequestId(0), [
      subscriber_priority_parameter(4),
    ]),
    Err(RequestUpdatePending),
  )
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_request_ok(update_ok(), RequestUpdate).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscriptionUpdateAcceptedNotice(0, 2, update_ok())),
  ])

  assert_eq(
    subscriber
    .update_subscription(RequestId(0), [subscriber_priority_parameter(4)])
    .unwrap().0,
    4UL,
  )
}

///|
test "datagrams and subgroup objects use the accepted subscription FORWARD state" {
  let subscriber = subscriber_started()
  let forward_off = [forward_parameter(0)]
  let forward_on = [forward_parameter(1)]
  let datagram = update_datagram(1, 2, b"payload")
  let datagram_bytes = @protocol.encode_object_datagram(datagram).unwrap()
  assert_eq(subscriber.receive(DatagramReceived(datagram_bytes)), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Datagram(
      ObjectDatagramReceivedNotice(
        0,
        { namespace_fields: [b"demo"], name: b"video", },
        datagram,
      ),
    ),
  ])

  let subgroup = @protocol.SubgroupHeader::{
    track_alias: 1,
    group_id: 1,
    subgroup_id_mode: Zero,
    publisher_priority: None,
    end_of_group: false,
    first_object: true,
    has_properties: false,
  }
  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(9), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(9),
        @protocol.encode_subgroup_stream(subgroup, [
          { object_id: 1, status: Normal, properties: b"", payload: b"stream", },
        ]).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Object(
      ObjectReceivedNotice(
        0,
        9,
        { namespace_fields: [b"demo"], name: b"video", },
        subgroup,
        [{ object_id: 1, status: Normal, properties: b"", payload: b"stream", }],
      ),
    ),
  ])

  let (disable_id, _) = subscriber
    .update_subscription(RequestId(0), forward_off)
    .unwrap()
  assert_eq(disable_id, RequestId(2UL))
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_request_ok(update_ok(), RequestUpdate).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscriptionUpdateAcceptedNotice(0, 2, update_ok())),
  ])

  assert_eq(subscriber.receive(DatagramReceived(datagram_bytes)), Ok([]))
  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(13), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(13),
        @protocol.encode_subgroup_stream(subgroup, [
          {
            object_id: 2,
            status: Normal,
            properties: b"",
            payload: b"dropped",
          },
        ]).unwrap(),
      ),
    ),
    Ok([]),
  )

  let (enable_id, _) = subscriber
    .update_subscription(RequestId(0), forward_on)
    .unwrap()
  assert_eq(enable_id, RequestId(4UL))
  ignore(
    subscriber
    .receive(
      StreamData(
        StreamId(30),
        @protocol.encode_request_ok(update_ok(), RequestUpdate).unwrap(),
      ),
    )
    .unwrap(),
  )
  ignore(subscriber.take_notices())
  assert_eq(subscriber.receive(DatagramReceived(datagram_bytes)), Ok([]))
  assert_eq(subscriber.take_notices(), [
    Datagram(
      ObjectDatagramReceivedNotice(
        0,
        { namespace_fields: [b"demo"], name: b"video", },
        datagram,
      ),
    ),
  ])
}

///|
test "publisher datagram send obeys the same FORWARD update and alias checks" {
  let publisher = publisher_started()
  let datagram = update_datagram(1, 2, b"payload")
  assert_eq(
    publisher.send_object_datagram(StreamId(20), datagram),
    Ok(
      (
        0UL,
        [
          SendDatagram(
            DatagramToken(0UL),
            @protocol.encode_object_datagram(datagram).unwrap(),
          ),
        ],
      ),
    ),
  )
  assert_eq(publisher.take_notices(), [
    Datagram(DatagramQueuedNotice(DatagramToken(0UL))),
  ])

  let forward_off = [forward_parameter(0)]
  assert_eq(
    publisher.send_object_datagram(StreamId(40), datagram),
    Ok(
      (
        1UL,
        [
          SendDatagram(
            DatagramToken(1UL),
            @protocol.encode_object_datagram(datagram).unwrap(),
          ),
        ],
      ),
    ),
  )
  assert_eq(publisher.take_notices(), [
    Datagram(DatagramQueuedNotice(DatagramToken(1UL))),
  ])

  assert_eq(
    publisher.receive(
      StreamData(StreamId(40), request_update_bytes(3, forward_off)),
    ),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionUpdateRequestedNotice(
        InboundRequestUpdate::new(1, 3, 40),
        forward_off,
        forward_off,
      ),
    ),
  ])

  ignore(
    publisher
    .accept_subscription_update(
      InboundRequestUpdate::new(1UL, 3UL, 40),
      update_ok(),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.send_object_datagram(StreamId(40), datagram),
    Err(SubscriptionNotAccepted),
  )
  let forward_on = [forward_parameter(1)]
  assert_eq(
    publisher.receive(
      StreamData(StreamId(40), request_update_bytes(5, forward_on)),
    ),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionUpdateRequestedNotice(
        InboundRequestUpdate::new(1, 5, 40),
        forward_on,
        forward_on,
      ),
    ),
  ])

  ignore(
    publisher
    .accept_subscription_update(
      InboundRequestUpdate::new(1UL, 5UL, 40),
      update_ok(),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.send_object_datagram(StreamId(40), datagram),
    Ok(
      (
        2UL,
        [
          SendDatagram(
            DatagramToken(2UL),
            @protocol.encode_object_datagram(datagram).unwrap(),
          ),
        ],
      ),
    ),
  )
  assert_eq(publisher.take_notices(), [
    Datagram(DatagramQueuedNotice(DatagramToken(2UL))),
  ])

  assert_eq(
    publisher.send_object_datagram(
      StreamId(40),
      update_datagram(99, 2, b"payload"),
    ),
    Err(Track(AliasMismatch)),
  )
}

///|
test "unknown datagrams are held while malformed and post-cancel datagrams do not reach the application" {
  let subscriber = subscriber_started()
  assert_eq(
    subscriber.receive(DatagramReceived(b"\xf0\x13\x2b\x3e\x29\x00\x00")),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(DatagramReceived(b"\xf0\x13\x2b\x3e\x29\x01")),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(
      DatagramReceived(
        @protocol.encode_object_datagram(update_datagram(99, 1, b"unknown")).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [])
  assert_true(!subscriber.objects.early.datagrams.is_empty())
  let canceled = subscriber_started()
  assert_eq(
    canceled.cancel_request(RequestId(0)),
    Ok([AbortSend(StreamId(30), 1), StopReceiving(StreamId(30), 1)]),
  )
  assert_eq(canceled.take_notices(), [
    Subscribe(
      LocalSubscriptionEndedNotice(0, 30, {
        namespace_fields: [b"demo"],
        name: b"video",
      }),
    ),
  ])

  assert_eq(
    canceled.receive(
      DatagramReceived(
        @protocol.encode_object_datagram(update_datagram(1, 1, b"late")).unwrap(),
      ),
    ),
    Ok([]),
  )
  let malformed = subscriber_started()
  assert_eq(
    malformed.receive(DatagramReceived(b"\x0c\x01")),
    Ok([CloseConnection(3, b"")]),
  )
  assert_eq(malformed.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(3, b""))),
  ])

  assert_eq(malformed.receive(DatagramReceived(b"\x02\x04")), Ok([]))
  assert_eq(malformed.receive(DatagramReceived(b"invalid")), Ok([]))
  assert_eq(malformed.state(), Closed)
  assert_eq(malformed.cancel_request(RequestId(0)), Err(SessionClosed))
}

///|
test "paused subscription rejects Object sends until forwarding resumes" {
  let publisher = publisher_started()
  let token = publisher
    .open_object_stream(StreamId(40), publisher_header(0, false))
    .unwrap().0
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50))).unwrap())
  ignore(publisher.take_notices())
  assert_true(
    publisher.send_object(StreamId(50), publisher_frame(0, b"before")) is Ok(_),
  )
  ignore(publisher.take_notices())

  let forward_off = [forward_parameter(0)]
  assert_eq(
    publisher.receive(
      StreamData(StreamId(40), request_update_bytes(3, forward_off)),
    ),
    Ok([]),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .accept_subscription_update(
      InboundRequestUpdate::new(1UL, 3UL, 40),
      update_ok(),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.send_object(StreamId(50), publisher_frame(1, b"paused")),
    Err(SubscriptionNotAccepted),
  )
  assert_eq(
    publisher.send_object_datagram(
      StreamId(40),
      update_datagram(1, 2, b"paused"),
    ),
    Err(SubscriptionNotAccepted),
  )

  let forward_on = [forward_parameter(1)]
  assert_eq(
    publisher.receive(
      StreamData(StreamId(40), request_update_bytes(5, forward_on)),
    ),
    Ok([]),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .accept_subscription_update(
      InboundRequestUpdate::new(1UL, 5UL, 40),
      update_ok(),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  assert_true(
    publisher.send_object(StreamId(50), publisher_frame(1, b"resumed")) is Ok(_),
  )
  assert_true(
    publisher.send_object_datagram(
      StreamId(40),
      update_datagram(1, 3, b"resumed"),
    )
    is Ok(_),
  )
}

///|
test "publisher accepts incremental queued updates and preserves omitted parameters" {
  let publisher = publisher_started()
  let token = publisher
    .open_object_stream(StreamId(40), publisher_header(1, false))
    .unwrap().0
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50))).unwrap())
  ignore(publisher.take_notices())
  let forward_off = [forward_parameter(0)]
  let priority = [subscriber_priority_parameter(7)]
  let update_a = request_update_bytes(3, forward_off)
  let update_b = request_update_bytes(5, priority)
  assert_eq(
    publisher.receive(StreamData(StreamId(40), update_a + update_b)),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionUpdateRequestedNotice(
        InboundRequestUpdate::new(1, 3, 40),
        forward_off,
        forward_off,
      ),
    ),
    Subscribe(
      PeerSubscriptionUpdateRequestedNotice(
        InboundRequestUpdate::new(1, 5, 40),
        priority,
        [forward_parameter(0), subscriber_priority_parameter(7)],
      ),
    ),
  ])

  assert_eq(
    publisher.publish_done(StreamId(40), 3, b""),
    Err(RequestUpdatePending),
  )
  assert_eq(
    publisher.accept_subscription_update(
      InboundRequestUpdate::new(1UL, 5UL, 40),
      update_ok(),
    ),
    Err(RequestUpdatePending),
  )
  assert_eq(
    publisher.accept_subscription_update(
      InboundRequestUpdate::new(1UL, 3UL, 40),
      update_ok(),
    ),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_request_ok(update_ok(), RequestUpdate).unwrap(),
      ),
      AbortSend(StreamId(50), 0),
    ]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionUpdateAcceptedNotice(
        InboundRequestUpdate::new(1, 3, 40),
        forward_off,
      ),
    ),
  ])

  assert_eq(publisher.receive(SendCompleted(StreamId(50), Reset)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Stream(StreamSendFinishedNotice(50, Reset)),
  ])

  assert_eq(
    publisher.open_object_stream(StreamId(40), publisher_header(1, false)),
    Err(SubscriptionNotAccepted),
  )
  assert_eq(
    publisher.accept_subscription_update(
      InboundRequestUpdate::new(1UL, 5UL, 40),
      update_ok(),
    ),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_request_ok(update_ok(), RequestUpdate).unwrap(),
      ),
    ]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionUpdateAcceptedNotice(
        InboundRequestUpdate::new(1, 5, 40),
        [forward_parameter(0), subscriber_priority_parameter(7)],
      ),
    ),
  ])

  let forward_on = [forward_parameter(1)]
  assert_eq(
    publisher.receive(
      StreamData(StreamId(40), request_update_bytes(7, forward_on)),
    ),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionUpdateRequestedNotice(
        InboundRequestUpdate::new(1, 7, 40),
        forward_on,
        [forward_on[0], subscriber_priority_parameter(7)],
      ),
    ),
  ])

  assert_eq(
    publisher.accept_subscription_update(
      InboundRequestUpdate::new(1UL, 7UL, 40),
      update_ok(),
    ),
    Ok([
      SendChunk(
        StreamId(40),
        @protocol.encode_request_ok(update_ok(), RequestUpdate).unwrap(),
      ),
    ]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionUpdateAcceptedNotice(
        InboundRequestUpdate::new(1, 7, 40),
        [forward_parameter(1), subscriber_priority_parameter(7)],
      ),
    ),
  ])

  assert_eq(
    publisher.open_object_stream(StreamId(40), publisher_header(1, false)),
    Ok(
      (
        ObjectStreamToken(1),
        [OpenStream(Unidirectional, Object(ObjectStreamToken(1)))],
      ),
    ),
  )
}

///|
test "duplicate peer update request ID closes the session once" {
  let publisher = publisher_started()
  let update = request_update_bytes(3, [forward_parameter(0)])
  assert_eq(publisher.receive(StreamData(StreamId(40), update)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionUpdateRequestedNotice(
        InboundRequestUpdate::new(1, 3, 40),
        [forward_parameter(0)],
        [forward_parameter(0)],
      ),
    ),
  ])

  assert_eq(
    publisher.receive(StreamData(StreamId(40), update)),
    Ok([CloseConnection(4, b"")]),
  )
  assert_eq(publisher.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(4, b""))),
  ])

  assert_eq(publisher.receive(StreamData(StreamId(40), update)), Ok([]))
}

///|
test "subscriber parses every split of a peer update on the established stream" {
  let wire = request_update_bytes(3, [forward_parameter(0)])
  for split = 0; split < wire.length(); split = split + 1 {
    let publisher = publisher_started()
    let first = publisher
      .receive(StreamData(StreamId(40), wire[:split].to_owned()))
      .unwrap()
    let second = publisher
      .receive(StreamData(StreamId(40), wire[split:].to_owned()))
      .unwrap()
    assert_eq(first + second, [])
    assert_eq(publisher.take_notices(), [
      Subscribe(
        PeerSubscriptionUpdateRequestedNotice(
          InboundRequestUpdate::new(1, 3, 40),
          [forward_parameter(0)],
          [forward_parameter(0)],
        ),
      ),
    ])
  }
}

///|
test "rejected update terminates its subscription after active object streams stop" {
  let publisher = publisher_started()
  let token = publisher
    .open_object_stream(StreamId(40), publisher_header(1, false))
    .unwrap().0
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50))).unwrap())
  ignore(publisher.take_notices())
  let parameters : Array[@protocol.MessageParameter] = []
  ignore(
    publisher
    .receive(StreamData(StreamId(40), request_update_bytes(3, parameters)))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  let error = @protocol.RequestErrorMessage::{
    code: 1,
    retry_interval: 0,
    reason: b"unsupported",
    redirect: b"",
  }
  assert_eq(
    publisher.reject_subscription_update(
      InboundRequestUpdate::new(1UL, 3UL, 40),
      error,
    ),
    Ok([
      SendChunk(StreamId(40), @protocol.encode_request_error(error).unwrap()),
      AbortSend(StreamId(50), 0),
    ]),
  )
  let done = @protocol.PublishDoneMessage::{
    code: 8,
    stream_count: 1,
    reason: b"",
  }
  assert_eq(
    publisher.receive(SendCompleted(StreamId(50), Reset)),
    Ok([SendFin(StreamId(40), @protocol.encode_publish_done(done).unwrap())]),
  )
  assert_eq(publisher.take_notices(), [
    Stream(StreamSendFinishedNotice(50, Reset)),
    Publish(PublishDoneNotice(1, done)),
  ])

  assert_eq(
    publisher.receive(StreamData(StreamId(40), request_update_bytes(5, []))),
    Ok([]),
  )
}

///|
test "cancellation supersedes a pending UPDATE_FAILED PUBLISH_DONE without aborting twice" {
  let publisher = publisher_started()
  let token = publisher
    .open_object_stream(StreamId(40), publisher_header(1, false))
    .unwrap().0
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50))).unwrap())
  ignore(publisher.take_notices())
  ignore(
    publisher
    .receive(StreamData(StreamId(40), request_update_bytes(3, [])))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  let error = @protocol.RequestErrorMessage::{
    code: 1,
    retry_interval: 0,
    reason: b"unsupported",
    redirect: b"",
  }
  assert_eq(
    publisher.reject_subscription_update(
      InboundRequestUpdate::new(1UL, 3UL, 40),
      error,
    ),
    Ok([
      SendChunk(StreamId(40), @protocol.encode_request_error(error).unwrap()),
      AbortSend(StreamId(50), 0),
    ]),
  )
  assert_eq(
    publisher.cancel_request(1UL),
    Ok([AbortSend(StreamId(40), 1UL), StopReceiving(StreamId(40), 1UL)]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionEndedNotice(InboundRequest::new(1UL, 40), {
        namespace_fields: [b"demo"],
        name: b"video",
      }),
    ),
  ])

  assert_eq(publisher.receive(SendCompleted(StreamId(50), Reset)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Stream(StreamSendFinishedNotice(50, Reset)),
  ])
}

///|
test "cancellation can supersede a pending UPDATE_FAILED PUBLISH_DONE on local PUBLISH" {
  let publisher = publisher_announced()
  let token = publisher
    .open_object_stream(StreamId(20), publisher_header(1, false))
    .unwrap().0
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50))).unwrap())
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(StreamData(StreamId(20), request_update_bytes(3, []))),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionUpdateRequestedNotice(
        InboundRequestUpdate::new(0, 3, 20),
        [],
        [],
      ),
    ),
  ])

  let error = @protocol.RequestErrorMessage::{
    code: 1,
    retry_interval: 0,
    reason: b"unsupported",
    redirect: b"",
  }
  assert_eq(
    publisher.reject_subscription_update(
      InboundRequestUpdate::new(0UL, 3UL, 20),
      error,
    ),
    Ok([
      SendChunk(StreamId(20), @protocol.encode_request_error(error).unwrap()),
      AbortSend(StreamId(50), 0),
    ]),
  )
  assert_eq(
    publisher.cancel_request(0UL),
    Ok([AbortSend(StreamId(20), 1UL), StopReceiving(StreamId(20), 1UL)]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      LocalSubscriptionEndedNotice(0UL, 20, {
        namespace_fields: [b"demo"],
        name: b"video",
      }),
    ),
  ])

  assert_eq(publisher.cancel_request(0UL), Ok([]))
  assert_eq(publisher.receive(SendCompleted(StreamId(50), Reset)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Stream(StreamSendFinishedNotice(50, Reset)),
  ])
}

///|
test "failed local update requires UPDATE_FAILED PUBLISH_DONE" {
  let subscriber = subscriber_started()
  let (update_id, _) = subscriber
    .update_subscription(RequestId(0), [forward_parameter(0)])
    .unwrap()
  let error = @protocol.RequestErrorMessage::{
    code: 1,
    retry_interval: 0,
    reason: b"unsupported",
    redirect: b"",
  }
  let done = @protocol.PublishDoneMessage::{
    code: 8,
    stream_count: 0,
    reason: b"",
  }
  let wire = @protocol.encode_request_error(error).unwrap() +
    @protocol.encode_publish_done(done).unwrap()
  assert_eq(
    subscriber.receive(StreamData(StreamId(30), wire)),
    Ok([SendFin(StreamId(30), b"")]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscriptionUpdateRejectedNotice(0, update_id, error)),
    Publish(PublishDoneNotice(0, done)),
  ])

  assert_eq(
    subscriber.update_subscription(RequestId(0), []),
    Err(SubscriptionNotAccepted),
  )
}

///|
test "UPDATE_FAILED PUBLISH_DONE counts an Object stream opened after rejection" {
  let publisher = publisher_started()
  let token = publisher
    .open_object_stream(StreamId(40), publisher_header(1, false))
    .unwrap().0
  ignore(
    publisher
    .receive(StreamData(StreamId(40), request_update_bytes(3, [])))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  let error = @protocol.RequestErrorMessage::{
    code: 1,
    retry_interval: 0,
    reason: b"unsupported",
    redirect: b"",
  }
  assert_eq(
    publisher.reject_subscription_update(
      InboundRequestUpdate::new(1UL, 3UL, 40),
      error,
    ),
    Ok([SendChunk(StreamId(40), @protocol.encode_request_error(error).unwrap())]),
  )
  let done = @protocol.PublishDoneMessage::{
    code: 8,
    stream_count: 1,
    reason: b"",
  }
  assert_eq(
    publisher.receive(StreamOpened(Object(token), StreamId(50))),
    Ok([
      AbortSend(StreamId(50), 0UL),
      SendFin(StreamId(40), @protocol.encode_publish_done(done).unwrap()),
    ]),
  )
  assert_eq(publisher.take_notices(), [Publish(PublishDoneNotice(1UL, done))])
}

///|
test "failed PUBLISH_DONE encode keeps the pending failure for retry" {
  let publisher = publisher_started()
  let stream = StreamId(40)
  let subscription = publisher.requests.published_subscription(stream).unwrap()
  subscription.pending_failure = Some({
    code: 8UL,
    stream_count: 0UL,
    reason: Bytes::make(2000, 0x61),
  })
  assert_eq(publisher.finish_failed_subscription(stream), [])
  assert_true(subscription.pending_failure is Some(_))
  let done = @protocol.PublishDoneMessage::{
    code: 8UL,
    stream_count: 0UL,
    reason: b"",
  }
  subscription.pending_failure = Some(done)
  assert_eq(publisher.finish_failed_subscription(stream), [
    SendFin(stream, @protocol.encode_publish_done(done).unwrap()),
  ])
  assert_true(subscription.pending_failure is None)
}

///|
test "Object stream opened after forwarding is paused counts toward later PUBLISH_DONE" {
  let publisher = publisher_started()
  let token = publisher
    .open_object_stream(StreamId(40), publisher_header(1, false))
    .unwrap().0
  let pause : Array[@protocol.MessageParameter] = [Forward(false)]
  ignore(
    publisher
    .receive(StreamData(StreamId(40), request_update_bytes(3, pause)))
    .unwrap(),
  )
  ignore(publisher.take_notices())
  ignore(
    publisher
    .accept_subscription_update(
      InboundRequestUpdate::new(1UL, 3UL, 40),
      update_ok(),
    )
    .unwrap(),
  )
  ignore(publisher.take_notices())
  assert_eq(
    publisher.receive(StreamOpened(Object(token), StreamId(50))),
    Ok([AbortSend(StreamId(50), 0UL)]),
  )
  let done = @protocol.PublishDoneMessage::{
    code: 3,
    stream_count: 1,
    reason: b"",
  }
  assert_eq(
    publisher.publish_done(StreamId(40), done.code, done.reason),
    Ok([SendFin(StreamId(40), @protocol.encode_publish_done(done).unwrap())]),
  )
  assert_eq(publisher.take_notices(), [Publish(PublishDoneNotice(1UL, done))])
}

///|
test "request FIN closes the update direction without ending the local PUBLISH subscription" {
  let publisher = publisher_announced()
  let forward_off = [forward_parameter(0)]
  assert_eq(
    publisher.receive(
      StreamData(StreamId(20), request_update_bytes(1, forward_off)),
    ),
    Ok([]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionUpdateRequestedNotice(
        InboundRequestUpdate::new(0, 1, 20),
        forward_off,
        forward_off,
      ),
    ),
  ])

  assert_eq(
    publisher.accept_subscription_update(
      InboundRequestUpdate::new(0UL, 1UL, 20),
      update_ok(),
    ),
    Ok([
      SendChunk(
        StreamId(20),
        @protocol.encode_request_ok(update_ok(), RequestUpdate).unwrap(),
      ),
    ]),
  )
  assert_eq(publisher.take_notices(), [
    Subscribe(
      PeerSubscriptionUpdateAcceptedNotice(
        InboundRequestUpdate::new(0, 1, 20),
        forward_off,
      ),
    ),
  ])

  let inbound = publisher_started()
  assert_eq(inbound.receive(InboundStreamFinished(StreamId(40))), Ok([]))
  assert_eq(
    inbound.open_object_stream(StreamId(40), publisher_header(1, false)),
    Ok(
      (
        ObjectStreamToken(0),
        [OpenStream(Unidirectional, Object(ObjectStreamToken(0)))],
      ),
    ),
  )
  assert_eq(
    inbound.receive(
      StreamData(StreamId(40), request_update_bytes(3, forward_off)),
    ),
    Ok([]),
  )
}

///|
test "datagrams route across aliases without ordered object ID state" {
  let subscriber = subscriber_started()
  let track_b = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"audio",
  }
  let (request_b, actions) = subscriber.subscribe_track(track_b).unwrap()
  assert_eq(request_b, RequestId(2UL))
  assert_eq(actions, [OpenStream(Bidirectional, Request(2))])
  ignore(subscriber.receive(StreamOpened(Request(2), StreamId(31))).unwrap())
  ignore(subscriber.take_notices())
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(31),
        @protocol.encode_subscribe_ok({
          track_alias: 2,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(LocalSubscribeEstablishedNotice(2, 2)),
  ])

  let late_a = update_datagram(1, 9, b"a9")
  let early_b = update_datagram(2, 0, b"b0")
  let reordered_a = update_datagram(1, 3, b"a3")
  assert_eq(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(late_a).unwrap()),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Datagram(
      ObjectDatagramReceivedNotice(
        0,
        { namespace_fields: [b"demo"], name: b"video", },
        late_a,
      ),
    ),
  ])

  assert_eq(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(early_b).unwrap()),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Datagram(ObjectDatagramReceivedNotice(2, track_b, early_b)),
  ])

  assert_eq(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(late_a).unwrap()),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Datagram(
      ObjectDatagramReceivedNotice(
        0,
        { namespace_fields: [b"demo"], name: b"video", },
        late_a,
      ),
    ),
  ])

  assert_eq(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(reordered_a).unwrap()),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Datagram(
      ObjectDatagramReceivedNotice(
        0,
        { namespace_fields: [b"demo"], name: b"video", },
        reordered_a,
      ),
    ),
  ])
}

///|
test "datagram object notices preserve forwarding mode, status, properties, and priority" {
  let subscriber = subscriber_started()
  let normal_with_properties = @protocol.ObjectDatagram::{
    track_alias: 1,
    group_id: 7,
    object_id: 4,
    publisher_priority: None,
    end_of_group: false,
    properties: b"\x02\x2a",
    status: Normal,
    payload: b"payload",
  }
  let group_end = @protocol.ObjectDatagram::{
    track_alias: 1,
    group_id: 7,
    object_id: 5,
    publisher_priority: Some(9),
    end_of_group: true,
    properties: b"",
    status: Normal,
    payload: b"last in group",
  }
  let end_of_group = @protocol.ObjectDatagram::{
    track_alias: 1,
    group_id: 7,
    object_id: 6,
    publisher_priority: None,
    end_of_group: false,
    properties: b"",
    status: EndOfGroup,
    payload: b"",
  }
  let end_of_track = @protocol.ObjectDatagram::{
    track_alias: 1,
    group_id: 7,
    object_id: 0,
    publisher_priority: None,
    end_of_group: false,
    properties: b"",
    status: EndOfTrack,
    payload: b"",
  }
  for
    datagram in [normal_with_properties, group_end, end_of_group, end_of_track] {
    assert_eq(
      subscriber.receive(
        DatagramReceived(@protocol.encode_object_datagram(datagram).unwrap()),
      ),
      Ok([]),
    )
    assert_eq(subscriber.take_notices(), [
      Datagram(
        ObjectDatagramReceivedNotice(
          0,
          { namespace_fields: [b"demo"], name: b"video", },
          datagram,
        ),
      ),
    ])
  }
}

///|
test "datagrams do not count toward PUBLISH_DONE and can arrive while streams drain" {
  let datagram_only = subscriber_started()
  let object = update_datagram(1, 4, b"datagram")
  assert_eq(
    datagram_only.receive(
      DatagramReceived(@protocol.encode_object_datagram(object).unwrap()),
    ),
    Ok([]),
  )
  assert_eq(datagram_only.take_notices(), [
    Datagram(
      ObjectDatagramReceivedNotice(
        0,
        { namespace_fields: [b"demo"], name: b"video", },
        object,
      ),
    ),
  ])

  let empty_done = @protocol.PublishDoneMessage::{
    code: 3,
    stream_count: 0,
    reason: b"",
  }
  assert_eq(
    datagram_only.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_publish_done(empty_done).unwrap(),
      ),
    ),
    Ok([SendFin(StreamId(30), b"")]),
  )
  assert_eq(datagram_only.take_notices(), [
    Publish(PublishDoneNotice(0, empty_done)),
  ])

  assert_eq(
    datagram_only.receive(
      DatagramReceived(@protocol.encode_object_datagram(object).unwrap()),
    ),
    Ok([]),
  )

  let mixed = subscriber_started()
  let header = @protocol.SubgroupHeader::{
    track_alias: 1,
    group_id: 8,
    subgroup_id_mode: Zero,
    publisher_priority: None,
    end_of_group: false,
    first_object: true,
    has_properties: false,
  }
  assert_eq(
    mixed.receive(InboundStreamStarted(StreamId(41), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    mixed.receive(
      StreamData(
        StreamId(41),
        @protocol.encode_subgroup_stream(header, [
          { object_id: 0, status: Normal, properties: b"", payload: b"stream", },
        ]).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(mixed.take_notices(), [
    Object(
      ObjectReceivedNotice(
        0,
        41,
        { namespace_fields: [b"demo"], name: b"video", },
        header,
        [{ object_id: 0, status: Normal, properties: b"", payload: b"stream", }],
      ),
    ),
  ])

  let mixed_done = @protocol.PublishDoneMessage::{
    code: 3,
    stream_count: 1,
    reason: b"",
  }
  assert_eq(
    mixed.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_publish_done(mixed_done).unwrap(),
      ),
    ),
    Ok([SendFin(StreamId(30), b"")]),
  )
  assert_eq(
    mixed.receive(
      DatagramReceived(@protocol.encode_object_datagram(object).unwrap()),
    ),
    Ok([]),
  )
  assert_eq(mixed.take_notices(), [
    Datagram(
      ObjectDatagramReceivedNotice(
        0,
        { namespace_fields: [b"demo"], name: b"video", },
        object,
      ),
    ),
  ])

  assert_eq(mixed.receive(InboundStreamFinished(StreamId(41))), Ok([]))
  assert_eq(mixed.take_notices(), [
    Object(ObjectStreamFinishedNotice(0, 41)),
    Publish(PublishDoneNotice(0, mixed_done)),
  ])
}

///|
test "object datagram sending reports local capability and maximum length" {
  let publisher = publisher_started()
  let datagram = update_datagram(1, 2, b"payload")
  let encoded = @protocol.encode_object_datagram(datagram).unwrap()
  assert_eq(
    publisher.receive(
      DatagramSendCapabilityChanged(enabled=false, max_length=0),
    ),
    Ok([]),
  )
  assert_eq(
    publisher.send_object_datagram(StreamId(40), datagram),
    Err(DatagramSendUnavailable),
  )
  assert_eq(
    publisher.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=encoded.length()),
    ),
    Ok([]),
  )
  assert_eq(
    publisher.send_object_datagram(StreamId(40), datagram),
    Ok((0UL, [SendDatagram(DatagramToken(0UL), encoded)])),
  )
  assert_eq(publisher.take_notices(), [
    Datagram(DatagramQueuedNotice(DatagramToken(0UL))),
  ])

  assert_eq(
    publisher.receive(
      DatagramSendCapabilityChanged(
        enabled=true,
        max_length=encoded.length() - 1,
      ),
    ),
    Ok([]),
  )
  assert_eq(
    publisher.send_object_datagram(StreamId(40), datagram),
    Err(DatagramTooLarge(encoded.length(), encoded.length() - 1)),
  )
}

///|
test "datagram send failure reports its token without closing the session" {
  let publisher = publisher_started()
  let datagram = update_datagram(1, 2, b"payload")
  let encoded = @protocol.encode_object_datagram(datagram).unwrap()
  assert_eq(
    publisher.receive(
      DatagramSendCapabilityChanged(enabled=true, max_length=encoded.length()),
    ),
    Ok([]),
  )
  assert_eq(publisher.max_datagram_length(), encoded.length())
  let (token, actions) = publisher
    .send_object_datagram(StreamId(40), datagram)
    .unwrap()
  assert_eq(token, 0UL)
  assert_eq(actions, [SendDatagram(DatagramToken(0UL), encoded)])
  assert_eq(publisher.take_notices(), [
    Datagram(DatagramQueuedNotice(DatagramToken(0UL))),
  ])
  assert_eq(publisher.receive(DatagramSendFailed(token, Unavailable)), Ok([]))
  assert_eq(publisher.take_notices(), [
    Datagram(DatagramLocalWriteFailedNotice(token, Unavailable)),
  ])

  assert_eq(publisher.state(), Active)
  assert_eq(
    publisher.send_object_datagram(StreamId(40), datagram).unwrap().0,
    1UL,
  )
}

///|
test "datagram-only publisher completion reports zero opened Object streams" {
  let publisher = publisher_started()
  let datagram = update_datagram(1, 2, b"payload")
  assert_eq(
    publisher.send_object_datagram(StreamId(40), datagram),
    Ok(
      (
        0UL,
        [
          SendDatagram(
            DatagramToken(0UL),
            @protocol.encode_object_datagram(datagram).unwrap(),
          ),
        ],
      ),
    ),
  )
  assert_eq(publisher.take_notices(), [
    Datagram(DatagramQueuedNotice(DatagramToken(0UL))),
  ])

  let done = @protocol.PublishDoneMessage::{
    code: 3,
    stream_count: 0,
    reason: b"",
  }
  assert_eq(
    publisher.publish_done(StreamId(40), done.code, done.reason),
    Ok([SendFin(StreamId(40), @protocol.encode_publish_done(done).unwrap())]),
  )
  assert_eq(publisher.take_notices(), [Publish(PublishDoneNotice(1, done))])
}

///|
test "PUBLISH_STATE_NOTIFY updates subscription parameters without a response" {
  let subscriber = client_session_ready()
  let track = client_track(b"video")
  let (request_id, _) = subscriber.subscribe_track(track).unwrap()
  ignore(subscriber.receive(StreamOpened(Request(request_id), StreamId(20))))
  ignore(subscriber.take_notices())
  ignore(
    subscriber.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_subscribe_ok({
          track_alias: 1UL,
          parameters: [],
          properties: b"",
        }).unwrap(),
      ),
    ),
  )
  ignore(subscriber.take_notices())
  let notify = @protocol.PublishStateNotifyMessage::{
    parameters: [LargestObject(5UL, 300UL)],
  }
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_publish_state_notify(notify).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Publish(PublishStateNotifyReceivedNotice(request_id, notify)),
  ])
}
