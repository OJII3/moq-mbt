///|
test "GOAWAY, pending update, cancellation, and late object events stay ordered" {
  let subscriber = subscriber_started()
  let forward_off = [forward_parameter(0)]
  let (update_id, actions) = subscriber
    .update_subscription(RequestId(0), forward_off)
    .unwrap()
  assert_eq(update_id, RequestId(2UL))
  assert_eq(actions, [
    SendChunk(StreamId(30), request_update_bytes(update_id, forward_off)),
  ])

  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(11),
        client_goaway_control(2UL, 100UL, b"moqt://next"),
      ),
    ),
    Ok([]),
  )
  assert_eq(subscriber.take_notices(), [
    Control(
      ControlMessageReceivedNotice(
        GoAway({ uri: b"moqt://next", timeout_ms: 100UL, }),
      ),
    ),
    Control(ControlGoAwayReceivedNotice(b"moqt://next", 100UL)),
  ])

  assert_eq(subscriber.state(), Draining)

  let datagram = update_datagram(1, 7, b"in-flight")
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
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(datagram).unwrap()),
    ),
    Ok([]),
  )

  assert_eq(
    subscriber.send_goaway({ uri: b"", timeout_ms: 0UL, }),
    Ok([SendChunk(StreamId(10), client_goaway_control(1UL, 0UL, b""))]),
  )
  assert_eq(
    subscriber.cancel_request(0UL),
    Ok([AbortSend(StreamId(30), 1UL), StopReceiving(StreamId(30), 1UL)]),
  )
  assert_eq(subscriber.take_notices(), [
    Subscribe(
      LocalSubscriptionEndedNotice(0, 30, {
        namespace_fields: [b"demo"],
        name: b"video",
      }),
    ),
  ])

  assert_eq(
    subscriber.receive(
      DatagramReceived(@protocol.encode_object_datagram(datagram).unwrap()),
    ),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(InboundStreamStarted(StreamId(40), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    subscriber.receive(
      StreamData(
        StreamId(40),
        @protocol.encode_subgroup_stream(subscriber_header(1, true), [
          subscriber_frame(0, b"late"),
        ]).unwrap(),
      ),
    ),
    Ok([StopReceiving(StreamId(40), 1UL)]),
  )
  assert_eq(subscriber.receive(InboundStreamFinished(StreamId(40))), Ok([]))
  assert_eq(subscriber.cancel_request(0UL), Ok([]))
}

///|
test "Datagram send completion is separate from peer Object delivery" {
  let publisher = publisher_started()
  let object = update_datagram(1, 7, b"peer-sample")
  assert_eq(
    publisher.send_object_datagram(StreamId(20), object),
    Ok(
      (
        0UL,
        [
          SendDatagram(
            DatagramToken(0UL),
            @protocol.encode_object_datagram(object).unwrap(),
          ),
        ],
      ),
    ),
  )
  assert_eq(publisher.take_notices(), [
    Datagram(DatagramQueuedNotice(DatagramToken(0UL))),
  ])

  assert_eq(publisher.receive(DatagramSendComplete(DatagramToken(0UL))), Ok([]))

  let peer = subscriber_started()
  assert_eq(
    peer.receive(
      DatagramReceived(@protocol.encode_object_datagram(object).unwrap()),
    ),
    Ok([]),
  )
  assert_eq(peer.take_notices(), [
    Datagram(
      ObjectDatagramReceivedNotice(
        0,
        { namespace_fields: [b"demo"], name: b"video", },
        object,
      ),
    ),
  ])
}
