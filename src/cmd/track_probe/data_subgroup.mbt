///|
let interop_data_subgroup_tuple : Array[String] = [
  "moq-test-00", "0", "0", "0", "2", "4", "5", "64", "32", "2", "1", "1", "0", "-1",
  "-1", "0",
]

///|
fn interop_run_id() -> String {
  let generator = @random.Rand()
  let digits = b"0123456789abcdef"
  let encoded : Array[Byte] = []
  for _ in 0..<16 {
    let value = generator.uint(limit=256).reinterpret_as_int()
    encoded.push(digits[value / 16])
    encoded.push(digits[value % 16])
  }
  @utf8.decode_lossy(Bytes::from_array(encoded))
}

///|
fn interop_data_payload(length : Int32) -> Bytes {
  let payload : Array[Byte] = []
  for _ in 0..<length {
    payload.push(b't')
  }
  Bytes::from_array(payload)
}

///|
fn interop_bytes_are(bytes : Bytes, expected : Byte) -> Bool {
  for byte in bytes {
    if byte != expected {
      return false
    }
  }
  true
}

///|
fn interop_pace(milliseconds : UInt64) -> Unit {
  let deadline = @env.now() + milliseconds
  while @env.now() < deadline {
    ()
  }
}

///|
fn interop_finished_streams(
  notices : Array[@session.SessionNotice],
) -> Int32 raise {
  let mut finished = 0
  for notice in notices {
    match notice {
      Stream(ObjectStreamSendFinishedNotice(_)) => finished += 1
      Lifecycle(SessionEndedNotice(end)) =>
        fail("relay ended the publisher session: \{end.to_repr()}")
      _ => ()
    }
  }
  finished
}

///|
priv struct DataSubgroupObservation {
  lengths : Map[UInt64, Int32]
  mut count : Int32
  mut established : Bool
  mut done : @protocol.PublishDoneMessage?
}

///|
fn DataSubgroupObservation::new() -> DataSubgroupObservation {
  { lengths: {}, count: 0, established: false, done: None, }
}

///|
/// Draft 22 §9.9: PUBLISH_DONE can arrive before late-arriving objects.
fn DataSubgroupObservation::delivery_complete(
  self : DataSubgroupObservation,
) -> Bool {
  self.done is Some(_) && self.count == 15
}

///|
fn DataSubgroupObservation::observe_notices(
  self : DataSubgroupObservation,
  notices : Array[@session.SessionNotice],
  subscription : UInt64,
) -> Unit raise {
  for notice in notices {
    match notice {
      Subscribe(LocalSubscribeEstablishedNotice(id, _)) if id.to_uint64() ==
        subscription => self.established = true
      Subscribe(LocalSubscribeRejectedNotice(id, error)) if id.to_uint64() ==
        subscription => fail("SUBSCRIBE rejected: \{error.to_repr()}")
      Object(ObjectReceivedNotice(id, _, _, header, frames)) if id.to_uint64() ==
        subscription => self.observe(header, frames)
      Datagram(ObjectDatagramReceivedNotice(id, _, _)) if id.to_uint64() ==
        subscription => fail("received an unexpected object datagram")
      Publish(PublishDoneNotice(id, done)) if id.to_uint64() == subscription => {
        guard done.code == 2UL else {
          fail("PUBLISH_DONE used code \{done.code}; expected TRACK_ENDED (2)")
        }
        self.done = Some(done)
      }
      Lifecycle(SessionEndedNotice(end)) =>
        fail("relay ended the subscriber session: \{end.to_repr()}")
      _ => ()
    }
  }
}

///|
fn DataSubgroupObservation::observe(
  self : DataSubgroupObservation,
  header : @protocol.SubgroupHeader,
  frames : Array[@protocol.SubgroupFrame],
) -> Unit raise {
  match header.subgroup_id_mode {
    Zero => ()
    Explicit(0UL) => ()
    _ => fail("object stream used a subgroup other than 0")
  }
  let priority = match header.publisher_priority {
    Some(value) => value
    None => 128
  }
  guard priority == 128 else {
    fail("object stream used publisher priority \{priority}; expected 128")
  }
  // Draft 22 §11.1.1: END_OF_TRACK marks a Location with no Objects at or
  // after it; moq-interop-runner data-plane rules exclude non-Normal status
  // Objects from data-object counts.
  if header.group_id > 2UL &&
    !(frames.length() == 1 && frames[0].status == EndOfTrack) {
    fail("received group \{header.group_id}; expected groups 0 through 2")
  }
  for index in 0..<frames.length() {
    let frame = frames[index]
    if frame.status == EndOfTrack {
      guard index + 1 == frames.length() else {
        fail("END_OF_TRACK was not the final object on its stream")
      }
      guard header.group_id > 2UL ||
        (header.group_id == 2UL && frame.object_id > 4UL) else {
        fail("END_OF_TRACK was placed at or before the final expected object")
      }
      guard frame.payload.is_empty() && frame.properties.is_empty() else {
        fail("END_OF_TRACK carried a payload or properties")
      }
      return
    }
    guard header.group_id < 3UL else {
      fail("received group \{header.group_id}; expected groups 0 through 2")
    }
    guard frame.object_id < 5UL else {
      fail("received object \{frame.object_id}; expected objects 0 through 4")
    }
    let key = header.group_id * 5UL + frame.object_id
    guard self.lengths.get(key) is None else {
      fail(
        "received group \{header.group_id} object \{frame.object_id} more than once",
      )
    }
    let expected_length = if frame.object_id == 0UL { 64 } else { 32 }
    guard frame.payload.length() == expected_length else {
      fail(
        "group \{header.group_id} object \{frame.object_id} has \{frame.payload.length()} bytes; expected \{expected_length}",
      )
    }
    guard interop_bytes_are(frame.payload, b't') else {
      fail(
        "group \{header.group_id} object \{frame.object_id} has an unexpected payload",
      )
    }
    self.lengths[key] = expected_length
    self.count += 1
  }
}

///|
fn interop_accept_data_subscription(
  peer : LifecyclePeer,
  request : @session.InboundRequest,
) -> Unit raise {
  let (_, notices, _) = drive_session_result(
    peer.operations.accept_subscription(request),
    peer.driver,
  )
  for notice in notices {
    match notice {
      Lifecycle(SessionEndedNotice(end)) =>
        fail("relay ended the publisher session: \{end.to_repr()}")
      _ => ()
    }
  }
}

///|
fn interop_publish_data_subgroup(
  peer : LifecyclePeer,
  subscription_stream : @session.StreamId,
) -> Unit raise {
  let mut finished = 0
  for group_id in 0..<3 {
    let (writer, open_notices, _) = match
      peer.operations.open_object_group(
        subscription_stream,
        group_id.to_uint64(),
      ) {
      Ok(writer) => {
        let (notices, opened) = take_driver_events(peer.driver)
        (writer, notices, opened)
      }
      Err(error) => fail("could not open a subgroup stream: \{error.message()}")
    }
    finished += interop_finished_streams(open_notices)
    for object_id in 0..<5 {
      let length = if object_id == 0 { 64 } else { 32 }
      let (_, _, _) = drive_session_result(
        writer.send(interop_data_payload(length)),
        peer.driver,
      )
      interop_pace(2UL)
    }
    let (_, finish_notices, _) = drive_session_result(
      writer.finish(),
      peer.driver,
    )
    finished += interop_finished_streams(finish_notices)
  }
  let deadline = @env.now() + 2000UL
  while finished < 3 && @env.now() < deadline {
    finished += interop_finished_streams(lifecycle_poll(peer, 10))
  }
  guard finished == 3 else {
    fail("timed out waiting for the subgroup streams to finish")
  }
  let (_, notices, _) = drive_session_result(
    peer.operations.publish_done(subscription_stream, 2UL, b""),
    peer.driver,
  )
  for notice in notices {
    match notice {
      Publish(PublishDoneNotice(_, done)) => {
        guard done.code == 2UL else {
          fail("PUBLISH_DONE used code \{done.code}; expected TRACK_ENDED (2)")
        }
        guard done.stream_count == 3UL else {
          fail("PUBLISH_DONE reported \{done.stream_count} streams; expected 3")
        }
      }
      Lifecycle(SessionEndedNotice(end)) =>
        fail("relay ended the publisher session: \{end.to_repr()}")
      _ => ()
    }
  }
}

///|
fn interop_data_subgroup_basic(context : InteropContext) -> Unit raise {
  let setup_deadline = @env.now() + 5000UL
  let run_id = interop_run_id()
  let routing_prefix = @protocol.TrackNamespace::{
    fields: [b"moq-test", b"data-subgroup-basic", @utf8.encode(run_id)],
  }
  let namespace_fields = routing_prefix.fields.copy()
  for field in interop_data_subgroup_tuple {
    namespace_fields.push(@utf8.encode(field))
  }
  let track = @protocol.TrackName::{ namespace_fields, name: b"track", }

  let publisher = context.connect("publisher")
  defer publisher.client.close()
  let (publication, notices, _) = drive_session_result_with_context(
    publisher.operations.publish_namespace(routing_prefix, []),
    publisher.driver,
    "could not publish the namespace",
  )
  let publication = publication.to_uint64()
  interop_wait_namespace_accepted(publisher, publication, notices, 5000UL)

  let subscriber = context.connect("subscriber")
  defer subscriber.client.close()
  let (subscription, notices, _) = drive_session_result_with_context(
    subscriber.operations.subscribe_track(track, parameters=[
      { kind: 0x22UL, value: Byte(1), },
    ]),
    subscriber.driver,
    "could not subscribe",
  )
  let subscription = subscription.to_uint64()
  let observation = DataSubgroupObservation::new()
  observation.observe_notices(notices, subscription)

  let mut subscription_stream : @session.StreamId? = None
  let mut published = false
  let mut delivery_deadline = setup_deadline
  while !published && @env.now() < setup_deadline {
    if subscription_stream is None {
      for notice in lifecycle_poll(publisher, 10) {
        match notice {
          Subscribe(
            PeerSubscriptionRequestedNotice(request, subscribed_track, _),
          ) => {
            guard subscribed_track == track else {
              fail(
                "upstream SUBSCRIBE used \{subscribed_track.to_display_string()}; expected the 19-field namespace",
              )
            }
            interop_accept_data_subscription(publisher, request)
            subscription_stream = Some(request.stream())
          }
          Lifecycle(SessionEndedNotice(end)) =>
            fail("relay ended the publisher session: \{end.to_repr()}")
          _ => ()
        }
      }
    }
    observation.observe_notices(lifecycle_poll(subscriber, 10), subscription)
    if observation.established {
      match subscription_stream {
        Some(stream) => {
          delivery_deadline = @env.now() + 10000UL
          interop_publish_data_subgroup(publisher, stream)
          published = true
        }
        None => ()
      }
    }
  }
  guard observation.established else {
    fail("timed out waiting for SUBSCRIBE_OK")
  }
  guard published else { fail("timed out waiting for the upstream SUBSCRIBE") }
  while @env.now() < delivery_deadline && !observation.delivery_complete() {
    observation.observe_notices(lifecycle_poll(subscriber, 10), subscription)
  }
  match observation.done {
    Some(_) => ()
    None =>
      fail(
        "timed out waiting for PUBLISH_DONE after \{observation.count} objects",
      )
  }
  guard observation.count == 15 else {
    fail(
      "timed out waiting for the object set after PUBLISH_DONE: subscriber received \{observation.count} objects; expected 15",
    )
  }
  for group_id in 0..<3 {
    for object_id in 0..<5 {
      let key = group_id.to_uint64() * 5UL + object_id.to_uint64()
      guard observation.lengths.get(key) is Some(_) else {
        fail("missing group \{group_id} object \{object_id}")
      }
    }
  }
}
