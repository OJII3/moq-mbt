///|
priv struct LifecyclePeer {
  client : @transport.Connection
  operations : @driver.SessionOperations
  driver : @transport.QuicSessionDriver[@transport.Connection]
  closed_streams : Map[Int64, Bool]
}

///|
priv enum LifecycleStage {
  Subscribed
  ForwardingPaused
  TrackBGroup0
  ForwardingResumed
  TrackAGroup0
  TrackACancelled
  TrackBGroup1
  TrackBFinished
}

///|
priv struct LifecycleState {
  publish_a : UInt64
  publish_b : UInt64
  publish_stream_b : Int64
  subscribe_a : UInt64
  subscribe_b : UInt64
  subscribe_stream_a : Int64
  mut alias_a : UInt64?
  mut alias_b : UInt64?
  mut update_off : UInt64?
  mut update_on : UInt64?
  mut subscribed_a : Bool
  mut subscribed_b : Bool
  mut update_off_accepted : Bool
  mut update_on_accepted : Bool
  mut received_a0 : Bool
  mut received_b0 : Bool
  mut received_b1 : Bool
  mut finished_a0 : Bool
  mut finished_b0 : Bool
  mut finished_b1 : Bool
  mut cancelled_a : Bool
  mut cancel_transport_closed : Bool
  mut finished_a_streams : UInt64
  mut finished_b_streams : UInt64
  mut done_b_sent : Bool
  mut done_b_send_completed : Bool
  mut done_b_received : Bool
  object_stream_requests : Map[Int64, UInt64]
  eot_groups_b : Map[UInt64, Bool]
}

///|
fn LifecycleState::reached(
  self : LifecycleState,
  stage : LifecycleStage,
) -> Bool {
  match stage {
    Subscribed => self.subscribed_a && self.subscribed_b
    ForwardingPaused => self.update_off_accepted
    TrackBGroup0 =>
      self.received_b0 && self.finished_b0 && self.finished_b_streams >= 1UL
    ForwardingResumed => self.update_on_accepted
    TrackAGroup0 =>
      self.received_a0 && self.finished_a0 && self.finished_a_streams >= 1UL
    TrackACancelled => self.cancelled_a && self.cancel_transport_closed
    TrackBGroup1 =>
      self.received_b1 && self.finished_b1 && self.finished_b_streams >= 2UL
    TrackBFinished => self.done_b_received && self.done_b_send_completed
  }
}

///|
fn lifecycle_track(name : String) -> @protocol.TrackName {
  { namespace_fields: [@utf8.encode("interop")], name: @utf8.encode(name), }
}

///|
fn lifecycle_request_stream(
  opened : Array[(@session.StreamPurpose, Int64)],
  request_id : UInt64,
) -> Int64 raise {
  for (purpose, stream) in opened {
    match purpose {
      Request(opened_id) if opened_id.to_uint64() == request_id => return stream
      _ => ()
    }
  }
  fail("request stream was not opened")
}

///|
fn lifecycle_poll(
  peer : LifecyclePeer,
  timeout_ms : Int32,
) -> Array[@session.SessionNotice] raise {
  let event = peer.client.next_event(timeout_ms)
  match event {
    AllocationFailed => fail("transport allocation failed")
    Connected => return []
    StreamClosed(stream) => {
      peer.closed_streams[stream.to_int64()] = true
      return []
    }
    StreamDropped(stream, _) => {
      peer.closed_streams[stream.to_int64()] = true
      return []
    }
    DatagramSendStateChanged(_, send_state) if !send_state.is_final() =>
      return []
    _ => ()
  }
  let (notices, _) = drive_probe_transport_event(peer.driver, event)
  notices
}

///|
fn LifecycleState::observe_publisher(
  self : LifecycleState,
  peer : LifecyclePeer,
  notices : Array[@session.SessionNotice],
) -> Unit raise {
  for notice in notices {
    match notice {
      Publish(LocalPublishRejectedNotice(_, _)) => fail("PUBLISH rejected")
      Subscribe(PeerSubscriptionUpdateRequestedNotice(update, _, _)) => {
        let request_id = update.request_id()
        guard request_id.to_uint64() == self.publish_a ||
          request_id.to_uint64() == self.publish_b else {
          fail("subscription update targeted an unknown lifecycle track")
        }
        let response = @protocol.RequestOkMessage::{
          parameters: [],
          properties: [],
        }
        let (_, update_notices, _) = drive_session_result(
          peer.operations.accept_subscription_update(update, response),
          peer.driver,
        )
        for update_notice in update_notices {
          match update_notice {
            Subscribe(PeerSubscriptionUpdateAcceptedNotice(_, _)) =>
              println("PUBLISH subscription update accepted")
            _ => ()
          }
        }
      }
      Stream(ObjectStreamSendFinishedNotice(stream)) =>
        match self.object_stream_requests.get(stream.to_int64()) {
          Some(request_id) if request_id == self.publish_a =>
            self.finished_a_streams = self.finished_a_streams + 1UL
          Some(request_id) if request_id == self.publish_b =>
            self.finished_b_streams = self.finished_b_streams + 1UL
          _ => fail("unknown lifecycle object stream finished")
        }
      Stream(StreamSendFinishedNotice(stream, completion)) if self.done_b_sent &&
        stream.to_int64() == self.publish_stream_b => {
        guard completion == Sent else {
          fail("track B PUBLISH_DONE send was canceled")
        }
        if !peer.driver.has_pending_sends(stream.to_int64()) {
          self.done_b_send_completed = true
        }
      }
      Publish(PublishDoneNotice(request_id, done)) if request_id.to_uint64() ==
        self.publish_b => {
        guard done.stream_count == 2UL else {
          fail("track B PUBLISH_DONE reported an unexpected stream count")
        }
      }
      Lifecycle(SessionEndedNotice(_)) => fail("publisher session ended")
      _ => ()
    }
  }
}

///|
fn wait_lifecycle_publishes(
  publisher : LifecyclePeer,
  publish_a : UInt64,
  publish_b : UInt64,
) -> Unit raise {
  let mut accepted_a = false
  let mut accepted_b = false
  let deadline = @env.now() + 30000UL
  while !(accepted_a && accepted_b) && @env.now() < deadline {
    for notice in lifecycle_poll(publisher, 20) {
      match notice {
        Publish(LocalPublishAcceptedNotice(request_id, _, _)) if request_id.to_uint64() ==
          publish_a => accepted_a = true
        Publish(LocalPublishAcceptedNotice(request_id, _, _)) if request_id.to_uint64() ==
          publish_b => accepted_b = true
        Subscribe(PeerSubscriptionUpdateRequestedNotice(update, _, _)) => {
          let response = @protocol.RequestOkMessage::{
            parameters: [],
            properties: b"",
          }
          ignore(
            drive_session_result(
              publisher.operations.accept_subscription_update(update, response),
              publisher.driver,
            ),
          )
        }
        Publish(LocalPublishRejectedNotice(_, _)) => fail("PUBLISH rejected")
        Lifecycle(SessionEndedNotice(_)) => fail("publisher session ended")
        _ => ()
      }
    }
  }
  guard accepted_a && accepted_b else {
    fail("timed out waiting for both REQUEST_OK responses")
  }
}

///|
fn LifecycleState::observe_subscriber(
  self : LifecycleState,
  notices : Array[@session.SessionNotice],
) -> Unit raise {
  for notice in notices {
    match notice {
      Subscribe(LocalSubscribeEstablishedNotice(request_id, track_alias_value)) if request_id.to_uint64() ==
        self.subscribe_a => {
        self.alias_a = Some(track_alias_value.to_uint64())
        self.subscribed_a = true
        eprintln("SUBSCRIBE track A accepted (alias \{track_alias_value})")
      }
      Subscribe(LocalSubscribeEstablishedNotice(request_id, track_alias_value)) if request_id.to_uint64() ==
        self.subscribe_b => {
        self.alias_b = Some(track_alias_value.to_uint64())
        self.subscribed_b = true
        eprintln("SUBSCRIBE track B accepted (alias \{track_alias_value})")
      }
      Subscribe(LocalSubscribeRejectedNotice(_, _)) =>
        fail("SUBSCRIBE rejected")
      Subscribe(LocalSubscriptionUpdateAcceptedNotice(request_id, update_id, _)) if request_id.to_uint64() ==
        self.subscribe_a =>
        if self.update_off == Some(update_id.to_uint64()) {
          self.update_off_accepted = true
          println("REQUEST_UPDATE FORWARD=0 accepted")
        } else if self.update_on == Some(update_id.to_uint64()) {
          self.update_on_accepted = true
          println("REQUEST_UPDATE FORWARD=1 accepted")
        } else {
          fail("unexpected track A update response")
        }
      Subscribe(LocalSubscriptionUpdateRejectedNotice(_, _, _)) =>
        fail("REQUEST_UPDATE rejected")
      Object(ObjectReceivedNotice(request_id, _, _, header, frames)) => {
        let is_a = request_id.to_uint64() == self.subscribe_a
        let track_alias_value = if is_a {
          self.alias_a.unwrap()
        } else if request_id.to_uint64() == self.subscribe_b {
          self.alias_b.unwrap()
        } else {
          fail("Object arrived on an unknown subscription")
        }
        guard header.track_alias == track_alias_value else {
          fail("lifecycle Object alias did not match")
        }
        guard !frames.is_empty() else { fail("lifecycle Object had no frames") }
        let mut normal_frames = 0
        for index in 0..<frames.length() {
          if !is_a &&
            stream_frame_is_end_of_track(
              frames,
              index,
              header.group_id,
              1UL,
              0UL,
            ) {
            self.eot_groups_b[header.group_id] = true
            continue
          }
          let frame = frames[index]
          guard frame.object_id == 0UL &&
            frame.status == Normal &&
            frame.properties.is_empty() else {
            fail("lifecycle Object fields did not match")
          }
          normal_frames += 1
          guard normal_frames == 1 else {
            fail("lifecycle Object frame count did not match")
          }
          match (is_a, header.group_id) {
            (true, 0UL) => {
              guard frame.payload == @utf8.encode("lifecycle-a-group-0") else {
                fail("track A group 0 payload did not match")
              }
              self.received_a0 = true
              println("Received track A group 0 after forwarding resumed")
            }
            (false, 0UL) => {
              guard frame.payload == @utf8.encode("lifecycle-b-group-0") else {
                fail("track B group 0 payload did not match")
              }
              self.received_b0 = true
              println("Received track B group 0 while track A was paused")
            }
            (false, 1UL) => {
              guard frame.payload == @utf8.encode("lifecycle-b-group-1") else {
                fail("track B group 1 payload did not match")
              }
              self.received_b1 = true
              println("Received track B group 1 after track A cancellation")
            }
            _ => fail("received an unexpected lifecycle Object")
          }
        }
      }
      Object(GroupFinishedNotice(request_id, group_id)) =>
        match (request_id.to_uint64(), group_id) {
          (id, 0UL) if id == self.subscribe_a => self.finished_a0 = true
          (id, 0UL) if id == self.subscribe_b => self.finished_b0 = true
          (id, 1UL) if id == self.subscribe_b =>
            if self.received_b1 {
              self.finished_b1 = true
            } else if self.eot_groups_b.get(group_id) is None {
              fail("received an unexpected lifecycle Group end")
            }
          (id, group_id) if id == self.subscribe_b && group_id > 1UL =>
            if self.eot_groups_b.get(group_id) is None {
              fail("received an unexpected lifecycle Group end")
            }
          _ => fail("received an unexpected lifecycle Group end")
        }
      Subscribe(LocalSubscriptionEndedNotice(request_id, _, _)) if request_id.to_uint64() ==
        self.subscribe_a => {
        self.cancelled_a = true
        println("Track A subscription cancelled")
      }
      Publish(PublishDoneNotice(request_id, done)) if request_id.to_uint64() ==
        self.subscribe_b => {
        guard done.stream_count == 2UL else {
          fail("track B PUBLISH_DONE reported an unexpected stream count")
        }
        self.done_b_received = true
        println("Verified track B PUBLISH_DONE (2 object streams)")
      }
      Lifecycle(SessionEndedNotice(end)) =>
        fail("subscriber session ended: \{end.to_repr()}")
      _ => ()
    }
  }
}

///|
fn wait_lifecycle_stage(
  publisher : LifecyclePeer,
  subscriber : LifecyclePeer,
  state : LifecycleState,
  stage : LifecycleStage,
) -> Unit raise {
  let deadline = @env.now() + 30000UL
  while !state.reached(stage) && @env.now() < deadline {
    state.observe_publisher(publisher, lifecycle_poll(publisher, 20))
    if !state.reached(stage) {
      state.observe_subscriber(lifecycle_poll(subscriber, 20))
      if subscriber.closed_streams.get(state.subscribe_stream_a) is Some(_) &&
        !state.cancel_transport_closed {
        state.cancel_transport_closed = true
        println("Track A request stream shutdown completed")
      }
    }
  }
  guard state.reached(stage) else {
    fail("timed out waiting for lifecycle stage")
  }
}

///|
fn send_lifecycle_group(
  peer : LifecyclePeer,
  state : LifecycleState,
  request_id : UInt64,
  publish_stream : Int64,
  track_alias_value : UInt64,
  group_id : UInt64,
  payload : Bytes,
) -> Unit raise {
  let header = @protocol.SubgroupHeader::{
    track_alias: track_alias_value,
    group_id,
    subgroup_id_mode: Zero,
    publisher_priority: None,
    end_of_group: true,
    first_object: true,
    has_properties: false,
  }
  let (_, _, opened) = drive_session_result(
    peer.operations.open_object_stream(StreamId(publish_stream), header),
    peer.driver,
  )
  let mut object_stream : Int64? = None
  for (purpose, stream) in opened {
    match purpose {
      Object(_) => object_stream = Some(stream)
      _ => ()
    }
  }
  let object_stream = object_stream.unwrap()
  state.object_stream_requests[object_stream] = request_id
  let frame = @protocol.SubgroupFrame::{
    object_id: 0UL,
    status: Normal,
    properties: b"",
    payload,
  }
  ignore(
    drive_session_result(
      peer.operations.send_object(StreamId(object_stream), frame),
      peer.driver,
    ),
  )
  ignore(
    drive_session_result(
      peer.operations.finish_object_stream(StreamId(object_stream)),
      peer.driver,
    ),
  )
}

///|
/// Run the request lifecycle probe against `host`.
pub fn run_lifecycle(
  host : String,
  port : Int32,
  path : String,
  insecure : Bool,
) -> Unit raise {
  let (publisher_client, publisher_driver) = setup_client(
    host, port, path, insecure,
  )
  defer publisher_client.close()
  let publisher_operations = publisher_driver.operations()
  let publisher = LifecyclePeer::{
    client: publisher_client,
    operations: publisher_operations,
    driver: publisher_driver,
    closed_streams: {},
  }
  let (publish_a, _, publish_a_opened) = drive_session_result(
    publisher_operations.publish_track(lifecycle_track("lifecycle-a"), 1UL),
    publisher.driver,
  )
  let publish_a = publish_a.to_uint64()
  let publish_stream_a = lifecycle_request_stream(publish_a_opened, publish_a)
  let (publish_b, _, publish_b_opened) = drive_session_result(
    publisher_operations.publish_track(lifecycle_track("lifecycle-b"), 2UL),
    publisher.driver,
  )
  let publish_b = publish_b.to_uint64()
  let publish_stream_b = lifecycle_request_stream(publish_b_opened, publish_b)
  wait_lifecycle_publishes(publisher, publish_a, publish_b)
  println("PUBLISH tracks A and B accepted")
  let (subscriber_client, subscriber_driver) = setup_client(
    host, port, path, insecure,
  )
  defer subscriber_client.close()
  let subscriber_operations = subscriber_driver.operations()
  let subscriber = LifecyclePeer::{
    client: subscriber_client,
    operations: subscriber_operations,
    driver: subscriber_driver,
    closed_streams: {},
  }
  let (subscribe_a, _, subscribe_a_opened) = drive_session_result(
    subscriber_operations.subscribe_track(lifecycle_track("lifecycle-a")),
    subscriber.driver,
  )
  let subscribe_a = subscribe_a.to_uint64()
  let subscribe_stream_a = lifecycle_request_stream(
    subscribe_a_opened, subscribe_a,
  )
  let (subscribe_b, _, _) = drive_session_result(
    subscriber_operations.subscribe_track(lifecycle_track("lifecycle-b")),
    subscriber.driver,
  )
  let subscribe_b = subscribe_b.to_uint64()
  let state = LifecycleState::{
    publish_a,
    publish_b,
    publish_stream_b,
    subscribe_a,
    subscribe_b,
    subscribe_stream_a,
    alias_a: None,
    alias_b: None,
    update_off: None,
    update_on: None,
    subscribed_a: false,
    subscribed_b: false,
    update_off_accepted: false,
    update_on_accepted: false,
    received_a0: false,
    received_b0: false,
    received_b1: false,
    finished_a0: false,
    finished_b0: false,
    finished_b1: false,
    cancelled_a: false,
    cancel_transport_closed: false,
    finished_a_streams: 0UL,
    finished_b_streams: 0UL,
    done_b_sent: false,
    done_b_send_completed: false,
    done_b_received: false,
    object_stream_requests: {},
    eot_groups_b: {},
  }
  wait_lifecycle_stage(publisher, subscriber, state, Subscribed)
  println("SUBSCRIBE tracks A and B accepted")

  let (update_off, update_off_notices, _) = drive_session_result(
    subscriber_operations.update_subscription(RequestId(subscribe_a), [
      @protocol.forward_parameter(false),
    ]),
    subscriber.driver,
  )
  state.update_off = Some(update_off.to_uint64())
  state.observe_subscriber(update_off_notices)
  wait_lifecycle_stage(publisher, subscriber, state, ForwardingPaused)

  send_lifecycle_group(
    publisher,
    state,
    publish_b,
    publish_stream_b,
    2UL,
    0UL,
    @utf8.encode("lifecycle-b-group-0"),
  )
  wait_lifecycle_stage(publisher, subscriber, state, TrackBGroup0)

  let (update_on, update_on_notices, _) = drive_session_result(
    subscriber_operations.update_subscription(RequestId(subscribe_a), [
      @protocol.forward_parameter(true),
    ]),
    subscriber.driver,
  )
  state.update_on = Some(update_on.to_uint64())
  state.observe_subscriber(update_on_notices)
  wait_lifecycle_stage(publisher, subscriber, state, ForwardingResumed)

  send_lifecycle_group(
    publisher,
    state,
    publish_a,
    publish_stream_a,
    1UL,
    0UL,
    @utf8.encode("lifecycle-a-group-0"),
  )
  wait_lifecycle_stage(publisher, subscriber, state, TrackAGroup0)

  let (_, cancel_notices, _) = drive_session_result_with_context(
    subscriber_operations.cancel_request(RequestId(subscribe_a)),
    subscriber.driver,
    "track A cancellation failed",
  )
  state.observe_subscriber(cancel_notices)
  wait_lifecycle_stage(publisher, subscriber, state, TrackACancelled)

  send_lifecycle_group(
    publisher,
    state,
    publish_b,
    publish_stream_b,
    2UL,
    1UL,
    @utf8.encode("lifecycle-b-group-1"),
  )
  wait_lifecycle_stage(publisher, subscriber, state, TrackBGroup1)
  let (_, done_notices, _) = drive_session_result_with_context(
    publisher_operations.publish_done(StreamId(publish_stream_b), 2UL, b""),
    publisher.driver,
    "could not send PUBLISH_DONE",
  )
  state.done_b_sent = true
  state.observe_publisher(publisher, done_notices)
  wait_lifecycle_stage(publisher, subscriber, state, TrackBFinished)
  println("Lifecycle and independent-track scenario passed")
}
