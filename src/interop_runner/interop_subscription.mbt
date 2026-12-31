///|
let relay_subscribe_propagation_wait_ms : UInt64 = 10UL

///|
fn interop_subscription_parameters(
  rendezvous_ms : UInt64?,
  forward_zero : Bool,
) -> Array[@protocol.MessageParameter] {
  let parameters : Array[@protocol.MessageParameter] = []
  match rendezvous_ms {
    Some(milliseconds) =>
      parameters.push(@protocol.rendezvous_timeout_parameter(milliseconds))
    None => ()
  }
  if forward_zero {
    parameters.push(@protocol.forward_parameter(false))
  }
  parameters.push(GroupOrder(Ascending))
  parameters
}

///|
fn interop_start_subscription(
  context : InteropContext,
  role : String,
  fixture : InteropFixture,
  track : @protocol.TrackName,
  parameters : Array[@protocol.MessageParameter],
) -> (LifecyclePeer, UInt64, InteropObserver) raise {
  let peer = context.connect(role)
  let (request_id, notices, opened) = drive_session_result_with_context(
    peer.operations.subscribe_track(track, parameters~),
    peer.driver,
    "could not subscribe",
  )
  let request_id = request_id.to_uint64()
  let expect_none = !@protocol.forward_requested(parameters)
  let observer = InteropObserver::new(fixture, request_id, expect_none)
  observer.observe_notices(notices)
  let request_stream = lifecycle_request_stream(opened, request_id)
  let send_deadline = @env.now() + 5000UL
  while peer.driver.has_pending_sends(StreamId(request_stream)) &&
        @env.now() < send_deadline {
    observer.observe_notices(lifecycle_poll(peer, 2))
  }
  guard !peer.driver.has_pending_sends(StreamId(request_stream)) else {
    fail("SUBSCRIBE request stream did not finish sending")
  }
  (peer, request_id, observer)
}

///|
fn interop_start_direct_publish(
  context : InteropContext,
  fixture : InteropFixture,
  track : @protocol.TrackName,
  forward_zero : Bool,
  tolerate_closed : Bool,
) -> (LifecyclePeer, InteropFixtureSender) raise {
  let peer = context.connect("publisher")
  let (request_id, notices, opened) = drive_session_result_with_context(
    peer.operations.publish_track(track, 1UL),
    peer.driver,
    "could not publish the track",
  )
  let request_id = request_id.to_uint64()
  let stream = lifecycle_request_stream(opened, request_id)
  let sender = InteropFixtureSender::new(
    fixture, track, 1UL, request_id, stream, forward_zero, tolerate_closed,
  )
  sender.observe_publisher_notices(peer, notices)
  (peer, sender)
}

///|
fn interop_wait_publish_accepted(
  peer : LifecyclePeer,
  sender : InteropFixtureSender,
  timeout_ms : UInt64,
) -> Unit raise {
  let deadline = @env.now() + timeout_ms
  while !sender.publish_accepted && @env.now() < deadline {
    sender.observe_publisher_notices(peer, lifecycle_poll(peer, 10))
  }
  guard sender.publish_accepted else {
    fail("timed out waiting for the PUBLISH REQUEST_OK")
  }
}

///|
fn interop_run_direct_fixture(
  context : InteropContext,
  fixture : InteropFixture,
  namespace_fields : Array[Bytes],
  track_name : String,
  subscriber_first : Bool,
  rendezvous_ms : UInt64?,
  forward_zero : Bool,
) -> Unit raise {
  let track = @protocol.TrackName::{
    namespace_fields,
    name: @utf8.encode(track_name),
  }
  let parameters = interop_subscription_parameters(rendezvous_ms, forward_zero)
  let (subscriber_peer, observer_state, publisher_peer, sender_state) = if subscriber_first {
    let (subscriber_peer, _, observer_state) = interop_start_subscription(
      context, "subscriber", fixture, track, parameters,
    )
    let ordering_deadline = @env.now() + relay_subscribe_propagation_wait_ms
    while @env.now() < ordering_deadline {
      observer_state.observe_notices(lifecycle_poll(subscriber_peer, 2))
    }
    let (publisher_peer, sender_state) = interop_start_direct_publish(
      context, fixture, track, forward_zero, false,
    )
    (subscriber_peer, observer_state, publisher_peer, sender_state)
  } else {
    let (publisher_peer, sender_state) = interop_start_direct_publish(
      context, fixture, track, forward_zero, false,
    )
    interop_wait_publish_accepted(publisher_peer, sender_state, 5000UL)
    let (subscriber_peer, _, observer_state) = interop_start_subscription(
      context, "subscriber", fixture, track, parameters,
    )
    (subscriber_peer, observer_state, publisher_peer, sender_state)
  }
  defer subscriber_peer.client.close()
  defer publisher_peer.client.close()

  let deadline = @env.now() + 15000UL
  let mut settled_at : UInt64? = None
  let mut allow_done = fixture.mode != 3
  while @env.now() < deadline {
    observer_state.observe_notices(lifecycle_poll(subscriber_peer, 2))
    sender_state.observe_publisher_notices(
      publisher_peer,
      lifecycle_poll(publisher_peer, 2),
    )
    if !allow_done &&
      sender_state.finished_generation &&
      observer_state.objects == fixture.normal_count() &&
      observer_state.markers == fixture.marker_count() {
      allow_done = true
    }
    sender_state.done_allowed = allow_done
    if allow_done || !sender_state.finished_generation {
      sender_state.step(publisher_peer)
    }
    if observer_state.complete() && sender_state.done_observed {
      match settled_at {
        None => settled_at = Some(@env.now() + 20UL)
        Some(ready) => if @env.now() >= ready { break }
      }
    }
  }
  observer_state.check_complete()
  guard sender_state.done_observed else {
    fail("publisher did not observe PUBLISH_DONE")
  }
}

///|
fn interop_run_moq_test_case(
  context : InteropContext,
  test_case : String,
) -> Unit raise {
  let fixture = match InteropFixture::for_case(test_case) {
    Some(value) => value
    None => fail("missing MoQT Test fixture for \{test_case}")
  }
  let namespace_fields = [
    b"moq-test",
    b"interop",
    @utf8.encode(interop_run_id()),
  ]
  for field in fixture.tuple() {
    namespace_fields.push(@utf8.encode(field))
  }
  interop_run_direct_fixture(
    context,
    fixture,
    namespace_fields,
    "test-track",
    true,
    Some(5000UL),
    test_case == "moq-test-forward-zero",
  )
}
