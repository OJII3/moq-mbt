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
    if observer_state.track_alias is Some(_) &&
      (allow_done || !sender_state.finished_generation) {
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

///|
fn interop_publish_track_subscribe(context : InteropContext) -> Unit raise {
  let fixture = InteropFixture::baseline()
  let namespace_fields = [
    b"moq-test",
    b"interop",
    @utf8.encode(interop_run_id()),
  ]
  interop_run_direct_fixture(
    context,
    fixture,
    namespace_fields,
    "test-track",
    false,
    None,
    false,
  )
}

///|
fn interop_publish_track_only(context : InteropContext) -> Unit raise {
  let run_id = interop_run_id()
  let track = @protocol.TrackName::{
    namespace_fields: [b"moq-test", b"interop", @utf8.encode(run_id)],
    name: b"test-track",
  }
  let publisher = context.connect("publisher")
  defer publisher.client.close()
  let (request_id, notices, opened) = drive_session_result_with_context(
    publisher.operations.publish_track(track, 1UL),
    publisher.driver,
    "could not publish the track",
  )
  let request_id = request_id.to_uint64()
  let stream = lifecycle_request_stream(opened, request_id)
  let mut pending = notices
  let mut accepted = false
  let mut done_sent = false
  let mut done_seen = false
  let deadline = @env.now() + 5000UL
  while @env.now() < deadline && !done_seen {
    let mut batch = pending + lifecycle_poll(publisher, 10)
    pending = []
    while !batch.is_empty() {
      let current = batch
      batch = []
      for notice in current {
        match notice {
          Publish(LocalPublishAcceptedNotice(id, _, _)) if id.to_uint64() ==
            request_id => accepted = true
          Publish(LocalPublishRejectedNotice(_, error)) =>
            fail("PUBLISH rejected: \{error.to_repr()}")
          Subscribe(PeerSubscriptionUpdateRequestedNotice(update, _, _)) => {
            let response = @protocol.RequestOkMessage::{
              parameters: [],
              properties: b"",
            }
            let (_, more, _) = drive_session_result_with_context(
              publisher.operations.accept_subscription_update(update, response),
              publisher.driver,
              "could not accept the subscription update",
            )
            batch = batch + more
          }
          Publish(PublishDoneNotice(id, done)) if id.to_uint64() == request_id => {
            guard done.code == 2UL else {
              fail(
                "PUBLISH_DONE used code \{done.code}; expected TRACK_ENDED (2)",
              )
            }
            guard done.stream_count == 0UL else {
              fail(
                "PUBLISH_DONE reported \{done.stream_count} streams; expected 0",
              )
            }
            done_seen = true
          }
          Lifecycle(SessionEndedNotice(end)) =>
            fail("publisher session ended: \{end.to_repr()}")
          _ => ()
        }
      }
    }
    if accepted && !done_sent && !done_seen {
      match publisher.operations.publish_done(StreamId(stream), 2UL, b"") {
        Ok(_) => {
          let (more, _) = take_driver_events(publisher.driver)
          pending = pending + more
          done_sent = true
        }
        Err(Session(RequestUpdatePending)) => ()
        Err(error) => fail("could not send PUBLISH_DONE: \{error.message()}")
      }
    }
  }
  guard accepted else { fail("timed out waiting for PUBLISH REQUEST_OK") }
  guard done_seen else { fail("PUBLISH_DONE was not emitted") }
}

///|
fn interop_subscribe_cancel_live(context : InteropContext) -> Unit raise {
  let fixture = match InteropFixture::for_case("subscribe-cancel-live") {
    Some(value) => value
    None => fail("missing subscribe-cancel-live fixture")
  }
  let run_id = interop_run_id()
  let track = @protocol.TrackName::{
    namespace_fields: [b"moq-test", b"interop", @utf8.encode(run_id)],
    name: b"test-track",
  }
  let (publisher, sender) = interop_start_direct_publish(
    context, fixture, track, false, true,
  )
  defer publisher.client.close()
  interop_wait_publish_accepted(publisher, sender, 5000UL)
  let parameters = interop_subscription_parameters(None, false)
  let (subscriber, subscription, observer) = interop_start_subscription(
    context, "subscriber", fixture, track, parameters,
  )
  defer subscriber.client.close()

  let deadline = @env.now() + 10000UL
  let mut settle_deadline : UInt64? = None
  let mut early_settle = false
  while @env.now() < deadline {
    observer.observe_notices(lifecycle_poll(subscriber, 2))
    if !observer.canceled && observer.objects >= 2 {
      guard observer.objects == 2 else {
        fail(
          "received \{observer.objects} objects before cancelling; expected 2",
        )
      }
      observer.canceled = true
      ignore(
        drive_session_result(
          subscriber.operations.cancel_request(RequestId(subscription)),
          subscriber.driver,
        ),
      )
      settle_deadline = Some(@env.now() + 300UL)
    }
    sender.observe_publisher_notices(publisher, lifecycle_poll(publisher, 2))
    if observer.track_alias is Some(_) {
      sender.step(publisher)
    }
    if observer.canceled &&
      !early_settle &&
      (
        sender.stopped ||
        sender.done_observed ||
        (!sender.forward_enabled && !sender.finished_generation)
      ) {
      early_settle = true
      settle_deadline = Some(@env.now() + 100UL)
    }
    match settle_deadline {
      Some(settle) => if @env.now() >= settle { break }
      None => ()
    }
  }
  guard observer.canceled else {
    fail("did not cancel the subscription after two objects")
  }
  guard observer.objects == 2 else {
    fail(
      "subscriber received \{observer.objects} objects; expected 2 before cancellation",
    )
  }
  guard observer.post_cancel_objects == 0 else {
    fail("subscriber received objects after cancellation")
  }
}

///|
fn interop_publish_namespace_done_track(context : InteropContext) -> Unit raise {
  let run_id = interop_run_id()
  let namespace_fields = [
    b"moq-test",
    b"publish-namespace-done-track",
    @utf8.encode(run_id),
  ]
  let track_namespace = @protocol.TrackNamespace::{ fields: namespace_fields, }
  let track = @protocol.TrackName::{
    namespace_fields: namespace_fields.copy(),
    name: b"test-track",
  }
  let publisher = context.connect("publisher")
  defer publisher.client.close()
  let (publication, notices, opened) = drive_session_result_with_context(
    publisher.operations.publish_namespace(track_namespace, []),
    publisher.driver,
    "could not publish the namespace",
  )
  let publication = publication.to_uint64()
  ignore(lifecycle_request_stream(opened, publication))
  interop_wait_namespace_accepted(publisher, publication, notices, 5000UL)

  let observer = context.connect("observer")
  defer observer.client.close()
  let (namespace_subscription, initial_observer, _) = drive_session_result_with_context(
    observer.operations.subscribe_namespace(track_namespace),
    observer.driver,
    "could not subscribe to the namespace",
  )
  let namespace_subscription = namespace_subscription.to_uint64()
  let mut pending_observer = initial_observer
  let mut pending_publisher : Array[@session.SessionNotice] = []
  let mut observer_established = false
  let mut observer_discovered = false
  let mut observer_track_established = false
  let mut observer_object = false
  let mut observer_done = false
  let mut observer_removed = false

  let mut track_accepted = false
  let mut track_forwarding = true
  let mut track_subscribe_started = false
  let mut track_id = 0UL
  let mut track_stream : Int64 = -1
  let mut track_subscription = 0UL
  let mut publisher_object_stream : Int64 = -1
  let mut publisher_send_stream : Int64 = -1
  let mut publisher_stream_finished = false
  let mut publisher_done_sent = false
  let mut publisher_done_ok = false
  let mut publisher_canceled = false
  let mut withdrawn = false

  let deadline = @env.now() + 10000UL
  while @env.now() < deadline {
    let observer_batch = pending_observer
    pending_observer = []
    for notice in observer_batch {
      match notice {
        Namespace(LocalNamespaceSubscriptionEstablishedNotice(id, _)) if id.to_uint64() ==
          namespace_subscription => observer_established = true
        Namespace(LocalNamespaceDiscoveredNotice(id, discovered)) if id.to_uint64() ==
          namespace_subscription =>
          if discovered == track_namespace {
            observer_discovered = true
          } else {
            fail("discovered an unexpected namespace")
          }
        Subscribe(LocalSubscribeEstablishedNotice(id, _)) if track_subscription !=
          0UL &&
          id.to_uint64() == track_subscription =>
          observer_track_established = true
        Object(ObjectReceivedNotice(id, _, _, header, frames)) if track_subscription !=
          0UL &&
          id.to_uint64() == track_subscription => {
          guard !frames.is_empty() else {
            fail("track Object had an unexpected frame count")
          }
          let mut normal_frames = 0
          for index in 0..<frames.length() {
            if stream_frame_is_end_of_track(
                frames,
                index,
                header.group_id,
                0UL,
                0UL,
              ) {
              continue
            }
            let frame = frames[index]
            normal_frames += 1
            guard normal_frames == 1 &&
              header.group_id == 0UL &&
              frame.object_id == 0UL &&
              frame.status == Normal &&
              frame.properties.is_empty() &&
              frame.payload == b"t" else {
              fail("track Object did not match the one-byte fixture")
            }
            observer_object = true
          }
        }
        Publish(PublishDoneNotice(id, done)) if track_subscription != 0UL &&
          id.to_uint64() == track_subscription => {
          guard done.code == 2UL else {
            fail(
              "PUBLISH_DONE used code \{done.code}; expected TRACK_ENDED (2)",
            )
          }
          observer_done = true
        }
        Namespace(LocalNamespaceNoLongerAvailableNotice(id, removed)) if id.to_uint64() ==
          namespace_subscription =>
          if removed == track_namespace {
            observer_removed = true
          } else {
            fail("withdrew an unexpected namespace")
          }
        Namespace(LocalNamespaceSubscriptionRejectedNotice(_, _, error)) =>
          fail("SUBSCRIBE_NAMESPACE rejected: \{error.to_repr()}")
        Subscribe(LocalSubscribeRejectedNotice(_, error)) =>
          fail("SUBSCRIBE rejected: \{error.to_repr()}")
        Lifecycle(SessionEndedNotice(end)) =>
          fail("observer session ended: \{end.to_repr()}")
        _ => ()
      }
    }
    let publisher_batch = pending_publisher
    pending_publisher = []
    for notice in publisher_batch {
      match notice {
        Publish(LocalPublishAcceptedNotice(id, _, _)) if id.to_uint64() ==
          track_id => track_accepted = true
        Subscribe(
          PeerSubscriptionRequestedNotice(request, subscribed_track, parameters),
        ) => {
          guard subscribed_track == track else {
            fail("upstream SUBSCRIBE requested an unexpected track")
          }
          track_forwarding = @protocol.forward_requested(parameters)
          let (_, more, _) = drive_session_result_with_context(
            publisher.operations.accept_subscription(request),
            publisher.driver,
            "could not accept the upstream SUBSCRIBE",
          )
          pending_publisher = pending_publisher + more
        }
        Subscribe(
          PeerSubscriptionUpdateRequestedNotice(update, _, effective_parameters),
        ) => {
          track_forwarding = @protocol.forward_requested(effective_parameters)
          let response = @protocol.RequestOkMessage::{
            parameters: [],
            properties: b"",
          }
          let (_, more, _) = drive_session_result_with_context(
            publisher.operations.accept_subscription_update(update, response),
            publisher.driver,
            "could not accept the subscription update",
          )
          pending_publisher = pending_publisher + more
        }
        Stream(ObjectStreamSendFinishedNotice(stream)) if publisher_object_stream >=
          0 &&
          stream.to_int64() == publisher_object_stream =>
          publisher_stream_finished = true
        Stream(StreamSendFinishedNotice(stream, completion)) if publisher_object_stream >=
          0 &&
          stream.to_int64() == publisher_object_stream =>
          match completion {
            Sent => ()
            Reset =>
              if !publisher_stream_finished {
                fail("publisher Object stream was reset before it finished")
              }
            @session.SendCompletion::.. =>
              fail(
                "publisher Object stream ended with an unexpected completion",
              )
          }
        Namespace(LocalNamespaceWithdrawnNotice(id, _)) if id.to_uint64() ==
          publication => withdrawn = true
        Publish(PublishDoneNotice(_, done)) if publisher_done_sent => {
          guard done.code == 2UL && done.stream_count == 1UL else {
            fail(
              "publisher PUBLISH_DONE reported code \{done.code} and \{done.stream_count} streams",
            )
          }
          publisher_done_ok = true
        }
        Namespace(LocalNamespacePublicationRejectedNotice(_, _, error)) =>
          fail("PUBLISH_NAMESPACE rejected: \{error.to_repr()}")
        Publish(LocalPublishRejectedNotice(_, error)) =>
          fail("PUBLISH rejected: \{error.to_repr()}")
        Lifecycle(SessionEndedNotice(_)) =>
          if !publisher_canceled {
            fail("publisher session ended early")
          }
        _ => ()
      }
    }

    if observer_established && observer_discovered && track_id == 0UL {
      let (request_id, more, opened) = drive_session_result_with_context(
        publisher.operations.publish_track(track, 1UL),
        publisher.driver,
        "could not publish the track",
      )
      track_id = request_id.to_uint64()
      track_stream = lifecycle_request_stream(opened, track_id)
      pending_publisher = pending_publisher + more
    }
    if track_accepted && !track_subscribe_started {
      track_subscribe_started = true
      let (subscription, more_observer, _) = drive_session_result_with_context(
        observer.operations.subscribe_track(
          track,
          parameters=interop_subscription_parameters(None, false),
        ),
        observer.driver,
        "could not subscribe to the track",
      )
      track_subscription = subscription.to_uint64()
      pending_observer = pending_observer + more_observer
    }
    if track_accepted &&
      track_forwarding &&
      observer_track_established &&
      publisher_object_stream < 0 {
      publisher_send_stream = track_stream
      let header = @protocol.SubgroupHeader::{
        track_alias: 1UL,
        group_id: 0UL,
        subgroup_id_mode: Zero,
        publisher_priority: Some(128),
        end_of_group: false,
        first_object: true,
        has_properties: false,
      }
      let (_, more, opened) = drive_session_result_with_context(
        publisher.operations.open_object_stream(
          StreamId(publisher_send_stream),
          header,
        ),
        publisher.driver,
        "could not open the track Object",
      )
      pending_publisher = pending_publisher + more
      for (purpose, stream) in opened {
        match purpose {
          Object(_) => publisher_object_stream = stream
          _ => ()
        }
      }
      guard publisher_object_stream >= 0 else {
        fail("track Object stream was not opened")
      }
      let frame = @protocol.SubgroupFrame::{
        object_id: 0UL,
        status: Normal,
        properties: b"",
        payload: b"t",
      }
      let (_, more_send, _) = drive_session_result_with_context(
        publisher.operations.send_object(
          StreamId(publisher_object_stream),
          frame,
        ),
        publisher.driver,
        "could not send the track Object",
      )
      pending_publisher = pending_publisher + more_send
      let (_, more_finish, _) = drive_session_result_with_context(
        publisher.operations.finish_object_stream(
          StreamId(publisher_object_stream),
        ),
        publisher.driver,
        "could not finish the track Object stream",
      )
      pending_publisher = pending_publisher + more_finish
    }
    if publisher_stream_finished && observer_object && !publisher_done_sent {
      match
        publisher.operations.publish_done(
          StreamId(publisher_send_stream),
          2UL,
          b"",
        ) {
        Ok(_) => {
          publisher_done_sent = true
          let (more, _) = take_driver_events(publisher.driver)
          pending_publisher = pending_publisher + more
        }
        Err(Session(RequestUpdatePending)) => ()
        Err(error) => fail("could not send PUBLISH_DONE: \{error.message()}")
      }
    }
    if publisher_done_ok &&
      observer_object &&
      observer_done &&
      !publisher_canceled {
      publisher_canceled = true
      let (_, more, _) = drive_session_result_with_context(
        publisher.operations.cancel_request(RequestId(publication)),
        publisher.driver,
        "could not withdraw the namespace",
      )
      pending_publisher = pending_publisher + more
    }
    if observer_removed && withdrawn && publisher_canceled {
      break
    }
    pending_observer = pending_observer + lifecycle_poll(observer, 2)
    pending_publisher = pending_publisher + lifecycle_poll(publisher, 2)
  }
  guard observer_established && observer_discovered else {
    fail("observer did not establish and discover the namespace")
  }
  guard track_accepted && observer_track_established else {
    fail("Track publication or subscription was not established")
  }
  guard observer_object && observer_done && publisher_done_ok else {
    fail("observer did not receive the completed Track")
  }
  guard publisher_canceled && withdrawn && observer_removed else {
    fail("Namespace withdrawal was not observed after Track completion")
  }
}

///|
fn interop_namespace_discovery(context : InteropContext) -> Unit raise {
  let run_id = interop_run_id()
  let namespace_value = @protocol.TrackNamespace::{
    fields: [b"moq-test", b"discovery", @utf8.encode(run_id)],
  }
  let track = @protocol.TrackName::{
    namespace_fields: namespace_value.fields.copy(),
    name: b"test-track",
  }
  let publisher = context.connect("publisher")
  defer publisher.client.close()
  let (publication, notices, opened) = drive_session_result_with_context(
    publisher.operations.publish_namespace(namespace_value, []),
    publisher.driver,
    "could not publish the namespace",
  )
  let publication = publication.to_uint64()
  ignore(lifecycle_request_stream(opened, publication))
  interop_wait_namespace_accepted(publisher, publication, notices, 5000UL)

  let (track_id, track_notices, opened) = drive_session_result_with_context(
    publisher.operations.publish_track(track, 1UL),
    publisher.driver,
    "could not publish the track",
  )
  let track_id = track_id.to_uint64()
  ignore(lifecycle_request_stream(opened, track_id))
  let mut pending_publisher = track_notices
  let mut track_accepted = false
  let deadline = @env.now() + 5000UL
  while !track_accepted && @env.now() < deadline {
    let batch = pending_publisher
    pending_publisher = []
    for notice in batch {
      match notice {
        Publish(LocalPublishAcceptedNotice(id, _, _)) if id.to_uint64() ==
          track_id => track_accepted = true
        Publish(LocalPublishRejectedNotice(_, error)) =>
          fail("PUBLISH rejected: \{error.to_repr()}")
        Lifecycle(SessionEndedNotice(end)) =>
          fail("publisher session ended: \{end.to_repr()}")
        _ => pending_publisher.push(notice)
      }
    }
    if !track_accepted {
      pending_publisher = pending_publisher + lifecycle_poll(publisher, 10)
    }
  }
  guard track_accepted else {
    fail("timed out waiting for the track PUBLISH REQUEST_OK")
  }

  let subscriber = context.connect("subscriber")
  defer subscriber.client.close()
  let (namespace_subscription, initial_observer, _) = drive_session_result_with_context(
    subscriber.operations.subscribe_namespace(namespace_value),
    subscriber.driver,
    "could not subscribe to the namespace",
  )
  let namespace_subscription = namespace_subscription.to_uint64()
  let mut pending_observer = initial_observer
  let mut pending_publisher_notices = pending_publisher
  let mut ns_established = false
  let mut ns_discovered = false
  let mut tracks_request_id : UInt64? = None
  let mut tracks_established = false
  let mut offered = false
  let overall_deadline = @env.now() + 8000UL
  while @env.now() < overall_deadline &&
        !(ns_established && ns_discovered && tracks_established && offered) {
    let observer_batch = pending_observer
    pending_observer = []
    for notice in observer_batch {
      match notice {
        Namespace(LocalNamespaceSubscriptionEstablishedNotice(id, _)) if id.to_uint64() ==
          namespace_subscription => ns_established = true
        Namespace(LocalNamespaceDiscoveredNotice(id, discovered)) if id.to_uint64() ==
          namespace_subscription =>
          if discovered == namespace_value {
            ns_discovered = true
          } else {
            fail("discovered an unexpected namespace")
          }
        SubscribeTracks(LocalSubscribeTracksEstablishedNotice(id)) if tracks_request_id ==
          Some(id.to_uint64()) => tracks_established = true
        SubscribeTracks(LocalSubscribeTracksRejectedNotice(_, error)) =>
          fail("SUBSCRIBE_TRACKS rejected: \{error.to_repr()}")
        Publish(PeerPublicationRequestedNotice(request, offered_track, _, _)) => {
          guard offered_track == track else {
            fail(
              "received PUBLISH for unexpected track \{offered_track.to_display_string()}",
            )
          }
          let (_, more, _) = drive_session_result_with_context(
            subscriber.operations.accept_publication(request),
            subscriber.driver,
            "could not accept the offered PUBLISH",
          )
          pending_observer = pending_observer + more
          offered = true
        }
        Namespace(LocalNamespaceSubscriptionRejectedNotice(_, _, error)) =>
          fail("SUBSCRIBE_NAMESPACE rejected: \{error.to_repr()}")
        Lifecycle(SessionEndedNotice(end)) =>
          fail("subscriber session ended: \{end.to_repr()}")
        _ => ()
      }
    }
    let publisher_batch = pending_publisher_notices
    pending_publisher_notices = []
    for notice in publisher_batch {
      match notice {
        SubscribeTracks(PeerSubscribeTracksRequestedNotice(request, prefix, _)) => {
          guard prefix == namespace_value else {
            fail("SUBSCRIBE_TRACKS used an unexpected namespace prefix")
          }
          let (_, more, _) = drive_session_result_with_context(
            publisher.operations.accept_subscribe_tracks(request),
            publisher.driver,
            "could not accept SUBSCRIBE_TRACKS",
          )
          pending_publisher_notices = pending_publisher_notices + more
        }
        Subscribe(PeerSubscriptionUpdateRequestedNotice(update, _, _)) => {
          let response = @protocol.RequestOkMessage::{
            parameters: [],
            properties: b"",
          }
          let (_, more, _) = drive_session_result_with_context(
            publisher.operations.accept_subscription_update(update, response),
            publisher.driver,
            "could not accept the subscription update",
          )
          pending_publisher_notices = pending_publisher_notices + more
        }
        Publish(LocalPublishRejectedNotice(_, error)) =>
          fail("PUBLISH rejected: \{error.to_repr()}")
        Namespace(LocalNamespacePublicationRejectedNotice(_, _, error)) =>
          fail("PUBLISH_NAMESPACE rejected: \{error.to_repr()}")
        Lifecycle(SessionEndedNotice(end)) =>
          fail("publisher session ended: \{end.to_repr()}")
        _ => ()
      }
    }
    if ns_established && ns_discovered && tracks_request_id is None {
      let (request_id, more, _) = drive_session_result_with_context(
        subscriber.operations.subscribe_tracks(namespace_value),
        subscriber.driver,
        "could not send SUBSCRIBE_TRACKS",
      )
      tracks_request_id = Some(request_id.to_uint64())
      pending_observer = pending_observer + more
    }
    pending_observer = pending_observer + lifecycle_poll(subscriber, 2)
    pending_publisher_notices = pending_publisher_notices +
      lifecycle_poll(publisher, 2)
  }
  guard ns_established && ns_discovered else {
    fail("namespace subscription was not established and discovered")
  }
  guard tracks_established else { fail("SUBSCRIBE_TRACKS was not accepted") }
  guard offered else {
    fail("did not receive a PUBLISH for the published track")
  }
}
