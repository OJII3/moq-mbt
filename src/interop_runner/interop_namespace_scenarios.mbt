///|
fn interop_namespace(label : String) -> @protocol.TrackNamespace {
  { fields: [b"moq-test", @utf8.encode("\{label}-\{@env.now()}")], }
}

///|
fn interop_child_namespace(
  parent : @protocol.TrackNamespace,
  child : String,
) -> @protocol.TrackNamespace {
  { fields: parent.fields + [@utf8.encode(child)], }
}

///|
fn interop_wait_namespace_accepted(
  peer : LifecyclePeer,
  request_id : UInt64,
  initial : Array[@session.SessionNotice],
  timeout_ms : UInt64,
) -> Unit raise {
  let mut accepted = false
  for notice in initial {
    match notice {
      Namespace(LocalNamespacePublicationAcceptedNotice(id, _)) if id.to_uint64() ==
        request_id => accepted = true
      Namespace(LocalNamespacePublicationRejectedNotice(_, _, error)) =>
        fail("PUBLISH_NAMESPACE rejected: \{error.to_repr()}")
      Lifecycle(SessionEndedNotice(end)) =>
        fail("relay ended the session: \{end.to_repr()}")
      _ => ()
    }
  }
  let deadline = @env.now() + timeout_ms
  while !accepted && @env.now() < deadline {
    for notice in lifecycle_poll(peer, 20) {
      match notice {
        Namespace(LocalNamespacePublicationAcceptedNotice(id, _)) if id.to_uint64() ==
          request_id => accepted = true
        Namespace(LocalNamespacePublicationRejectedNotice(_, _, error)) =>
          fail("PUBLISH_NAMESPACE rejected: \{error.to_repr()}")
        Lifecycle(SessionEndedNotice(end)) =>
          fail("relay ended the session: \{end.to_repr()}")
        _ => ()
      }
    }
  }
  guard accepted else {
    fail("timed out waiting for PUBLISH_NAMESPACE acceptance")
  }
}

///|
fn interop_publish_namespace(
  peer : LifecyclePeer,
  track_namespace : @protocol.TrackNamespace,
) -> (UInt64, Int64) raise {
  let (request_id, notices, opened) = drive_session_result(
    peer.operations.publish_namespace(track_namespace, []),
    peer.driver,
  )
  let request_id = request_id.to_uint64()
  let stream = lifecycle_request_stream(opened, request_id)
  interop_wait_namespace_accepted(peer, request_id, notices, 2000UL)
  (request_id, stream)
}

///|
fn interop_cancel_request(
  peer : LifecyclePeer,
  request_id : UInt64,
) -> Array[@session.SessionNotice] raise {
  let (_, notices, _) = drive_session_result(
    peer.operations.cancel_request(RequestId(request_id)),
    peer.driver,
  )
  notices
}

///|
fn interop_service_publisher(
  peer : LifecyclePeer,
  timeout_ms : Int32,
) -> Array[@session.SessionNotice] raise {
  let notices = lifecycle_poll(peer, timeout_ms)
  for notice in notices {
    match notice {
      Subscribe(PeerSubscriptionRequestedNotice(request, _, _)) =>
        ignore(
          drive_session_result(
            peer.operations.accept_subscription(request),
            peer.driver,
          ),
        )
      Namespace(PeerNamespacePublicationRequestedNotice(request, _, _)) =>
        ignore(
          drive_session_result(
            peer.operations.accept_namespace_publication(request),
            peer.driver,
          ),
        )
      Lifecycle(SessionEndedNotice(end)) =>
        fail("publisher session ended: \{end.to_repr()}")
      _ => ()
    }
  }
  notices
}

///|
fn interop_setup_only(context : InteropContext) -> Unit raise {
  let peer = context.connect("client")
  defer peer.client.close()
}

///|
fn interop_announce_only(context : InteropContext) -> Unit raise {
  let publisher = context.connect("publisher")
  defer publisher.client.close()
  let track_namespace = @protocol.TrackNamespace::{
    fields: [b"moq-test", b"interop"],
  }
  let (request_id, notices, _) = drive_session_result(
    publisher.operations.publish_namespace(track_namespace, []),
    publisher.driver,
  )
  let request_id = request_id.to_uint64()
  interop_wait_namespace_accepted(publisher, request_id, notices, 2000UL)
}

///|
fn interop_publish_namespace_done(context : InteropContext) -> Unit raise {
  let publisher = context.connect("publisher")
  defer publisher.client.close()
  let track_namespace = @protocol.TrackNamespace::{
    fields: [b"moq-test", b"interop"],
  }
  let (request_id, notices, opened) = drive_session_result(
    publisher.operations.publish_namespace(track_namespace, []),
    publisher.driver,
  )
  let request_id = request_id.to_uint64()
  let stream = lifecycle_request_stream(opened, request_id)
  interop_wait_namespace_accepted(publisher, request_id, notices, 2000UL)
  let mut pending = interop_cancel_request(publisher, request_id)
  let mut withdrawn = false
  let mut ended = false
  let deadline = @env.now() + 2000UL
  while !withdrawn && !ended && @env.now() < deadline {
    let batch = pending
    pending = []
    for notice in batch {
      match notice {
        Namespace(LocalNamespaceWithdrawnNotice(id, _)) if id.to_uint64() ==
          request_id => withdrawn = true
        Namespace(LocalNamespacePublicationRejectedNotice(_, _, error)) =>
          fail("PUBLISH_NAMESPACE withdrawal failed: \{error.to_repr()}")
        Lifecycle(SessionEndedNotice(_)) => ended = true
        _ => ()
      }
    }
    if publisher.closed_streams.get(stream) is Some(_) {
      withdrawn = true
    }
    if !withdrawn && !ended {
      pending = lifecycle_poll(publisher, 20)
    }
  }
  guard withdrawn || ended else {
    fail("timed out waiting for PUBLISH_NAMESPACE withdrawal")
  }
}

///|
fn interop_subscribe_error(context : InteropContext) -> Unit raise {
  let subscriber = context.connect("subscriber")
  defer subscriber.client.close()
  let track = @protocol.TrackName::from_utf8_fields(
    ["nonexistent", "namespace"],
    "test-track",
  )
  let (request_id, notices, _) = drive_session_result(
    subscriber.operations.subscribe_track(track),
    subscriber.driver,
  )
  let request_id = request_id.to_uint64()
  let mut rejected = false
  for notice in notices {
    match notice {
      Subscribe(LocalSubscribeRejectedNotice(id, _)) if id.to_uint64() ==
        request_id => rejected = true
      Subscribe(LocalSubscribeEstablishedNotice(id, _)) if id.to_uint64() ==
        request_id => fail("SUBSCRIBE unexpectedly succeeded")
      Lifecycle(SessionEndedNotice(end)) =>
        fail("relay ended the session: \{end.to_repr()}")
      _ => ()
    }
  }
  let deadline = @env.now() + 2000UL
  while !rejected && @env.now() < deadline {
    for notice in lifecycle_poll(subscriber, 20) {
      match notice {
        Subscribe(LocalSubscribeRejectedNotice(id, _)) if id.to_uint64() ==
          request_id => rejected = true
        Subscribe(LocalSubscribeEstablishedNotice(id, _)) if id.to_uint64() ==
          request_id => fail("SUBSCRIBE unexpectedly succeeded")
        Lifecycle(SessionEndedNotice(end)) =>
          fail("relay ended the session: \{end.to_repr()}")
        _ => ()
      }
    }
  }
  guard rejected else { fail("timed out waiting for SUBSCRIBE error") }
}

///|
fn interop_rendezvous_timeout(context : InteropContext) -> Unit raise {
  let subscriber = context.connect("subscriber")
  defer subscriber.client.close()
  let track = @protocol.TrackName::from_utf8_fields(
    ["nonexistent", "rendezvous"],
    "test-track",
  )
  let (request_id, notices, _) = drive_session_result(
    subscriber.operations.subscribe_track(track, parameters=[
      @protocol.rendezvous_timeout_parameter(500UL),
    ]),
    subscriber.driver,
  )
  let request_id = request_id.to_uint64()
  let mut timed_out = false
  for notice in notices {
    match notice {
      Subscribe(LocalSubscribeRejectedNotice(id, error)) if id.to_uint64() ==
        request_id =>
        if error.code == 0x02UL {
          timed_out = true
        } else {
          fail("SUBSCRIBE error code was not TIMEOUT: \{error.to_repr()}")
        }
      Subscribe(LocalSubscribeEstablishedNotice(id, _)) if id.to_uint64() ==
        request_id =>
        fail("SUBSCRIBE unexpectedly succeeded during the rendezvous window")
      Lifecycle(SessionEndedNotice(end)) =>
        fail("relay ended the session: \{end.to_repr()}")
      _ => ()
    }
  }
  let deadline = @env.now() + 2000UL
  while !timed_out && @env.now() < deadline {
    for notice in lifecycle_poll(subscriber, 20) {
      match notice {
        Subscribe(LocalSubscribeRejectedNotice(id, error)) if id.to_uint64() ==
          request_id =>
          if error.code == 0x02UL {
            timed_out = true
          } else {
            fail("SUBSCRIBE error code was not TIMEOUT: \{error.to_repr()}")
          }
        Subscribe(LocalSubscribeEstablishedNotice(id, _)) if id.to_uint64() ==
          request_id =>
          fail("SUBSCRIBE unexpectedly succeeded during the rendezvous window")
        Lifecycle(SessionEndedNotice(end)) =>
          fail("relay ended the session: \{end.to_repr()}")
        _ => ()
      }
    }
  }
  guard timed_out else {
    fail("timed out waiting for the rendezvous TIMEOUT error")
  }
}

///|
fn interop_subscribe_namespace_lifecycle(
  context : InteropContext,
) -> Unit raise {
  let subscriber = context.connect("subscriber")
  defer subscriber.client.close()
  let publisher = context.connect("publisher")
  defer publisher.client.close()
  let run_namespace = interop_namespace("subscribe-namespace-lifecycle")
  let target = interop_child_namespace(run_namespace, "child")
  let (subscription, notices, _) = drive_session_result(
    subscriber.operations.subscribe_namespace(run_namespace),
    subscriber.driver,
  )
  let subscription = subscription.to_uint64()
  let mut established = false
  for notice in notices {
    match notice {
      Namespace(LocalNamespaceSubscriptionEstablishedNotice(id, _)) if id.to_uint64() ==
        subscription => established = true
      Namespace(LocalNamespaceSubscriptionRejectedNotice(_, _, error)) =>
        fail("SUBSCRIBE_NAMESPACE rejected: \{error.to_repr()}")
      Lifecycle(SessionEndedNotice(end)) =>
        fail("relay ended the session: \{end.to_repr()}")
      _ => ()
    }
  }
  let deadline = @env.now() + 2000UL
  while !established && @env.now() < deadline {
    for notice in lifecycle_poll(subscriber, 20) {
      match notice {
        Namespace(LocalNamespaceSubscriptionEstablishedNotice(id, _)) if id.to_uint64() ==
          subscription => established = true
        Namespace(LocalNamespaceSubscriptionRejectedNotice(_, _, error)) =>
          fail("SUBSCRIBE_NAMESPACE rejected: \{error.to_repr()}")
        Lifecycle(SessionEndedNotice(end)) =>
          fail("relay ended the session: \{end.to_repr()}")
        _ => ()
      }
    }
  }
  guard established else {
    fail("timed out waiting for SUBSCRIBE_NAMESPACE establishment")
  }

  let (publication, notices, _) = drive_session_result(
    publisher.operations.publish_namespace(target, []),
    publisher.driver,
  )
  let publication = publication.to_uint64()
  interop_wait_namespace_accepted(publisher, publication, notices, 2000UL)

  let mut discovered = false
  let deadline = @env.now() + 2000UL
  while !discovered && @env.now() < deadline {
    for notice in lifecycle_poll(subscriber, 20) {
      match notice {
        Namespace(LocalNamespaceDiscoveredNotice(id, discovered_namespace)) if id.to_uint64() ==
          subscription =>
          if discovered_namespace == target {
            discovered = true
          } else {
            fail("discovered an unexpected namespace")
          }
        Namespace(LocalNamespaceNoLongerAvailableNotice(id, _)) if id.to_uint64() ==
          subscription => fail("namespace was withdrawn before cancellation")
        Lifecycle(SessionEndedNotice(end)) =>
          fail("relay ended the subscriber session: \{end.to_repr()}")
        _ => ()
      }
    }
    for notice in lifecycle_poll(publisher, 10) {
      match notice {
        Lifecycle(SessionEndedNotice(end)) =>
          fail("relay ended the publisher session: \{end.to_repr()}")
        Namespace(LocalNamespacePublicationRejectedNotice(_, _, error)) =>
          fail("PUBLISH_NAMESPACE rejected: \{error.to_repr()}")
        _ => ()
      }
    }
  }
  guard discovered else {
    fail("timed out waiting for the subscriber to discover the namespace")
  }

  ignore(interop_cancel_request(publisher, publication))
  let mut unavailable = false
  let deadline = @env.now() + 2000UL
  while !unavailable && @env.now() < deadline {
    for notice in lifecycle_poll(subscriber, 20) {
      match notice {
        Namespace(
          LocalNamespaceNoLongerAvailableNotice(id, discovered_namespace),
        ) if id.to_uint64() == subscription =>
          if discovered_namespace == target {
            unavailable = true
          } else {
            fail("withdrew an unexpected namespace")
          }
        Lifecycle(SessionEndedNotice(end)) =>
          fail("relay ended the subscriber session: \{end.to_repr()}")
        _ => ()
      }
    }
    for notice in lifecycle_poll(publisher, 10) {
      match notice {
        Lifecycle(SessionEndedNotice(_)) => ()
        _ => ()
      }
    }
  }
  guard unavailable else {
    fail("timed out waiting for NAMESPACE_DONE after withdrawal")
  }
}

///|
priv struct InteropNamespaceWatch {
  request_id : UInt64
  shared : @protocol.TrackNamespace
  sync : @protocol.TrackNamespace
  mut established : Bool
  mut shared_seen : Bool
  mut sync_seen : Bool
  mut shared_done : Bool
  mut sync_done : Bool
  mut expect_shared_done : Bool
  forbid_sync : Bool
}

///|
fn InteropNamespaceWatch::observe(
  self : InteropNamespaceWatch,
  notices : Array[@session.SessionNotice],
) -> Unit raise {
  for notice in notices {
    match notice {
      Namespace(LocalNamespaceSubscriptionEstablishedNotice(id, _)) if id.to_uint64() ==
        self.request_id => self.established = true
      Namespace(LocalNamespaceDiscoveredNotice(id, discovered_namespace)) if id.to_uint64() ==
        self.request_id =>
        if discovered_namespace == self.shared {
          self.shared_seen = true
        } else if discovered_namespace == self.sync {
          guard !self.forbid_sync else {
            fail("relay discovered a namespace that was already withdrawn")
          }
          self.sync_seen = true
        } else {
          fail("discovered an unexpected namespace")
        }
      Namespace(LocalNamespaceNoLongerAvailableNotice(id, discovered_namespace)) if id.to_uint64() ==
        self.request_id =>
        if discovered_namespace == self.shared {
          guard self.expect_shared_done else {
            fail(
              "relay withdrew a namespace that another publisher still advertises",
            )
          }
          self.shared_done = true
        } else if discovered_namespace == self.sync {
          guard !self.forbid_sync else {
            fail("relay withdrew a namespace that was already withdrawn")
          }
          self.sync_done = true
        } else {
          fail("withdrew an unexpected namespace")
        }
      Namespace(LocalNamespaceSubscriptionRejectedNotice(_, _, error)) =>
        fail("SUBSCRIBE_NAMESPACE rejected: \{error.to_repr()}")
      Lifecycle(SessionEndedNotice(end)) =>
        fail("relay ended the namespace subscriber session: \{end.to_repr()}")
      _ => ()
    }
  }
}

///|
fn interop_open_namespace_watch(
  context : InteropContext,
  role : String,
  prefix : @protocol.TrackNamespace,
  shared : @protocol.TrackNamespace,
  sync : @protocol.TrackNamespace,
  forbid_sync~ : Bool = false,
) -> (LifecyclePeer, InteropNamespaceWatch) raise {
  let peer = context.connect(role)
  let (request_id, notices, _) = drive_session_result(
    peer.operations.subscribe_namespace(prefix),
    peer.driver,
  )
  let request_id = request_id.to_uint64()
  let watch = InteropNamespaceWatch::{
    request_id,
    shared,
    sync,
    established: false,
    shared_seen: false,
    sync_seen: false,
    shared_done: false,
    sync_done: false,
    expect_shared_done: false,
    forbid_sync,
  }
  watch.observe(notices)
  (peer, watch)
}

///|
fn interop_publish_namespace_multi_publisher_retention(
  context : InteropContext,
) -> Unit raise {
  let deadline = @env.now() + 8000UL
  let run_prefix = interop_namespace("publish-namespace-retention")
  let shared = interop_child_namespace(run_prefix, "shared")
  let sync = interop_child_namespace(run_prefix, "sync")
  let (observer, observer_state) = interop_open_namespace_watch(
    context, "observer", run_prefix, shared, sync,
  )
  defer observer.client.close()
  while !observer_state.established && @env.now() < deadline {
    observer_state.observe(lifecycle_poll(observer, 20))
  }
  guard observer_state.established else {
    fail("timed out waiting for the observer SUBSCRIBE_NAMESPACE")
  }

  let publisher = context.connect("publisher")
  defer publisher.client.close()
  let (shared_publication, _) = interop_publish_namespace(publisher, shared)
  while !observer_state.shared_seen && @env.now() < deadline {
    observer_state.observe(lifecycle_poll(observer, 20))
    for notice in lifecycle_poll(publisher, 10) {
      match notice {
        Lifecycle(SessionEndedNotice(end)) =>
          fail("relay ended the publisher session: \{end.to_repr()}")
        _ => ()
      }
    }
  }
  guard observer_state.shared_seen else {
    fail("the observer did not discover the shared namespace")
  }

  let publisher_2 = context.connect("publisher_2")
  defer publisher_2.client.close()
  let (shared_publication_2, _) = interop_publish_namespace(publisher_2, shared)
  let (sync_publication_2, _) = interop_publish_namespace(publisher_2, sync)
  while !observer_state.sync_seen && @env.now() < deadline {
    observer_state.observe(lifecycle_poll(observer, 20))
    for notice in lifecycle_poll(publisher_2, 10) {
      match notice {
        Lifecycle(SessionEndedNotice(end)) =>
          fail("relay ended the second publisher session: \{end.to_repr()}")
        _ => ()
      }
    }
  }
  guard observer_state.sync_seen else {
    fail("the observer did not discover the synchronization namespace")
  }

  ignore(interop_cancel_request(publisher_2, shared_publication_2))
  ignore(interop_cancel_request(publisher_2, sync_publication_2))
  while !observer_state.sync_done && @env.now() < deadline {
    observer_state.observe(lifecycle_poll(observer, 20))
  }
  guard observer_state.sync_done else {
    fail(
      "the observer did not receive NAMESPACE_DONE for the synchronization namespace",
    )
  }
  let retention_deadline = @env.now() + 100UL
  while @env.now() < retention_deadline {
    observer_state.observe(lifecycle_poll(observer, 10))
  }

  let (subscriber_1, subscriber_1_state) = interop_open_namespace_watch(
    context,
    "subscriber_1",
    run_prefix,
    shared,
    sync,
    forbid_sync=true,
  )
  defer subscriber_1.client.close()
  let (subscriber_2, subscriber_2_state) = interop_open_namespace_watch(
    context,
    "subscriber_2",
    run_prefix,
    shared,
    sync,
    forbid_sync=true,
  )
  defer subscriber_2.client.close()
  while (!subscriber_1_state.established || !subscriber_2_state.established) &&
        @env.now() < deadline {
    subscriber_1_state.observe(lifecycle_poll(subscriber_1, 20))
    subscriber_2_state.observe(lifecycle_poll(subscriber_2, 20))
  }
  guard subscriber_1_state.established && subscriber_2_state.established else {
    fail("timed out waiting for the fan-out subscriptions")
  }
  while (!subscriber_1_state.shared_seen || !subscriber_2_state.shared_seen) &&
        @env.now() < deadline {
    subscriber_1_state.observe(lifecycle_poll(subscriber_1, 20))
    subscriber_2_state.observe(lifecycle_poll(subscriber_2, 20))
  }
  guard subscriber_1_state.shared_seen && subscriber_2_state.shared_seen else {
    fail("the fan-out subscribers did not discover the retained namespace")
  }

  observer_state.expect_shared_done = true
  subscriber_1_state.expect_shared_done = true
  subscriber_2_state.expect_shared_done = true
  ignore(interop_cancel_request(publisher, shared_publication))
  while (
          !observer_state.shared_done ||
          !subscriber_1_state.shared_done ||
          !subscriber_2_state.shared_done
        ) &&
        @env.now() < deadline {
    observer_state.observe(lifecycle_poll(observer, 20))
    subscriber_1_state.observe(lifecycle_poll(subscriber_1, 20))
    subscriber_2_state.observe(lifecycle_poll(subscriber_2, 20))
  }
  guard observer_state.shared_done &&
    subscriber_1_state.shared_done &&
    subscriber_2_state.shared_done else {
    fail("the fan-out subscribers did not observe the final withdrawal")
  }
}

///|
fn interop_announce_subscribe(context : InteropContext) -> Unit raise {
  let deadline = @env.now() + 3000UL
  let publisher = context.connect("publisher")
  defer publisher.client.close()
  let subscriber = context.connect("subscriber")
  defer subscriber.client.close()
  let track_namespace = @protocol.TrackNamespace::{
    fields: [b"moq-test", b"interop"],
  }
  let (publication, notices, _) = drive_session_result(
    publisher.operations.publish_namespace(track_namespace, []),
    publisher.driver,
  )
  let publication = publication.to_uint64()
  interop_wait_namespace_accepted(publisher, publication, notices, 2000UL)

  let track = @protocol.TrackName::from_utf8_fields(
    ["moq-test", "interop"],
    "test-track",
  )
  let (subscription, notices, _) = drive_session_result(
    subscriber.operations.subscribe_track(track),
    subscriber.driver,
  )
  let subscription = subscription.to_uint64()
  let mut subscribed = false
  for notice in notices {
    match notice {
      Subscribe(LocalSubscribeEstablishedNotice(id, _)) if id.to_uint64() ==
        subscription => subscribed = true
      Subscribe(LocalSubscribeRejectedNotice(_, error)) =>
        fail("SUBSCRIBE rejected: \{error.to_repr()}")
      Lifecycle(SessionEndedNotice(end)) =>
        fail("relay ended the subscriber session: \{end.to_repr()}")
      _ => ()
    }
  }
  while !subscribed && @env.now() < deadline {
    ignore(interop_service_publisher(publisher, 10))
    for notice in lifecycle_poll(subscriber, 20) {
      match notice {
        Subscribe(LocalSubscribeEstablishedNotice(id, _)) if id.to_uint64() ==
          subscription => subscribed = true
        Subscribe(LocalSubscribeRejectedNotice(_, error)) =>
          fail("SUBSCRIBE rejected: \{error.to_repr()}")
        Lifecycle(SessionEndedNotice(end)) =>
          fail("relay ended the subscriber session: \{end.to_repr()}")
        _ => ()
      }
    }
  }
  guard subscribed else { fail("timed out waiting for SUBSCRIBE_OK") }
}

///|
fn interop_subscribe_before_announce(context : InteropContext) -> Unit raise {
  let deadline = @env.now() + 3500UL
  let subscriber = context.connect("subscriber")
  defer subscriber.client.close()
  let track = @protocol.TrackName::from_utf8_fields(
    ["moq-test", "interop"],
    "test-track",
  )
  let (subscription, notices, _) = drive_session_result(
    subscriber.operations.subscribe_track(track),
    subscriber.driver,
  )
  let subscription = subscription.to_uint64()
  let mut subscribed = false
  let mut rejected = false
  for notice in notices {
    match notice {
      Subscribe(LocalSubscribeEstablishedNotice(id, _)) if id.to_uint64() ==
        subscription => subscribed = true
      Subscribe(LocalSubscribeRejectedNotice(id, _)) if id.to_uint64() ==
        subscription => rejected = true
      Lifecycle(SessionEndedNotice(end)) =>
        fail("relay ended the subscriber session: \{end.to_repr()}")
      _ => ()
    }
  }
  let early_deadline = @env.now() + 200UL
  while !subscribed && !rejected && @env.now() < early_deadline {
    for notice in lifecycle_poll(subscriber, 20) {
      match notice {
        Subscribe(LocalSubscribeEstablishedNotice(id, _)) if id.to_uint64() ==
          subscription => subscribed = true
        Subscribe(LocalSubscribeRejectedNotice(id, _)) if id.to_uint64() ==
          subscription => rejected = true
        Lifecycle(SessionEndedNotice(end)) =>
          fail("relay ended the subscriber session: \{end.to_repr()}")
        _ => ()
      }
    }
  }

  let publisher = context.connect("publisher")
  defer publisher.client.close()
  let track_namespace = @protocol.TrackNamespace::{
    fields: [b"moq-test", b"interop"],
  }
  let (publication, notices, _) = drive_session_result(
    publisher.operations.publish_namespace(track_namespace, []),
    publisher.driver,
  )
  let publication = publication.to_uint64()
  let mut accepted = false
  for notice in notices {
    match notice {
      Namespace(LocalNamespacePublicationAcceptedNotice(id, _)) if id.to_uint64() ==
        publication => accepted = true
      Namespace(LocalNamespacePublicationRejectedNotice(_, _, error)) =>
        fail("PUBLISH_NAMESPACE rejected: \{error.to_repr()}")
      Lifecycle(SessionEndedNotice(end)) =>
        fail("relay ended the publisher session: \{end.to_repr()}")
      _ => ()
    }
  }
  while (!accepted || (!subscribed && !rejected)) && @env.now() < deadline {
    for notice in interop_service_publisher(publisher, 10) {
      match notice {
        Namespace(LocalNamespacePublicationAcceptedNotice(id, _)) if id.to_uint64() ==
          publication => accepted = true
        Namespace(LocalNamespacePublicationRejectedNotice(_, _, error)) =>
          fail("PUBLISH_NAMESPACE rejected: \{error.to_repr()}")
        _ => ()
      }
    }
    for notice in lifecycle_poll(subscriber, 20) {
      match notice {
        Subscribe(LocalSubscribeEstablishedNotice(id, _)) if id.to_uint64() ==
          subscription => subscribed = true
        Subscribe(LocalSubscribeRejectedNotice(id, _)) if id.to_uint64() ==
          subscription => rejected = true
        Lifecycle(SessionEndedNotice(end)) =>
          fail("relay ended the subscriber session: \{end.to_repr()}")
        _ => ()
      }
    }
  }
  guard accepted else {
    fail("timed out waiting for PUBLISH_NAMESPACE acceptance")
  }
  guard subscribed || rejected else {
    fail("subscriber did not handle the early SUBSCRIBE gracefully")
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
