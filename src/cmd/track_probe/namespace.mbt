///|
priv enum NamespaceProbeStage {
  Established
  Discovered
  Withdrawn
  Ended
}

///|
priv struct NamespaceProbeState {
  subscription : UInt64
  subscription_stream : Int64
  track_namespace : @protocol.TrackNamespace
  independent_publish : UInt64
  independent_subscribe : UInt64?
  mut independent_alias : UInt64?
  mut independent_published : Bool
  mut independent_subscribed : Bool
  mut independent_object_received : Bool
  mut independent_group_finished : Bool
  mut publication : UInt64?
  mut publication_stream : Int64?
  mut established : Bool
  mut accepted : Bool
  mut discovered : Bool
  mut cancelling_publication : Bool
  mut withdrawn : Bool
  mut unavailable : Bool
  mut cancelling_subscription : Bool
  mut subscriber_session_ended : Bool
  mut publisher_session_ended : Bool
  mut ended : Bool
}

///|
/// Accept subscription requests the relay sends to a publisher and reply to
/// forwarding-state updates. The session refuses to open Object streams while
/// the relay's Forward State is zero, so a publisher must service these
/// requests before sending.
fn namespace_service_publisher(
  peer : LifecyclePeer,
  notices : Array[@session.SessionNotice],
) -> Array[@session.SessionNotice] raise {
  let processed : Array[@session.SessionNotice] = []
  for notice in notices {
    match notice {
      Subscribe(PeerSubscriptionRequestedNotice(request, _, _)) => {
        let (_, more, _) = drive_session_result(
          peer.operations.accept_subscription(request),
          peer.driver,
        )
        for item in more {
          processed.push(item)
        }
      }
      Subscribe(PeerSubscriptionUpdateRequestedNotice(update, _, _)) => {
        let response = @protocol.RequestOkMessage::{
          parameters: [],
          properties: [],
        }
        let (_, more, _) = drive_session_result(
          peer.operations.accept_subscription_update(update, response),
          peer.driver,
        )
        for item in more {
          processed.push(item)
        }
      }
      _ => ()
    }
  }
  notices + processed
}

///|
fn namespace_poll_publisher(
  peer : LifecyclePeer,
  timeout_ms : Int32,
) -> Array[@session.SessionNotice] raise {
  namespace_service_publisher(peer, lifecycle_poll(peer, timeout_ms))
}

///|
fn namespace_check_independent_publish(
  notices : Array[@session.SessionNotice],
  independent_publish : UInt64,
) -> Bool raise {
  let mut accepted = false
  for notice in notices {
    match notice {
      Publish(LocalPublishAcceptedNotice(id, _, _)) if id.to_uint64() ==
        independent_publish => accepted = true
      Publish(LocalPublishRejectedNotice(_, error)) =>
        fail("PUBLISH rejected (code \{error.code})")
      Lifecycle(SessionEndedNotice(end)) =>
        fail("Namespace probe publisher session ended: \{end.to_repr()}")
      _ => ()
    }
  }
  accepted
}

///|
fn NamespaceProbeState::observe(
  self : NamespaceProbeState,
  notices : Array[@session.SessionNotice],
  publisher : Bool,
) -> Unit raise {
  for notice in notices {
    match notice {
      Publish(LocalPublishAcceptedNotice(id, _, _)) if publisher &&
        id.to_uint64() == self.independent_publish =>
        self.independent_published = true
      Subscribe(LocalSubscribeEstablishedNotice(id, track_alias)) if !publisher &&
        Some(id.to_uint64()) == self.independent_subscribe => {
        self.independent_alias = Some(track_alias.to_uint64())
        self.independent_subscribed = true
      }
      Object(ObjectReceivedNotice(id, _, _, header, frames)) if !publisher &&
        Some(id.to_uint64()) == self.independent_subscribe => {
        guard Some(header.track_alias) == self.independent_alias &&
          header.group_id == 0UL &&
          !self.independent_object_received else {
          fail(
            "independent track Object did not match after Namespace cancellation",
          )
        }
        for frame in frames {
          guard frame.object_id == 0UL &&
            frame.properties == probe_properties() &&
            frame.payload == probe_payload(0UL, 0UL) else {
            fail("independent track Object contents did not match")
          }
        }
        self.independent_object_received = true
        println(
          "Received independent track group 0 after Namespace cancellation",
        )
      }
      Object(GroupFinishedNotice(id, group)) if !publisher &&
        Some(id.to_uint64()) == self.independent_subscribe => {
        guard group == 0UL && self.independent_object_received else {
          fail("independent track Group finished before its Object")
        }
        self.independent_group_finished = true
      }
      Namespace(LocalNamespaceSubscriptionEstablishedNotice(id, stream)) if !publisher &&
        id.to_uint64() == self.subscription => {
        guard stream.to_int64() == self.subscription_stream && !self.established else {
          fail("unexpected Namespace subscription establishment")
        }
        self.established = true
        println("SUBSCRIBE_NAMESPACE established")
      }
      Namespace(LocalNamespacePublicationAcceptedNotice(id, stream)) if publisher &&
        Some(id.to_uint64()) == self.publication => {
        guard Some(stream.to_int64()) == self.publication_stream &&
          !self.accepted else {
          fail("unexpected Namespace publication acceptance")
        }
        self.accepted = true
        println("PUBLISH_NAMESPACE accepted")
      }
      Namespace(LocalNamespaceDiscoveredNotice(id, track_namespace)) if !publisher &&
        id.to_uint64() == self.subscription => {
        guard self.established &&
          track_namespace == self.track_namespace &&
          !self.discovered else {
          fail("unexpected Namespace discovery")
        }
        self.discovered = true
        println("NAMESPACE discovered with matching prefix and suffix")
      }
      Namespace(LocalNamespaceWithdrawnNotice(id, stream)) if publisher &&
        Some(id.to_uint64()) == self.publication => {
        guard self.cancelling_publication &&
          Some(stream.to_int64()) == self.publication_stream else {
          fail("Namespace publication ended before cancellation")
        }
        self.withdrawn = true
        println("Namespace publication cancelled")
      }
      Namespace(LocalNamespaceNoLongerAvailableNotice(id, track_namespace)) if !publisher &&
        id.to_uint64() == self.subscription => {
        // Cancellation also clears discoveries locally. Require this notice
        // while discovery is still active, before cancelling the subscription.
        guard self.cancelling_publication &&
          !self.cancelling_subscription &&
          self.discovered &&
          track_namespace == self.track_namespace &&
          !self.unavailable else {
          fail("unexpected Namespace removal")
        }
        self.unavailable = true
        println("NAMESPACE_DONE received for withdrawn namespace")
      }
      Namespace(LocalNamespaceSubscriptionEndedNotice(id, stream)) if !publisher &&
        id.to_uint64() == self.subscription => {
        guard self.cancelling_subscription && stream == self.subscription_stream else {
          fail("Namespace subscription ended before cancellation")
        }
        self.ended = true
        println("Namespace subscription cancelled")
      }
      Namespace(LocalNamespacePublicationRejectedNotice(_, _, error)) =>
        fail("PUBLISH_NAMESPACE rejected (code \{error.code})")
      Namespace(PeerNamespacePublicationRejectedNotice(_, error)) =>
        fail("PUBLISH_NAMESPACE rejected (code \{error.code})")
      Namespace(LocalNamespaceSubscriptionRejectedNotice(_, _, error)) =>
        fail("SUBSCRIBE_NAMESPACE rejected (code \{error.code})")
      Namespace(PeerNamespaceSubscriptionRejectedNotice(_, error)) =>
        fail("SUBSCRIBE_NAMESPACE rejected (code \{error.code})")
      Namespace(LocalNamespaceAcceptanceRevokedNotice(_, _)) =>
        fail("Namespace publication acceptance revoked")
      Namespace(PeerNamespaceAcceptanceRevokedNotice(_)) =>
        fail("Namespace publication acceptance revoked")
      Lifecycle(SessionEndedNotice(end)) =>
        if publisher && self.cancelling_publication && self.withdrawn {
          self.publisher_session_ended = true
          println(
            "relay closed the Namespace publisher session after withdrawal ({end.to_repr()})",
          )
        } else if !publisher && self.cancelling_subscription {
          self.subscriber_session_ended = true
          self.ended = true
          println(
            "relay closed the Namespace subscriber session after cancellation ({end.to_repr()})",
          )
        } else {
          let peer_role = if publisher { "publisher" } else { "subscriber" }
          fail("Namespace probe \{peer_role} session ended: \{end.to_repr()}")
        }
      _ => ()
    }
  }
}

///|
fn NamespaceProbeState::reached(
  self : NamespaceProbeState,
  publisher : LifecyclePeer,
  subscriber : LifecyclePeer,
  stage : NamespaceProbeStage,
) -> Bool {
  match stage {
    Established => self.established
    Discovered => self.accepted && self.discovered
    Withdrawn =>
      self.withdrawn &&
      self.unavailable &&
      publisher.closed_streams.get(self.publication_stream.unwrap()) is Some(_)
    Ended =>
      self.ended &&
      (
        subscriber.closed_streams.get(self.subscription_stream) is Some(_) ||
        self.subscriber_session_ended
      )
  }
}

///|
fn wait_namespace_stage(
  publisher : LifecyclePeer,
  subscriber : LifecyclePeer,
  state : NamespaceProbeState,
  stage : NamespaceProbeStage,
) -> Unit raise {
  let deadline = @env.now() + 30000UL
  while !state.reached(publisher, subscriber, stage) && @env.now() < deadline {
    state.observe(namespace_poll_publisher(publisher, 20), true)
    state.observe(lifecycle_poll(subscriber, 20), false)
  }
  guard state.reached(publisher, subscriber, stage) else {
    let description = match stage {
      Established => "subscription establishment"
      Discovered => "publication acceptance and discovery"
      Withdrawn => "withdrawal notification and publication stream shutdown"
      Ended => "subscription ending and stream shutdown"
    }
    fail("timed out waiting for Namespace \{description}")
  }
}

///|
/// Run the namespace publish and subscribe probe against `host`.
pub fn run_namespace(
  host : String,
  port : Int32,
  path : String,
  insecure : Bool,
) -> Unit raise {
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
  let prefix = @protocol.TrackNamespace::{
    fields: [b"interop", @utf8.encode("namespace-\{@env.now()}")],
  }
  let track_namespace = @protocol.TrackNamespace::{
    fields: prefix.fields + [b"child"],
  }
  let independent_track = lifecycle_track("namespace-independent")
  let (independent_publish, publish_notices, publish_opened) = drive_session_result(
    publisher_operations.publish_track(independent_track, 7UL),
    publisher.driver,
  )
  let independent_publish = independent_publish.to_uint64()
  let publish_stream = lifecycle_request_stream(
    publish_opened, independent_publish,
  )
  let publisher_notices = namespace_service_publisher(
    publisher, publish_notices,
  )
  let mut independent_published = namespace_check_independent_publish(
    publisher_notices, independent_publish,
  )
  let publish_deadline = @env.now() + 30000UL
  while !independent_published && @env.now() < publish_deadline {
    let polled = namespace_poll_publisher(publisher, 20)
    if namespace_check_independent_publish(polled, independent_publish) {
      independent_published = true
    }
    for notice in polled {
      publisher_notices.push(notice)
    }
  }
  guard independent_published else {
    fail("timed out waiting for independent track PUBLISH acceptance")
  }
  let (subscription, notices, opened) = drive_session_result(
    subscriber_operations.subscribe_namespace(prefix),
    subscriber.driver,
  )
  let subscription = subscription.to_uint64()
  let (independent_subscribe, subscribe_notices, _) = drive_session_result(
    subscriber_operations.subscribe_track(independent_track),
    subscriber.driver,
  )
  let independent_subscribe = independent_subscribe.to_uint64()
  let state = NamespaceProbeState::{
    subscription,
    subscription_stream: lifecycle_request_stream(opened, subscription),
    track_namespace,
    independent_publish,
    independent_subscribe: Some(independent_subscribe),
    independent_alias: None,
    independent_published: false,
    independent_subscribed: false,
    independent_object_received: false,
    independent_group_finished: false,
    publication: None,
    publication_stream: None,
    established: false,
    accepted: false,
    discovered: false,
    cancelling_publication: false,
    withdrawn: false,
    unavailable: false,
    cancelling_subscription: false,
    subscriber_session_ended: false,
    publisher_session_ended: false,
    ended: false,
  }
  state.observe(publisher_notices, true)
  state.observe(subscribe_notices, false)
  state.observe(notices, false)
  wait_namespace_stage(publisher, subscriber, state, Established)
  let deadline = @env.now() + 30000UL
  while (!state.independent_published || !state.independent_subscribed) &&
        @env.now() < deadline {
    state.observe(namespace_poll_publisher(publisher, 20), true)
    state.observe(lifecycle_poll(subscriber, 20), false)
  }
  guard state.independent_published && state.independent_subscribed else {
    fail("independent track publication or subscription was not established")
  }

  let (publication, notices, opened) = drive_session_result(
    publisher_operations.publish_namespace(track_namespace, []),
    publisher.driver,
  )
  let publication = publication.to_uint64()
  state.publication = Some(publication)
  state.publication_stream = Some(lifecycle_request_stream(opened, publication))
  state.observe(notices, true)
  wait_namespace_stage(publisher, subscriber, state, Discovered)

  state.cancelling_publication = true
  let (_, notices, _) = drive_session_result(
    publisher_operations.cancel_request(RequestId(publication)),
    publisher.driver,
  )
  state.observe(notices, true)
  wait_namespace_stage(publisher, subscriber, state, Withdrawn)
  println("Namespace publication request stream shutdown completed")
  if state.publisher_session_ended {
    println("relay closed the publisher session after Namespace withdrawal")
  }

  state.cancelling_subscription = true
  let (_, notices, _) = drive_session_result(
    subscriber_operations.cancel_request(RequestId(subscription)),
    subscriber.driver,
  )
  state.observe(notices, false)
  wait_namespace_stage(publisher, subscriber, state, Ended)
  if subscriber.closed_streams.get(state.subscription_stream) is Some(_) {
    println("Namespace subscription request stream shutdown completed")
  } else {
    println(
      "Namespace subscriber session closed after subscription cancellation",
    )
  }
  if state.subscriber_session_ended {
    println("relay closed the subscriber session after Namespace cancellation")
    fail(
      "Namespace cancellation closed the session before independent track continuation",
    )
  }
  // The independent track publication and its subscription are separate from
  // the namespace publication. Send one more group on the same publisher and
  // verify that the subscription still receives it after the namespace ended.
  let (_, _, object_streams) = drive_session_result(
    publisher.operations.open_object_stream(StreamId(publish_stream), {
      track_alias: 7UL,
      group_id: 0UL,
      subgroup_id_mode: Zero,
      publisher_priority: Some(128),
      end_of_group: true,
      first_object: true,
      has_properties: true,
    }),
    publisher.driver,
  )
  let mut object_stream : Int64? = None
  for (purpose, stream) in object_streams {
    match purpose {
      Object(_) => object_stream = Some(stream)
      _ => ()
    }
  }
  let object_stream = object_stream.unwrap()
  ignore(
    drive_session_result(
      publisher.operations.send_object(StreamId(object_stream), {
        object_id: 0UL,
        status: Normal,
        properties: probe_properties(),
        payload: probe_payload(0UL, 0UL),
      }),
      publisher.driver,
    ),
  )
  ignore(
    drive_session_result(
      publisher.operations.finish_object_stream(StreamId(object_stream)),
      publisher.driver,
    ),
  )
  let deadline = @env.now() + 30000UL
  while (
          !state.independent_object_received ||
          !state.independent_group_finished
        ) &&
        @env.now() < deadline {
    state.observe(namespace_poll_publisher(publisher, 20), true)
    state.observe(lifecycle_poll(subscriber, 20), false)
  }
  guard state.independent_object_received && state.independent_group_finished else {
    fail(
      "independent track did not continue after Namespace subscription ended",
    )
  }
  println("Independent track continued after Namespace subscription ended")
  println(
    "Verified Namespace discovery, withdrawal, and subscription cancellation",
  )
}
