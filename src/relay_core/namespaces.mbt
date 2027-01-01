///|
fn namespace_has_prefix(
  track_namespace : @protocol.TrackNamespace,
  prefix : @protocol.TrackNamespace,
) -> Bool {
  track_namespace.fields.has_prefix(prefix.fields)
}

///|
fn namespace_prefixes_overlap(
  left : @protocol.TrackNamespace,
  right : @protocol.TrackNamespace,
) -> Bool {
  namespace_has_prefix(left, right) || namespace_has_prefix(right, left)
}

///|
fn track_has_namespace_prefix(
  track : @protocol.TrackName,
  prefix : @protocol.TrackNamespace,
) -> Bool {
  track.namespace_fields.has_prefix(prefix.fields)
}

///|
fn relay_has_unknown_mandatory_track_property(properties : Bytes) -> Bool {
  match @protocol.unknown_mandatory_track_property(properties) {
    Ok(Some(_)) => true
    _ => false
  }
}

///|
fn RelayCore::handle_control_notice(
  self : RelayCore,
  conn : RelayConnection,
  notice : @session.ControlNotice,
) -> Unit {
  match notice {
    HandshakeCompleteNotice(_) => self.sync_namespaces_to_connection(conn)
    ControlGoAwayReceivedNotice(uri, timeout_ms) =>
      self.handle_peer_goaway(conn, uri, timeout_ms)
    _ => ()
  }
}

///|
/// Draft 22 §9.2: after a control GOAWAY the endpoint SHOULD NOT initiate
/// new requests, while existing subscription state is unaffected.
fn RelayCore::handle_peer_goaway(
  self : RelayCore,
  conn : RelayConnection,
  _uri : Bytes,
  timeout_ms : UInt64,
) -> Unit {
  conn.draining = true
  conn.peer_drain_deadline_ms = if timeout_ms == 0UL {
    None
  } else {
    Some(@primitives.deadline_after(self.now_ms, timeout_ms))
  }
}

///|
/// Draft 22 §9.2: a GOAWAY on a request stream migrates only that request;
/// the receiver closes the old stream with FIN, reset, or PUBLISH_DONE.
fn RelayCore::handle_request_goaway(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
  stream : @session.StreamId,
) -> Unit {
  if conn.outgoing_publishes.contains(request_id) {
    self.stop_outgoing_publish(conn, request_id)
    return
  }
  match conn.upstream_subscriptions.get(request_id) {
    Some(subscription) => {
      let key = subscription.track_key
      if !conn.closing && !self.port_failed(conn) {
        match self.stamp(conn).cancel_request(request_id) {
          Ok(_) => ()
          Err(Driver(_)) => self.queue_cleanup(conn.id)
          Err(Session(error)) => self.record_session_error(conn.id, error)
        }
      }
      conn.upstream_subscriptions.remove(request_id)
      self.remove_source_from_track(
        key,
        conn.id,
        request_id,
        @protocol.publish_done_going_away,
        true,
      )
      self.fail_upstream_fetches_for_publisher_ref(
        conn, request_id, @protocol.publish_done_going_away, b"",
      )
      let has_publishers = match self.tracks.get(key) {
        Some(hub) => !hub.publishers.is_empty()
        None => false
      }
      if !has_publishers &&
        !self.has_pending_upstream_subscription_for_track(key) {
        self.reject_pending_subscriptions_for_track(
          key, @protocol.request_error_going_away,
        )
      }
      self.cancel_upstream_subscriptions_without_demand(key)
      self.maybe_remove_empty_track(key)
      return
    }
    None => ()
  }
  match conn.upstream_fetch_jobs.get(request_id) {
    Some(job_id) =>
      match self.upstream_fetches.get(job_id) {
        Some(job) => {
          let error = @protocol.RequestErrorMessage::going_away()
          self.cancel_upstream_fetch_request(job)
          self.fail_upstream_fetch_job(job, error)
        }
        None => ()
      }
    None => ()
  }
  match conn.links_by_stream.get(stream) {
    Some(link) => if !link.stopping { self.begin_link_stop(conn, link) }
    None => ()
  }
  match conn.namespace_publishers.get(request_id) {
    Some(key) => {
      conn.namespace_publishers.remove(request_id)
      self.remove_namespace_publisher_ref(
        conn, request_id, key, @protocol.publish_done_going_away,
      )
    }
    None => ()
  }
  if conn.subscribe_tracks.contains(request_id) {
    self.remove_subscribe_tracks_registration(conn, request_id)
  }
  self.remove_pending_subscription_by_request(conn.id, request_id)
}

///|
fn RelayCore::send_application_namespace(
  self : RelayCore,
  conn : RelayConnection,
  track_namespace : @protocol.TrackNamespace,
) -> Bool {
  if conn.closing || self.port_failed(conn) {
    return false
  }
  match self.stamp(conn).publish_application_namespace(track_namespace) {
    Ok(_) => true
    Err(Driver(_)) => {
      self.queue_cleanup(conn.id)
      false
    }
    Err(Session(error)) => {
      self.record_session_error(conn.id, error)
      true
    }
  }
}

///|
fn RelayCore::sync_namespaces_to_connection(
  self : RelayCore,
  conn : RelayConnection,
) -> Unit {
  for key in sorted_string_keys(self.namespaces) {
    guard self.namespaces.get(key) is Some(hub) else { continue }
    if !self.send_application_namespace(conn, hub.track_namespace) {
      break
    }
  }
}

///|
fn RelayCore::advertise_matching_namespaces(
  self : RelayCore,
  conn : RelayConnection,
  prefix : @protocol.TrackNamespace,
) -> Unit {
  for key in sorted_string_keys(self.namespaces) {
    guard self.namespaces.get(key) is Some(hub) else { continue }
    if namespace_has_prefix(hub.track_namespace, prefix) {
      if !self.send_application_namespace(conn, hub.track_namespace) {
        break
      }
    }
  }
}

///|
fn RelayCore::broadcast_namespace_available(
  self : RelayCore,
  track_namespace : @protocol.TrackNamespace,
) -> Unit {
  for id in self.connection_ids() {
    guard self.connections.get(id) is Some(conn) else { continue }
    ignore(self.send_application_namespace(conn, track_namespace))
  }
}

///|
fn RelayCore::broadcast_namespace_withdrawn(
  self : RelayCore,
  track_namespace : @protocol.TrackNamespace,
) -> Unit {
  for id in self.connection_ids() {
    guard self.connections.get(id) is Some(conn) else { continue }
    if conn.closing || self.port_failed(conn) {
      continue
    }
    match self.stamp(conn).withdraw_application_namespace(track_namespace) {
      Ok(_) => ()
      Err(Driver(_)) => self.queue_cleanup(conn.id)
      Err(Session(error)) => self.record_session_error(conn.id, error)
    }
  }
}

///|
fn RelayCore::handle_namespace_notice(
  self : RelayCore,
  conn : RelayConnection,
  notice : @session.NamespaceNotice,
) -> Unit {
  match notice {
    PeerNamespacePublicationRequestedNotice(token, track_namespace, _parameters) =>
      self.handle_namespace_publication(conn, token, track_namespace)
    PeerNamespaceUpdateRequestedNotice(update, _parameters) =>
      self.handle_namespace_update(conn, update)
    PeerNamespaceWithdrawnNotice(token) =>
      self.handle_namespace_publisher_ended(
        conn, token, @protocol.publish_done_track_ended,
      )
    PeerNamespaceAcceptanceRevokedNotice(token) =>
      self.handle_namespace_publisher_ended(
        conn, token, @protocol.publish_done_track_ended,
      )
    PeerNamespaceSubscriptionRequestedNotice(token, prefix, _parameters) =>
      self.handle_namespace_subscription_requested(conn, token, prefix)
    PeerNamespaceSubscriptionUpdateRequestedNotice(update, prefix, _parameters) =>
      self.handle_namespace_subscription_update(conn, update, prefix)
    _ => ()
  }
}

///|
fn RelayCore::handle_namespace_publication(
  self : RelayCore,
  conn : RelayConnection,
  token : @session.InboundRequest,
  track_namespace : @protocol.TrackNamespace,
) -> Unit {
  if track_namespace.is_reserved() {
    let error = @protocol.RequestErrorMessage::does_not_exist()
    match self.stamp(conn).reject_namespace_publication(token, error) {
      Ok(_) => ()
      Err(Driver(_)) => self.queue_cleanup(conn.id)
      Err(Session(error)) => self.record_session_error(conn.id, error)
    }
    return
  }
  let key = namespace_key(track_namespace)
  if !self.namespaces.contains(key) &&
    self.namespaces.length().to_uint64() >= self.config.max_namespaces {
    let error = @protocol.RequestErrorMessage::excessive_load()
    match self.stamp(conn).reject_namespace_publication(token, error) {
      Ok(_) => ()
      Err(Driver(_)) => self.queue_cleanup(conn.id)
      Err(Session(error)) => self.record_session_error(conn.id, error)
    }
    return
  }
  match self.stamp(conn).accept_namespace_publication(token) {
    Ok(_) => ()
    Err(Driver(_)) => {
      self.queue_cleanup(conn.id)
      return
    }
    Err(Session(error)) => {
      self.record_session_error(conn.id, error)
      return
    }
  }
  let mut created = false
  match self.namespaces.get(key) {
    Some(hub) => hub.add_publisher(conn.id, token.request_id())
    None => {
      let hub = HubNamespace::{ track_namespace, publishers: [], }
      hub.add_publisher(conn.id, token.request_id())
      self.namespaces[key] = hub
      created = true
    }
  }
  conn.namespace_publishers[token.request_id()] = key
  if created {
    self.broadcast_namespace_available(track_namespace)
  }
  self.route_namespace_publisher(conn, token.request_id(), track_namespace)
}

///|
fn RelayCore::handle_namespace_update(
  self : RelayCore,
  conn : RelayConnection,
  update : @session.InboundRequestUpdate,
) -> Unit {
  let response = @protocol.RequestOkMessage::{
    parameters: [],
    properties: b"",
  }
  match self.stamp(conn).accept_namespace_update(update, response) {
    Ok(_) => ()
    Err(Driver(_)) => self.queue_cleanup(conn.id)
    Err(Session(error)) => {
      self.record_session_error(conn.id, error)
      let error = @protocol.RequestErrorMessage::internal_error()
      match self.stamp(conn).reject_namespace_update(update, error) {
        Ok(_) => ()
        Err(Driver(_)) => self.queue_cleanup(conn.id)
        Err(Session(error)) => self.record_session_error(conn.id, error)
      }
    }
  }
}

///|
fn RelayCore::handle_namespace_publisher_ended(
  self : RelayCore,
  conn : RelayConnection,
  token : @session.InboundRequest,
  code : UInt64,
) -> Unit {
  match conn.namespace_publishers.remove_and_get(token.request_id()) {
    Some(key) =>
      self.remove_namespace_publisher_ref(conn, token.request_id(), key, code)
    None => ()
  }
}

///|
fn RelayCore::remove_namespace_publisher_ref(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
  key : String,
  code : UInt64,
) -> Unit {
  self.cancel_upstream_subscriptions_for_namespace_publisher(
    conn, request_id, code,
  )
  match self.namespaces.get(key) {
    Some(hub) =>
      if hub.remove_publisher(conn.id, request_id) && hub.publishers.is_empty() {
        let track_namespace = hub.track_namespace
        self.namespaces.remove(key)
        self.broadcast_namespace_withdrawn(track_namespace)
      }
    None => ()
  }
}

///|
fn RelayCore::handle_namespace_subscription_requested(
  self : RelayCore,
  conn : RelayConnection,
  token : @session.InboundRequest,
  prefix : @protocol.TrackNamespace,
) -> Unit {
  if prefix.is_reserved() {
    let error = @protocol.RequestErrorMessage::does_not_exist()
    match self.stamp(conn).reject_namespace_subscription(token, error) {
      Ok(_) => ()
      Err(Driver(_)) => self.queue_cleanup(conn.id)
      Err(Session(error)) => self.record_session_error(conn.id, error)
    }
    return
  }
  let matching : Array[@protocol.TrackNamespace] = []
  for key in sorted_string_keys(self.namespaces) {
    guard self.namespaces.get(key) is Some(hub) else { continue }
    if namespace_has_prefix(hub.track_namespace, prefix) {
      matching.push(hub.track_namespace)
    }
  }
  match self.stamp(conn).accept_namespace_subscription(token, matching) {
    Ok(_) => ()
    Err(Driver(_)) => self.queue_cleanup(conn.id)
    Err(Session(error)) => self.record_session_error(conn.id, error)
  }
}

///|
fn RelayCore::handle_namespace_subscription_update(
  self : RelayCore,
  conn : RelayConnection,
  update : @session.InboundRequestUpdate,
  prefix : @protocol.TrackNamespace,
) -> Unit {
  if prefix.is_reserved() {
    let error = @protocol.RequestErrorMessage::does_not_exist()
    match self.stamp(conn).reject_namespace_subscription_update(update, error) {
      Ok(_) => ()
      Err(Driver(_)) => self.queue_cleanup(conn.id)
      Err(Session(error)) => self.record_session_error(conn.id, error)
    }
    return
  }
  let response = @protocol.RequestOkMessage::{
    parameters: [],
    properties: b"",
  }
  match
    self.stamp(conn).accept_namespace_subscription_update(update, response) {
    Ok(_) => self.advertise_matching_namespaces(conn, prefix)
    Err(Driver(_)) => self.queue_cleanup(conn.id)
    Err(Session(error)) => {
      self.record_session_error(conn.id, error)
      let error = @protocol.RequestErrorMessage::internal_error()
      match
        self.stamp(conn).reject_namespace_subscription_update(update, error) {
        Ok(_) => ()
        Err(Driver(_)) => self.queue_cleanup(conn.id)
        Err(Session(error)) => self.record_session_error(conn.id, error)
      }
    }
  }
}
