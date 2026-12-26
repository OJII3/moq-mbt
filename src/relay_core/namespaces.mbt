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
fn RelayCore::handle_control_notice(
  self : RelayCore,
  conn : RelayConnection,
  notice : @session.ControlNotice,
) -> Unit {
  match notice {
    HandshakeCompleteNotice(_) => self.sync_namespaces_to_connection(conn)
    ControlGoAwayReceivedNotice(_uri, _timeout_ms) =>
      self.handle_peer_goaway(conn)
    _ => ()
  }
}

///|
/// Handle a control GOAWAY received from the peer. The peer will not accept
/// new requests initiated by the relay, so the relay stops starting new
/// outgoing PUBLISH requests and upstream FETCH jobs on this connection while
/// still serving existing work and peer-initiated requests until the session
/// drains. No new GOAWAY is sent in response; the peer continues draining its
/// own side.
fn RelayCore::handle_peer_goaway(
  self : RelayCore,
  conn : RelayConnection,
) -> Unit {
  ignore(self)
  conn.draining = true
}

///|
/// Handle a GOAWAY received on one of the relay's request streams. The peer
/// will not process more of that request, so the relay stops or cancels the
/// matching outgoing PUBLISH, relayed upstream FETCH, subscription link,
/// namespace publication, or SUBSCRIBE_TRACKS registration.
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
  match conn.upstream_fetch_jobs.get(request_id) {
    Some(job_id) =>
      match self.upstream_fetches.get(job_id) {
        Some(job) => {
          let error = @protocol.RequestErrorMessage::{
            code: 6UL,
            retry_interval: 0UL,
            reason: b"",
            redirect: b"",
          }
          self.cancel_upstream_fetch_request(job)
          self.fail_upstream_fetch_job(job, error)
        }
        None => ()
      }
    None => ()
  }
  match conn.links_by_stream.get(stream) {
    Some(link) =>
      if link.active && !link.done_sent && !link.stopping {
        link.stopping = true
        if link.pending_done is None {
          link.pending_done = Some({ code: 2UL, reason: b"", })
        }
        self.try_complete_link(link)
      }
    None => ()
  }
  match conn.namespace_publishers.get(request_id) {
    Some(key) => {
      conn.namespace_publishers.remove(request_id)
      self.remove_namespace_publisher_ref(conn.id, request_id, key)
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
  if conn.closing || conn.failed() {
    return false
  }
  match conn.operations.publish_application_namespace(track_namespace) {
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
    if conn.closing || conn.failed() {
      continue
    }
    match conn.operations.withdraw_application_namespace(track_namespace) {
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
      self.handle_namespace_publisher_ended(conn, token)
    PeerNamespaceAcceptanceRevokedNotice(token) =>
      self.handle_namespace_publisher_ended(conn, token)
    PeerNamespaceSubscriptionRequestedNotice(token, prefix) =>
      self.handle_namespace_subscription_requested(conn, token, prefix)
    PeerNamespaceSubscriptionUpdateRequestedNotice(update, prefix) =>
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
  let key = namespace_key(track_namespace)
  if !self.namespaces.contains(key) &&
    self.namespaces.length().to_uint64() >= self.config.max_namespaces {
    let error = @protocol.RequestErrorMessage::{
      code: 0x9UL,
      retry_interval: 0UL,
      reason: b"",
      redirect: b"",
    }
    match conn.operations.reject_namespace_publication(token, error) {
      Ok(_) => ()
      Err(Driver(_)) => self.queue_cleanup(conn.id)
      Err(Session(error)) => self.record_session_error(conn.id, error)
    }
    return
  }
  match conn.operations.accept_namespace_publication(token) {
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
  match conn.operations.accept_namespace_update(update, response) {
    Ok(_) => ()
    Err(Driver(_)) => self.queue_cleanup(conn.id)
    Err(Session(error)) => {
      self.record_session_error(conn.id, error)
      let error = @protocol.RequestErrorMessage::{
        code: 0x0UL,
        retry_interval: 0UL,
        reason: b"",
        redirect: b"",
      }
      match conn.operations.reject_namespace_update(update, error) {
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
) -> Unit {
  match conn.namespace_publishers.remove_and_get(token.request_id()) {
    Some(key) =>
      self.remove_namespace_publisher_ref(conn.id, token.request_id(), key)
    None => ()
  }
}

///|
fn RelayCore::remove_namespace_publisher_ref(
  self : RelayCore,
  connection_id : Int64,
  request_id : @session.RequestId,
  key : String,
) -> Unit {
  match self.namespaces.get(key) {
    Some(hub) =>
      if hub.remove_publisher(connection_id, request_id) &&
        hub.publishers.is_empty() {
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
  let matching : Array[@protocol.TrackNamespace] = []
  for key in sorted_string_keys(self.namespaces) {
    guard self.namespaces.get(key) is Some(hub) else { continue }
    if namespace_has_prefix(hub.track_namespace, prefix) {
      matching.push(hub.track_namespace)
    }
  }
  match conn.operations.accept_namespace_subscription(token, matching) {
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
  let response = @protocol.RequestOkMessage::{
    parameters: [],
    properties: b"",
  }
  match conn.operations.accept_namespace_subscription_update(update, response) {
    Ok(_) => self.advertise_matching_namespaces(conn, prefix)
    Err(Driver(_)) => self.queue_cleanup(conn.id)
    Err(Session(error)) => {
      self.record_session_error(conn.id, error)
      let error = @protocol.RequestErrorMessage::{
        code: 0x0UL,
        retry_interval: 0UL,
        reason: b"",
        redirect: b"",
      }
      match
        conn.operations.reject_namespace_subscription_update(update, error) {
        Ok(_) => ()
        Err(Driver(_)) => self.queue_cleanup(conn.id)
        Err(Session(error)) => self.record_session_error(conn.id, error)
      }
    }
  }
}
