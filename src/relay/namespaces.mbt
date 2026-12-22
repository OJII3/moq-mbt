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
fn RelayServer::handle_control_notice(
  self : RelayServer,
  conn : RelayConnection,
  notice : @session.ControlNotice,
) -> Unit {
  match notice {
    HandshakeCompleteNotice(_) => self.sync_namespaces_to_connection(conn)
    _ => ()
  }
}

///|
fn RelayServer::send_application_namespace(
  self : RelayServer,
  conn : RelayConnection,
  track_namespace : @protocol.TrackNamespace,
) -> Bool {
  if conn.closing || conn.driver.failed() {
    return false
  }
  match conn.operations.publish_application_namespace(track_namespace) {
    Ok(_) => true
    Err(Driver(_)) => {
      self.queue_cleanup(conn.id)
      false
    }
    Err(Session(_)) => true
  }
}

///|
fn RelayServer::sync_namespaces_to_connection(
  self : RelayServer,
  conn : RelayConnection,
) -> Unit {
  let keys : Array[String] = []
  for (key, _) in self.namespaces {
    keys.push(key)
  }
  for key in keys {
    guard self.namespaces.get(key) is Some(hub) else { continue }
    if !self.send_application_namespace(conn, hub.track_namespace) {
      break
    }
  }
}

///|
fn RelayServer::advertise_matching_namespaces(
  self : RelayServer,
  conn : RelayConnection,
  prefix : @protocol.TrackNamespace,
) -> Unit {
  let keys : Array[String] = []
  for (key, _) in self.namespaces {
    keys.push(key)
  }
  for key in keys {
    guard self.namespaces.get(key) is Some(hub) else { continue }
    if namespace_has_prefix(hub.track_namespace, prefix) {
      if !self.send_application_namespace(conn, hub.track_namespace) {
        break
      }
    }
  }
}

///|
fn RelayServer::broadcast_namespace_available(
  self : RelayServer,
  track_namespace : @protocol.TrackNamespace,
) -> Unit {
  for id in self.connection_ids() {
    guard self.connections.get(id) is Some(conn) else { continue }
    ignore(self.send_application_namespace(conn, track_namespace))
  }
}

///|
fn RelayServer::broadcast_namespace_withdrawn(
  self : RelayServer,
  track_namespace : @protocol.TrackNamespace,
) -> Unit {
  for id in self.connection_ids() {
    guard self.connections.get(id) is Some(conn) else { continue }
    if conn.closing || conn.driver.failed() {
      continue
    }
    match conn.operations.withdraw_application_namespace(track_namespace) {
      Ok(_) => ()
      Err(Driver(_)) => self.queue_cleanup(conn.id)
      Err(Session(_)) => ()
    }
  }
}

///|
fn RelayServer::handle_namespace_notice(
  self : RelayServer,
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
fn RelayServer::handle_namespace_publication(
  self : RelayServer,
  conn : RelayConnection,
  token : @session.InboundRequest,
  track_namespace : @protocol.TrackNamespace,
) -> Unit {
  match conn.operations.accept_namespace_publication(token) {
    Ok(_) => ()
    Err(Driver(_)) => {
      self.queue_cleanup(conn.id)
      return
    }
    Err(Session(_)) => return
  }
  let key = namespace_key(track_namespace)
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
fn RelayServer::handle_namespace_update(
  self : RelayServer,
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
    Err(Session(_)) => {
      let error = @protocol.RequestErrorMessage::{
        code: 0x0UL,
        retry_interval: 0UL,
        reason: b"",
        redirect: b"",
      }
      match conn.operations.reject_namespace_update(update, error) {
        Ok(_) => ()
        Err(Driver(_)) => self.queue_cleanup(conn.id)
        Err(Session(_)) => ()
      }
    }
  }
}

///|
fn RelayServer::handle_namespace_publisher_ended(
  self : RelayServer,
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
fn RelayServer::remove_namespace_publisher_ref(
  self : RelayServer,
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
fn RelayServer::handle_namespace_subscription_requested(
  self : RelayServer,
  conn : RelayConnection,
  token : @session.InboundRequest,
  prefix : @protocol.TrackNamespace,
) -> Unit {
  let matching : Array[@protocol.TrackNamespace] = []
  for (_, hub) in self.namespaces {
    if namespace_has_prefix(hub.track_namespace, prefix) {
      matching.push(hub.track_namespace)
    }
  }
  match conn.operations.accept_namespace_subscription(token, matching) {
    Ok(_) => ()
    Err(Driver(_)) => self.queue_cleanup(conn.id)
    Err(Session(_)) => ()
  }
}

///|
fn RelayServer::handle_namespace_subscription_update(
  self : RelayServer,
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
    Err(Session(_)) => {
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
        Err(Session(_)) => ()
      }
    }
  }
}
