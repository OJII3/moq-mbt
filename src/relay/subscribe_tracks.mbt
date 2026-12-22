///|
fn relay_track_can_be_pushed_to(hub : HubTrack, connection_id : Int64) -> Bool {
  if hub.publishers.is_empty() {
    return false
  }
  for source in hub.publishers {
    if source.connection_id == connection_id {
      return false
    }
  }
  true
}

///|
fn connection_other_subscription_overlaps(
  conn : RelayConnection,
  request_id : @session.RequestId,
  prefix : @protocol.TrackNamespace,
) -> Bool {
  for (other_id, registration) in conn.subscribe_tracks {
    if other_id != request_id &&
      namespace_prefixes_overlap(registration.prefix, prefix) {
      return true
    }
  }
  false
}

///|
fn RelayServer::handle_subscribe_tracks_notice(
  self : RelayServer,
  conn : RelayConnection,
  notice : @session.SubscribeTracksNotice,
) -> Unit {
  match notice {
    PeerSubscribeTracksRequestedNotice(token, prefix, parameters) =>
      self.handle_subscribe_tracks_requested(conn, token, prefix, parameters)
    PeerSubscribeTracksUpdateRequestedNotice(update, prefix) =>
      self.handle_subscribe_tracks_update_requested(conn, update, prefix)
    _ => ()
  }
}

///|
fn RelayServer::handle_subscribe_tracks_requested(
  self : RelayServer,
  conn : RelayConnection,
  token : @session.InboundRequest,
  prefix : @protocol.TrackNamespace,
  parameters : Array[@protocol.MessageParameter],
) -> Unit {
  match conn.operations.accept_subscribe_tracks(token) {
    Ok(_) => ()
    Err(Driver(_)) => {
      self.queue_cleanup(conn.id)
      return
    }
    Err(Session(_)) => return
  }
  let request_id = token.request_id()
  let registration = SubscribeTracksRegistration::{
    request_id,
    stream: token.stream(),
    prefix,
    parameters,
    skipped: {},
  }
  conn.subscribe_tracks[request_id] = registration
  self.push_matching_tracks_to_registration(conn, registration)
}

///|
fn RelayServer::handle_subscribe_tracks_update_requested(
  self : RelayServer,
  conn : RelayConnection,
  update : @session.InboundRequestUpdate,
  prefix : @protocol.TrackNamespace,
) -> Unit {
  let request_id = update.request_id()
  let overlaps = connection_other_subscription_overlaps(
    conn, request_id, prefix,
  )
  let response = @protocol.RequestOkMessage::{
    parameters: [],
    properties: b"",
  }
  match conn.operations.accept_subscribe_tracks_update(update, response) {
    Ok(_) => {
      if overlaps {
        conn.subscribe_tracks.remove(request_id)
        return
      }
      match conn.subscribe_tracks.get(request_id) {
        Some(registration) if registration.stream == update.stream() => {
          registration.prefix = prefix
          self.push_matching_tracks_to_registration(conn, registration)
        }
        _ => ()
      }
    }
    Err(Driver(_)) => self.queue_cleanup(conn.id)
    Err(Session(_)) => {
      let error = @protocol.RequestErrorMessage::{
        code: 0x0UL,
        retry_interval: 0UL,
        reason: b"",
        redirect: b"",
      }
      match conn.operations.reject_subscribe_tracks_update(update, error) {
        Ok(_) => ()
        Err(Driver(_)) => self.queue_cleanup(conn.id)
        Err(Session(_)) => ()
      }
    }
  }
}

///|
fn RelayServer::push_matching_tracks_to_registration(
  self : RelayServer,
  conn : RelayConnection,
  registration : SubscribeTracksRegistration,
) -> Unit {
  let keys : Array[String] = []
  for (key, _) in self.tracks {
    keys.push(key)
  }
  for key in keys {
    if conn.closing || conn.driver.failed() {
      break
    }
    guard self.tracks.get(key) is Some(hub) else { continue }
    self.push_track_to_subscribe_tracks_registration(
      conn, registration, key, hub,
    )
  }
}

///|
fn RelayServer::push_track_to_subscribe_tracks_registration(
  self : RelayServer,
  conn : RelayConnection,
  registration : SubscribeTracksRegistration,
  key : String,
  hub : HubTrack,
) -> Unit {
  if !track_has_namespace_prefix(hub.track, registration.prefix) {
    return
  }
  if !relay_track_can_be_pushed_to(hub, conn.id) {
    return
  }
  if outgoing_publish_map_has_track(conn.outgoing_publishes, key) {
    return
  }
  let allows = if registration.parameters.is_empty() {
    true
  } else {
    match
      conn.operations.subscribe_tracks_allows_track(
        registration.request_id,
        hub.properties,
      ) {
      Ok(value) => value
      Err(Driver(_)) => {
        self.queue_cleanup(conn.id)
        return
      }
      Err(Session(_)) => return
    }
  }
  if allows {
    self.start_outgoing_publish(conn, key, hub)
  } else {
    self.send_publish_skipped(conn, registration, key, hub.track)
  }
}

///|
fn RelayServer::send_publish_skipped(
  self : RelayServer,
  conn : RelayConnection,
  registration : SubscribeTracksRegistration,
  key : String,
  track : @protocol.TrackName,
) -> Unit {
  if registration.skipped.contains(key) {
    return
  }
  match conn.operations.publish_skipped(registration.request_id, track) {
    Ok(_) => registration.skipped[key] = true
    Err(Driver(_)) => self.queue_cleanup(conn.id)
    Err(Session(_)) => ()
  }
}

///|
fn RelayServer::start_outgoing_publish(
  self : RelayServer,
  conn : RelayConnection,
  key : String,
  hub : HubTrack,
) -> Unit {
  let track_alias = match conn.operations.allocate_track_alias() {
    Ok(value) => value
    Err(Driver(_)) => {
      self.queue_cleanup(conn.id)
      return
    }
    Err(Session(_)) => return
  }
  let request_id = match
    conn.operations.publish_track(
      hub.track,
      track_alias,
      properties=hub.properties,
    ) {
    Ok(value) => value
    Err(Driver(_)) => {
      self.queue_cleanup(conn.id)
      return
    }
    Err(Session(_)) => return
  }
  conn.outgoing_publishes[request_id] = {
    track_key: key,
    track_alias,
    request_stream: None,
    accepted: false,
    link_created: false,
  }
}

///|
fn RelayServer::publish_track_to_subscribe_tracks(
  self : RelayServer,
  key : String,
) -> Unit {
  let hub = match self.tracks.get(key) {
    Some(value) => value
    None => return
  }
  if hub.publishers.is_empty() {
    return
  }
  for id in self.connection_ids() {
    guard self.connections.get(id) is Some(conn) else { continue }
    if conn.closing || conn.driver.failed() {
      continue
    }
    let registrations : Array[SubscribeTracksRegistration] = []
    for (_, registration) in conn.subscribe_tracks {
      registrations.push(registration)
    }
    for registration in registrations {
      if conn.closing || conn.driver.failed() {
        break
      }
      self.push_track_to_subscribe_tracks_registration(
        conn, registration, key, hub,
      )
    }
  }
}

///|
fn RelayServer::handle_outgoing_request_opened(
  self : RelayServer,
  conn : RelayConnection,
  request_id : @session.RequestId,
  stream : @session.StreamId,
) -> Unit {
  match conn.outgoing_publishes.get(request_id) {
    Some(state) => {
      state.request_stream = Some(stream)
      self.maybe_create_outgoing_publish_link(conn, request_id, state)
    }
    None => ()
  }
}

///|
fn RelayServer::handle_local_publish_accepted(
  self : RelayServer,
  conn : RelayConnection,
  request_id : @session.RequestId,
  _track : @protocol.TrackName,
  _track_alias : @session.TrackAlias,
) -> Unit {
  match conn.outgoing_publishes.get(request_id) {
    Some(state) => {
      state.accepted = true
      self.maybe_create_outgoing_publish_link(conn, request_id, state)
    }
    None => ()
  }
}

///|
fn RelayServer::finish_unlinked_outgoing_publish(
  self : RelayServer,
  conn : RelayConnection,
  request_id : @session.RequestId,
  stream : @session.StreamId,
) -> Unit {
  match conn.outgoing_publishes.remove_and_get(request_id) {
    Some(_) => ()
    None => return
  }
  if conn.closing || conn.driver.failed() {
    return
  }
  match conn.operations.publish_done(stream, 2UL, b"") {
    Ok(_) => ()
    Err(Driver(_)) => self.queue_cleanup(conn.id)
    Err(Session(_)) => ()
  }
}

///|
fn RelayServer::maybe_create_outgoing_publish_link(
  self : RelayServer,
  conn : RelayConnection,
  request_id : @session.RequestId,
  state : OutgoingPublish,
) -> Unit {
  if state.link_created || !state.accepted {
    return
  }
  guard state.request_stream is Some(stream) else { return }
  let hub = match self.tracks.get(state.track_key) {
    Some(value) => value
    None => {
      self.finish_unlinked_outgoing_publish(conn, request_id, stream)
      return
    }
  }
  if !relay_track_can_be_pushed_to(hub, conn.id) {
    self.finish_unlinked_outgoing_publish(conn, request_id, stream)
    return
  }
  state.link_created = true
  let link_id = self.next_link_id
  self.next_link_id = link_id + 1L
  let link = SubscriberLink::{
    id: link_id,
    connection_id: conn.id,
    subscription_stream: stream,
    track_key: state.track_key,
    track_alias: state.track_alias,
    active: true,
    done_sent: false,
    active_targets: {},
    fill_pending: 0,
    pending_done: None,
    outgoing_request_id: Some(request_id),
  }
  hub.links.push(link)
  conn.links_by_stream[stream] = link
  conn.links_by_id[link_id] = link
}

///|
fn RelayServer::handle_local_subscription_ended(
  self : RelayServer,
  conn : RelayConnection,
  request_id : @session.RequestId,
  stream : @session.StreamId,
) -> Unit {
  match conn.outgoing_publishes.remove_and_get(request_id) {
    Some(_) => ()
    None => return
  }
  guard conn.links_by_stream.get(stream) is Some(link) else { return }
  if link.outgoing_request_id != Some(request_id) {
    return
  }
  if link.active {
    link.active = false
    link.done_sent = true
    link.pending_done = None
    self.drop_link_targets(conn, link)
    match self.tracks.get(link.track_key) {
      Some(track) => {
        let kept : Array[SubscriberLink] = []
        for entry in track.links {
          if entry.id != link.id {
            kept.push(entry)
          }
        }
        track.links = kept
      }
      None => ()
    }
    remove_link_maps(conn, link)
    remove_fill_mappings_for_link(conn, link.id)
    link.fill_pending = 0
  } else {
    remove_link_maps(conn, link)
  }
}
