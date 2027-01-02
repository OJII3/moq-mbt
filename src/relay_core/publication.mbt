///|
fn RelayCore::handle_publish_notice(
  self : RelayCore,
  conn : RelayConnection,
  notice : @session.PublishNotice,
) -> Unit {
  match notice {
    PeerPublicationRequestedNotice(token, track, parameters, properties) =>
      self.handle_publication(conn, token, track, parameters, properties)
    PeerPublicationEndedNotice(token) =>
      self.handle_publication_ended(conn, token)
    PublishDoneNotice(request_id, message) =>
      self.handle_publication_done(conn, request_id, message)
    PublishStateNotifyReceivedNotice(request_id, notify) =>
      self.handle_publish_state_notify(conn, request_id, notify)
    LocalPublishAcceptedNotice(request_id, track, track_alias) =>
      self.handle_local_publish_accepted(conn, request_id, track, track_alias)
    LocalPublishRejectedNotice(request_id, _error) =>
      conn.outgoing_publishes.remove(request_id)
    _ => ()
  }
}

///|
fn RelayCore::handle_publication(
  self : RelayCore,
  conn : RelayConnection,
  token : @session.InboundRequest,
  track : @protocol.TrackName,
  parameters : Array[@protocol.MessageParameter],
  properties : Bytes,
) -> Unit {
  if track.is_reserved_namespace() ||
    @protocol.parameters_reference_reserved_namespace(parameters) {
    let error = @protocol.RequestErrorMessage::does_not_exist()
    match self.stamp(conn).reject_publication(token, error) {
      Ok(_) => ()
      Err(Driver(_)) => self.queue_cleanup(conn.id)
      Err(Session(error)) => self.record_session_error(conn.id, error)
    }
    return
  }
  if relay_has_unknown_mandatory_track_property(properties) {
    let error = @protocol.RequestErrorMessage::unsupported_extension()
    match self.stamp(conn).reject_publication(token, error) {
      Ok(_) => ()
      Err(Driver(_)) => self.queue_cleanup(conn.id)
      Err(Session(error)) => self.record_session_error(conn.id, error)
    }
    return
  }
  let key = track_key(track)
  let mut retained_victim : String? = None
  if self.tracks.get(key) is None &&
    self.tracks.length().to_uint64() >= self.config.max_tracks {
    match self.find_reclaimable_retained_track() {
      Some(victim) => retained_victim = Some(victim)
      None => {
        let error = @protocol.RequestErrorMessage::excessive_load()
        match self.stamp(conn).reject_publication(token, error) {
          Ok(_) => ()
          Err(Driver(_)) => self.queue_cleanup(conn.id)
          Err(Session(error)) => self.record_session_error(conn.id, error)
        }
        return
      }
    }
  }
  match self.stamp(conn).accept_publication(token) {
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
  self.cancel_upstream_subscription_for_inbound_publish(conn, key)
  match retained_victim {
    Some(victim) => self.remove_retained_track(victim)
    None => ()
  }
  let hub = match self.tracks.get(key) {
    Some(existing) => existing
    None => {
      let cache = TrackCache::with_limits(
        self.config.max_cache_bytes_per_track,
        self.config.max_cached_objects_per_track,
      )
      let created = HubTrack::{
        track,
        creation_seq: 0UL,
        properties,
        parameters,
        publishers: [],
        upstream_by_connection: {},
        largest_object: None,
        links: {},
        sorted_link_cache: None,
        cache,
      }
      self.tracks[key] = created
      created
    }
  }
  if hub.publishers.is_empty() {
    self.clear_track_cache(hub)
    hub.set_published_metadata_and_clear_cache(properties, parameters)
    hub.creation_seq = self.next_track_seq
    self.next_track_seq = self.next_track_seq + 1UL
  }
  hub.publishers.push({
    connection_id: conn.id,
    request_id: token.request_id(),
  })
  let forward = @protocol.forward_requested(parameters)
  conn.publishers[token.request_id()] = {
    track_key: key,
    cache_duration_ms: max_cache_duration_ms(properties),
    source: SourceState::new(
      forward,
      track_properties_dynamic_groups(properties),
    ),
  }
  match largest_object_parameter(parameters) {
    Some((group_id, object_id)) =>
      self.note_hub_largest_object(hub, group_id, object_id)
    None => ()
  }
  for link_id in hub.sorted_link_ids() {
    guard hub.links.get(link_id) is Some(link) else { continue }
    if link.active && !link.done_sent && !link.stopping {
      link.pending_done = None
      self.clear_publish_done_retry(link)
    }
  }
  self.fulfill_pending_for_track(key)
  if !forward {
    self.maybe_resume_upstream_subscriptions(hub)
  }
  self.publish_track_to_subscribe_tracks(key)
}

///|
fn RelayCore::fulfill_pending_for_track(self : RelayCore, key : String) -> Unit {
  if self.pending_subscriptions.is_empty() {
    return
  }
  let remaining : Array[PendingSubscription] = []
  let fulfilled : Array[PendingSubscription] = []
  for pending in self.pending_subscriptions {
    if pending.track_key == key {
      fulfilled.push(pending)
    } else {
      remaining.push(pending)
    }
  }
  if fulfilled.is_empty() {
    return
  }
  self.pending_subscriptions = remaining
  for pending in fulfilled {
    match self.connections.get(pending.connection_id) {
      Some(conn) =>
        if !conn.closing && !self.port_failed(conn) {
          ignore(
            self.accept_subscription_for(
              conn,
              pending.token,
              pending.track,
              pending.track_key,
              pending.parameters,
            ),
          )
        }
      None => ()
    }
  }
}

///|
fn RelayCore::remove_publisher_ref(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
  code : UInt64,
  reason : Bytes,
) -> Unit {
  let key = match conn.publishers.remove_and_get(request_id) {
    Some(publisher) => publisher.track_key
    None =>
      match conn.upstream_subscriptions.remove_and_get(request_id) {
        Some(subscription) => {
          match self.tracks.get(subscription.track_key) {
            Some(track) =>
              match track.upstream_by_connection.get(conn.id) {
                Some(owner) =>
                  if owner == request_id {
                    track.upstream_by_connection.remove(conn.id)
                  }
                None => ()
              }
            None => ()
          }
          subscription.track_key
        }
        None => return
      }
  }
  match self.tracks.get(key) {
    Some(track) => {
      let kept : Array[PublisherSource] = []
      for source in track.publishers {
        if !(source.connection_id == conn.id && source.request_id == request_id) {
          kept.push(source)
        }
      }
      let had_publishers = !track.publishers.is_empty()
      track.publishers = kept
      if had_publishers && track.publishers.is_empty() {
        self.end_track_links(track, code, reason)
      }
    }
    None => ()
  }
  self.fail_upstream_fetches_for_publisher_ref(conn, request_id, code, reason)
  self.maybe_remove_empty_track(key)
}

///|
fn RelayCore::handle_publication_done(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
  message : @protocol.PublishDoneMessage,
) -> Unit {
  self.remove_publisher_ref(conn, request_id, message.code, message.reason)
}

///|
fn RelayCore::handle_publication_ended(
  self : RelayCore,
  conn : RelayConnection,
  token : @session.InboundRequest,
) -> Unit {
  self.remove_publisher_ref(
    conn,
    token.request_id(),
    @protocol.publish_done_track_ended,
    b"",
  )
}

///|
fn RelayCore::end_track_links(
  self : RelayCore,
  track : HubTrack,
  code : UInt64,
  reason : Bytes,
) -> Unit {
  for link_id in track.sorted_link_ids() {
    guard track.links.get(link_id) is Some(link) else { continue }
    if !link.active || link.done_sent {
      continue
    }
    if link.pending_done is None {
      link.pending_done = Some({ code, reason, })
    }
    self.try_complete_link(link)
  }
}

///|
fn RelayCore::try_complete_link(
  self : RelayCore,
  link : SubscriberLink,
) -> Unit {
  if !link.active || link.done_sent {
    return
  }
  let done = match link.pending_done {
    Some(value) => value
    None => return
  }
  if !link.active_targets.is_empty() || link.fill_pending > 0 {
    return
  }
  guard self.connections.get(link.connection_id) is Some(conn) else { return }
  if conn.closing || self.port_failed(conn) {
    return
  }
  match
    self
    .stamp(conn)
    .publish_done(link.subscription_stream, done.code, done.reason) {
    Ok(_) => self.retire_subscription_link(conn, link)
    Err(Driver(_)) => self.queue_cleanup(conn.id)
    Err(Session(error)) =>
      match error {
        Track(ObjectStreamsStillOpen) =>
          self.schedule_publish_done_retry(conn.id, link)
        RequestUpdatePending => self.clear_publish_done_retry(link)
        Encoding(_) =>
          if !done.reason.is_empty() {
            link.pending_done = Some({ code: done.code, reason: b"", })
            self.try_complete_link(link)
          } else {
            self.retire_subscription_link(conn, link)
          }
        SubscriptionNotAccepted
        | UnknownStream
        | UnknownRequest
        | UnexpectedMessage => self.retire_subscription_link(conn, link)
        _ => self.retire_subscription_link(conn, link)
      }
  }
}
