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
  let key = track_key(track)
  let mut retained_victim : String? = None
  if self.tracks.get(key) is None &&
    self.tracks.length().to_uint64() >= self.config.max_tracks {
    match self.find_reclaimable_retained_track() {
      Some(victim) => retained_victim = Some(victim)
      None => {
        let error = @protocol.RequestErrorMessage::{
          code: 0x9UL,
          retry_interval: 0UL,
          reason: b"",
          redirect: b"",
        }
        match conn.operations.reject_publication(token, error) {
          Ok(_) => ()
          Err(Driver(_)) => self.queue_cleanup(conn.id)
          Err(Session(_)) => ()
        }
        return
      }
    }
  }
  match conn.operations.accept_publication(token) {
    Ok(_) => ()
    Err(Driver(_)) => {
      self.queue_cleanup(conn.id)
      return
    }
    Err(Session(_)) => return
  }
  match retained_victim {
    Some(victim) => self.remove_retained_track(victim)
    None => ()
  }
  let hub = match self.tracks.get(key) {
    Some(existing) => existing
    None => {
      let cache = if self.config.max_cache_bytes_per_track ==
        default_cache_bytes_per_track &&
        self.config.max_cached_objects_per_track ==
        default_cached_objects_per_track {
        TrackCache::new()
      } else {
        TrackCache::with_limits(
          self.config.max_cache_bytes_per_track,
          self.config.max_cached_objects_per_track,
        )
      }
      let created = HubTrack::{
        track,
        creation_seq: 0UL,
        properties,
        parameters,
        publishers: [],
        links: [],
        cache,
      }
      self.tracks[key] = created
      created
    }
  }
  if hub.publishers.is_empty() {
    hub.set_published_metadata(properties, parameters)
    hub.creation_seq = self.next_track_seq
    self.next_track_seq = self.next_track_seq + 1UL
  }
  hub.publishers.push({
    connection_id: conn.id,
    request_id: token.request_id(),
  })
  conn.publishers[token.request_id()] = { track_key: key, }
  for link in hub.links {
    if link.active && !link.done_sent && !link.stopping {
      link.pending_done = None
      link.retry_on_timer = false
    }
  }
  self.fulfill_pending_for_track(key)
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
        if !conn.closing && !conn.failed() {
          self.accept_subscription_for(
            conn,
            pending.token,
            pending.track,
            pending.track_key,
            pending.fill_descending,
          )
        }
      None => ()
    }
  }
}

///|
fn RelayCore::handle_subscribe_notice(
  self : RelayCore,
  conn : RelayConnection,
  notice : @session.SubscribeNotice,
) -> Unit {
  match notice {
    PeerSubscriptionRequestedNotice(token, track, parameters) =>
      self.handle_subscription(conn, token, track, parameters)
    PeerSubscriptionUpdateRequestedNotice(
      update,
      new_parameters,
      _old_parameters,
    ) => self.handle_subscription_update(conn, update, new_parameters)
    PeerSubscriptionEndedNotice(token, _track) =>
      self.handle_subscription_ended(conn, token)
    LocalSubscriptionEndedNotice(request_id, stream, _track) =>
      self.handle_local_subscription_ended(conn, request_id, stream)
    _ => ()
  }
}

///|
fn RelayCore::handle_subscription(
  self : RelayCore,
  conn : RelayConnection,
  token : @session.InboundRequest,
  track : @protocol.TrackName,
  parameters : Array[@protocol.MessageParameter],
) -> Unit {
  let key = track_key(track)
  let fill_descending = fill_descending_from_parameters(parameters)
  let has_publisher = match self.tracks.get(key) {
    Some(hub) => !hub.publishers.is_empty()
    None => false
  }
  if has_publisher {
    self.accept_subscription_for(conn, token, track, key, fill_descending)
    return
  }
  match rendezvous_timeout_ms(parameters) {
    Some(milliseconds) if milliseconds > 0UL => {
      if self.pending_subscriptions.length().to_uint64() >=
        self.config.max_pending_subscriptions {
        self.reject_subscription(conn, token, 0x9UL)
        return
      }
      let capped = if milliseconds > self.config.max_rendezvous_timeout_ms {
        self.config.max_rendezvous_timeout_ms
      } else {
        milliseconds
      }
      let deadline = @moq_core.deadline_after(self.now_ms, capped)
      self.pending_subscriptions.push({
        connection_id: conn.id,
        token,
        track,
        track_key: key,
        deadline_ms: deadline,
        fill_descending,
      })
    }
    _ => self.reject_subscription(conn, token, 0x10UL)
  }
}

///|
fn RelayCore::reject_subscription(
  self : RelayCore,
  conn : RelayConnection,
  token : @session.InboundRequest,
  code : UInt64,
) -> Unit {
  let error = @protocol.RequestErrorMessage::{
    code,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  match conn.operations.reject_subscription(token, error) {
    Ok(_) => ()
    Err(Driver(_)) => self.queue_cleanup(conn.id)
    Err(Session(_)) => ()
  }
}

///|
fn RelayCore::expire_pending_subscriptions(self : RelayCore) -> Unit {
  if self.pending_subscriptions.is_empty() {
    return
  }
  let now = self.now_ms
  let remaining : Array[PendingSubscription] = []
  let expired : Array[PendingSubscription] = []
  for pending in self.pending_subscriptions {
    if pending.deadline_ms <= now {
      expired.push(pending)
    } else {
      remaining.push(pending)
    }
  }
  if expired.is_empty() {
    return
  }
  self.pending_subscriptions = remaining
  for pending in expired {
    match self.connections.get(pending.connection_id) {
      Some(conn) =>
        if !conn.closing && !conn.failed() {
          self.reject_subscription(conn, pending.token, 0x02UL)
        }
      None => ()
    }
  }
}

///|
fn RelayCore::accept_subscription_for(
  self : RelayCore,
  conn : RelayConnection,
  token : @session.InboundRequest,
  track : @protocol.TrackName,
  key : String,
  fill_descending : Bool,
) -> Unit {
  let hub = match self.tracks.get(key) {
    Some(value) => value
    None => {
      self.reject_subscription(conn, token, 0x10UL)
      return
    }
  }
  if hub.publishers.is_empty() {
    self.reject_subscription(conn, token, 0x10UL)
    return
  }
  let reg = match
    conn.operations.register_published_track(
      track,
      properties=hub.properties,
      parameters=publish_scope_parameters(hub.parameters),
    ) {
    Ok(pair) => {
      let created = LocalTrackRegistration::{
        request_id: pair.0,
        track_alias: pair.1,
      }
      created
    }
    Err(Driver(_)) => {
      self.queue_cleanup(conn.id)
      return
    }
    Err(Session(_)) => {
      self.reject_subscription(conn, token, 0x1UL)
      return
    }
  }
  let link_id = self.next_link_id
  self.next_link_id = link_id + 1L
  conn.registrations[link_id] = reg
  match hub.cache.tail {
    Some((group_id, object_id)) =>
      match
        conn.operations.set_largest_published_location(
          reg.request_id,
          group_id,
          object_id,
        ) {
        Ok(_) => ()
        Err(Driver(_)) => {
          self.queue_cleanup(conn.id)
          return
        }
        Err(Session(_)) => {
          self.reject_subscription(conn, token, 0x1UL)
          self.try_remove_registration(conn, link_id)
          return
        }
      }
    None => ()
  }
  match
    conn.operations.accept_subscription(token, publisher=Some(reg.request_id)) {
    Ok(_) => ()
    Err(Driver(_)) => {
      self.queue_cleanup(conn.id)
      return
    }
    Err(Session(_)) => {
      self.reject_subscription(conn, token, 0x1UL)
      self.try_remove_registration(conn, link_id)
      return
    }
  }
  let link = SubscriberLink::{
    id: link_id,
    connection_id: conn.id,
    subscription_stream: token.stream(),
    track_key: key,
    track_alias: reg.track_alias,
    kind: RegisteredSubscription,
    stopping: false,
    retry_on_timer: false,
    active: true,
    done_sent: false,
    active_targets: {},
    fill_pending: 0,
    pending_done: None,
  }
  hub.links.push(link)
  conn.links_by_stream[link.subscription_stream] = link
  conn.links_by_id[link.id] = link
  // A direct subscription supersedes an active SUBSCRIBE_TRACKS-driven
  // PUBLISH for the same connection and track.
  let outgoing_request_ids : Array[@session.RequestId] = []
  for request_id in sorted_request_id_keys(conn.outgoing_publishes) {
    guard conn.outgoing_publishes.get(request_id) is Some(state) else {
      continue
    }
    if state.track_key == key {
      outgoing_request_ids.push(request_id)
    }
  }
  for request_id in outgoing_request_ids {
    self.stop_outgoing_publish(conn, request_id)
  }
  match conn.operations.fill_fetch_bounds(token.request_id()) {
    Some((start, end)) => {
      link.fill_pending = link.fill_pending + 1
      conn.fill_request_links[token.request_id()] = link.id
      self.serve_fill_objects(
        conn,
        link,
        token.request_id(),
        start,
        end,
        fill_descending,
      )
    }
    None => ()
  }
}

///|
fn RelayCore::handle_subscription_update(
  self : RelayCore,
  conn : RelayConnection,
  update : @session.InboundRequestUpdate,
  new_parameters : Array[@protocol.MessageParameter],
) -> Unit {
  let link = match conn.links_by_stream.get(update.stream()) {
    Some(value) => value
    None => return
  }
  if !link.active || link.done_sent {
    return
  }
  if link.stopping {
    let error = @protocol.RequestErrorMessage::{
      code: 0x0UL,
      retry_interval: 0UL,
      reason: b"",
      redirect: b"",
    }
    match conn.operations.reject_subscription_update(update, error) {
      Ok(_) => self.retire_subscription_link(conn, link)
      Err(Driver(_)) => self.queue_cleanup(conn.id)
      Err(Session(_)) => self.retire_subscription_link(conn, link)
    }
    return
  }
  let hub = match self.tracks.get(link.track_key) {
    Some(value) => value
    None => return
  }
  let response_parameters : Array[@protocol.MessageParameter] = match
    hub.cache.tail {
    Some((group_id, object_id)) =>
      [{ kind: 0x09UL, value: Location(group_id, object_id), }]
    None => []
  }
  let response = @protocol.RequestOkMessage::{
    parameters: response_parameters,
    properties: b"",
  }
  match conn.operations.accept_subscription_update(update, response) {
    Ok(_) => ()
    Err(Driver(_)) => {
      self.queue_cleanup(conn.id)
      return
    }
    Err(Session(_)) => {
      let error = @protocol.RequestErrorMessage::{
        code: 0x0UL,
        retry_interval: 0UL,
        reason: b"",
        redirect: b"",
      }
      match conn.operations.reject_subscription_update(update, error) {
        Ok(_) => self.retire_subscription_link(conn, link)
        Err(Driver(_)) => self.queue_cleanup(conn.id)
        Err(Session(_)) => self.retire_subscription_link(conn, link)
      }
      return
    }
  }
  let update_id = update.update_id()
  match conn.operations.fill_fetch_bounds(update_id) {
    Some((start, end)) => {
      link.fill_pending = link.fill_pending + 1
      conn.fill_request_links[update_id] = link.id
      self.serve_fill_objects(
        conn,
        link,
        update_id,
        start,
        end,
        fill_descending_from_parameters(new_parameters),
      )
    }
    None => ()
  }
  if link.pending_done is Some(_) {
    self.try_complete_link(link)
  }
}

///|
fn RelayCore::remove_pending_subscription(
  self : RelayCore,
  connection_id : Int64,
  token : @session.InboundRequest,
) -> Unit {
  if self.pending_subscriptions.is_empty() {
    return
  }
  let remaining : Array[PendingSubscription] = []
  for pending in self.pending_subscriptions {
    if pending.connection_id == connection_id &&
      (
        pending.token.request_id() == token.request_id() ||
        pending.token.stream() == token.stream()
      ) {
      continue
    }
    remaining.push(pending)
  }
  self.pending_subscriptions = remaining
}

///|
fn hub_track_is_removable(track : HubTrack) -> Bool {
  track.publishers.is_empty() &&
  track.links.is_empty() &&
  track.cache.objects.is_empty() &&
  track.cache.tail is None
}

///|
fn RelayCore::maybe_remove_empty_track(self : RelayCore, key : String) -> Unit {
  for (_, job) in self.upstream_fetches {
    if job.track_key == key && !job.closed {
      return
    }
  }
  match self.tracks.get(key) {
    Some(track) =>
      if hub_track_is_removable(track) {
        self.tracks.remove(key)
        self.prune_skipped_track(key)
      }
    None => ()
  }
}

///|
/// Remove `key` from every SUBSCRIBE_TRACKS registration's skipped set after
/// the track disappears so a later incarnation is not suppressed.
fn RelayCore::prune_skipped_track(self : RelayCore, key : String) -> Unit {
  for id in self.connection_ids() {
    guard self.connections.get(id) is Some(conn) else { continue }
    for request_id in sorted_request_id_keys(conn.subscribe_tracks) {
      guard conn.subscribe_tracks.get(request_id) is Some(registration) else {
        continue
      }
      if registration.skipped.contains(key) {
        registration.skipped.remove(key)
      }
    }
  }
}

///|
fn RelayCore::has_active_upstream_fetch_for_track(
  self : RelayCore,
  key : String,
) -> Bool {
  for (_, job) in self.upstream_fetches {
    if !job.closed && job.track_key == key {
      return true
    }
  }
  false
}

///|
/// Find the oldest track that is only retaining cached Objects so a new track
/// can use its slot. Tracks with publishers, subscriber links, pending
/// rendezvous subscriptions, or an active upstream FETCH job are still in use
/// and are skipped. The caller removes the returned track only after the
/// replacement publication is accepted.
fn RelayCore::find_reclaimable_retained_track(self : RelayCore) -> String? {
  let mut oldest_key : String? = None
  let mut oldest_seq = 0UL
  for (key, track) in self.tracks {
    if !track.publishers.is_empty() || !track.links.is_empty() {
      continue
    }
    let mut pending = false
    for entry in self.pending_subscriptions {
      if entry.track_key == key {
        pending = true
        break
      }
    }
    if pending {
      continue
    }
    if self.has_active_upstream_fetch_for_track(key) {
      continue
    }
    match oldest_key {
      None => {
        oldest_key = Some(key)
        oldest_seq = track.creation_seq
      }
      Some(_) =>
        if track.creation_seq < oldest_seq {
          oldest_key = Some(key)
          oldest_seq = track.creation_seq
        }
    }
  }
  oldest_key
}

///|
fn RelayCore::remove_retained_track(self : RelayCore, key : String) -> Unit {
  match self.tracks.get(key) {
    Some(track) => track.cache.clear()
    None => ()
  }
  self.tracks.remove(key)
  self.prune_skipped_track(key)
}

///|
/// Re-evaluate a SUBSCRIBE_TRACKS registration after a stopping outgoing
/// PUBLISH link is removed. Only registrations that still exist are considered;
/// `push_track_to_subscribe_tracks_registration` checks the current prefix,
/// publishers, and direct-subscription deduplication.
fn RelayCore::restart_stopped_outgoing_publish(
  self : RelayCore,
  conn : RelayConnection,
  track_key : String,
  subscribe_tracks_request_id : @session.RequestId?,
) -> Unit {
  match subscribe_tracks_request_id {
    Some(id) =>
      if !conn.closing && !conn.failed() {
        match conn.subscribe_tracks.get(id) {
          Some(registration) =>
            match self.tracks.get(track_key) {
              Some(hub) =>
                self.push_track_to_subscribe_tracks_registration(
                  conn, registration, track_key, hub,
                )
              None => ()
            }
          None => ()
        }
      }
    None => ()
  }
}

///|
fn RelayCore::retire_subscription_link(
  self : RelayCore,
  conn : RelayConnection,
  link : SubscriberLink,
) -> Unit {
  link.active = false
  link.done_sent = true
  link.pending_done = None
  link.retry_on_timer = false
  self.drop_link_targets(conn, link)
  self.remove_link_from_track_and_conn(conn, link)
  remove_fill_mappings_for_link(conn, link.id)
  link.fill_pending = 0
  let mut restart_subscribe_tracks : @session.RequestId? = None
  let was_registered = match link.kind {
    RegisteredSubscription => {
      self.release_local_track(conn, link.id)
      true
    }
    OutgoingPublishSubscription(request_id) => {
      if link.stopping {
        match conn.outgoing_publishes.get(request_id) {
          Some(state) =>
            restart_subscribe_tracks = Some(state.subscribe_tracks_request_id)
          None => ()
        }
      }
      conn.outgoing_publishes.remove(request_id)
      false
    }
  }
  self.maybe_remove_empty_track(link.track_key)
  if was_registered {
    self.publish_track_to_subscribe_tracks(link.track_key)
  }
  self.restart_stopped_outgoing_publish(
    conn,
    link.track_key,
    restart_subscribe_tracks,
  )
}

///|
fn RelayCore::handle_subscription_ended(
  self : RelayCore,
  conn : RelayConnection,
  token : @session.InboundRequest,
) -> Unit {
  self.remove_pending_subscription(conn.id, token)
  let link = match conn.links_by_stream.get(token.stream()) {
    Some(value) => value
    None => return
  }
  self.retire_subscription_link(conn, link)
}

///|
fn remove_link_maps(conn : RelayConnection, link : SubscriberLink) -> Unit {
  match conn.links_by_stream.get(link.subscription_stream) {
    Some(entry) =>
      if entry.id == link.id {
        conn.links_by_stream.remove(link.subscription_stream)
      }
    None => ()
  }
  match conn.links_by_id.get(link.id) {
    Some(entry) => if entry.id == link.id { conn.links_by_id.remove(link.id) }
    None => ()
  }
}

///|
fn RelayCore::remove_link_from_track_and_conn(
  self : RelayCore,
  conn : RelayConnection,
  link : SubscriberLink,
) -> Unit {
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
}

///|
fn RelayCore::drop_link_targets(
  self : RelayCore,
  conn : RelayConnection,
  link : SubscriberLink,
) -> Unit {
  for id in sorted_int64_keys(link.active_targets) {
    match conn.targets.get(id) {
      Some(target) => self.abort_downstream_target(target)
      None => ()
    }
  }
  link.active_targets.clear()
}

///|
fn remove_fill_mappings_for_link(
  conn : RelayConnection,
  link_id : Int64,
) -> Unit {
  let stream_keys : Array[@session.StreamId] = []
  for (stream, entry) in conn.fill_stream_refs {
    if entry.link_id == link_id {
      stream_keys.push(stream)
    }
  }
  for stream in stream_keys {
    conn.fill_stream_refs.remove(stream)
  }
  let request_keys : Array[@session.RequestId] = []
  for (request_id, owner) in conn.fill_request_links {
    if owner == link_id {
      request_keys.push(request_id)
    }
  }
  for request_id in request_keys {
    conn.fill_request_links.remove(request_id)
  }
}

///|
fn RelayCore::finish_fill_for_link(
  self : RelayCore,
  conn : RelayConnection,
  link_id : Int64,
) -> Unit {
  match conn.links_by_id.get(link_id) {
    Some(link) => {
      if link.fill_pending > 0 {
        link.fill_pending = link.fill_pending - 1
      }
      if link.pending_done is Some(_) {
        self.try_complete_link(link)
      }
    }
    None => ()
  }
}

///|
fn RelayCore::release_local_track(
  self : RelayCore,
  conn : RelayConnection,
  link_id : Int64,
) -> Unit {
  self.try_remove_registration(conn, link_id)
}

///|
fn RelayCore::try_remove_registration(
  self : RelayCore,
  conn : RelayConnection,
  link_id : Int64,
) -> Unit {
  match conn.registrations.get(link_id) {
    Some(reg) => {
      if conn.closing ||
        conn.failed() ||
        conn.links_by_id.get(link_id) is Some(_) {
        return
      }
      match conn.operations.remove_published_track(reg.request_id) {
        Ok(_) => conn.registrations.remove(link_id)
        Err(Session(UnknownRequest)) => conn.registrations.remove(link_id)
        Err(Session(_)) => ()
        Err(Driver(_)) => self.queue_cleanup(conn.id)
      }
    }
    None => ()
  }
}

///|
fn RelayCore::try_release_registrations(self : RelayCore) -> Unit {
  for id in self.connection_ids() {
    guard self.connections.get(id) is Some(conn) else { continue }
    if conn.closing || conn.failed() {
      continue
    }
    for link_id in sorted_int64_keys(conn.registrations) {
      if conn.closing || conn.failed() {
        break
      }
      self.try_remove_registration(conn, link_id)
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
  let publisher = match conn.publishers.remove_and_get(request_id) {
    Some(value) => value
    None => return
  }
  match self.tracks.get(publisher.track_key) {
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
  self.maybe_remove_empty_track(publisher.track_key)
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
  self.remove_publisher_ref(conn, token.request_id(), 2UL, b"")
}

///|
fn RelayCore::end_track_links(
  self : RelayCore,
  track : HubTrack,
  code : UInt64,
  reason : Bytes,
) -> Unit {
  let links = track.links.copy()
  for link in links {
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
  if conn.closing || conn.failed() {
    return
  }
  match
    conn.operations.publish_done(
      link.subscription_stream,
      done.code,
      done.reason,
    ) {
    Ok(_) => self.retire_subscription_link(conn, link)
    Err(Driver(_)) => self.queue_cleanup(conn.id)
    Err(Session(error)) =>
      match error {
        Track(ObjectStreamsStillOpen) => {
          link.retry_on_timer = true
          self.retry_deadline_ms = min_deadline(
            self.retry_deadline_ms,
            Some(@moq_core.deadline_after(self.now_ms, 10UL)),
          )
        }
        RequestUpdatePending => link.retry_on_timer = false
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

///|
fn RelayCore::retry_pending_done(self : RelayCore) -> Unit {
  match self.retry_deadline_ms {
    Some(deadline) => if deadline > self.now_ms { return }
    None => ()
  }
  let mut retry_needed = false
  for key in sorted_string_keys(self.tracks) {
    guard self.tracks.get(key) is Some(track) else { continue }
    let links = track.links.copy()
    for link in links {
      if link.active && !link.done_sent && link.pending_done is Some(_) {
        self.try_complete_link(link)
        if link.active && !link.done_sent && link.retry_on_timer {
          retry_needed = true
        }
      }
    }
  }
  self.retry_deadline_ms = if retry_needed {
    Some(@moq_core.deadline_after(self.now_ms, 10UL))
  } else {
    None
  }
}

///|
fn RelayCore::handle_object_notice(
  self : RelayCore,
  conn : RelayConnection,
  notice : @session.ObjectNotice,
) -> Unit {
  match notice {
    ObjectReceivedNotice(request_id, upstream_stream, track, header, frames) =>
      self.handle_object_received(
        conn, request_id, upstream_stream, track, header, frames,
      )
    ObjectStreamFinishedNotice(_request_id, upstream_stream) =>
      self.handle_object_stream_finished(conn, upstream_stream)
    ObjectStreamResetNotice(_request_id, upstream_stream) =>
      self.handle_object_stream_reset(conn, upstream_stream)
    _ => ()
  }
}

///|
fn RelayCore::handle_object_received(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
  upstream_stream : @session.StreamId,
  _track : @protocol.TrackName,
  header : @protocol.SubgroupHeader,
  frames : Array[@protocol.SubgroupFrame],
) -> Unit {
  let publisher = match conn.publishers.get(request_id) {
    Some(value) => value
    None => return
  }
  let hub = match self.tracks.get(publisher.track_key) {
    Some(value) => value
    None => return
  }
  let state = match conn.upstream_streams.get(upstream_stream) {
    Some(existing) => existing
    None => {
      let subgroup_id = match header.subgroup_id_mode {
        Zero => 0UL
        Explicit(value) => value
        FirstObject => if frames.is_empty() { 0UL } else { frames[0].object_id }
      }
      let targets : Array[OutgoingTarget] = []
      for link in hub.links.copy() {
        if !link.active || link.done_sent || link.stopping {
          continue
        }
        match self.open_downstream_target(link, header) {
          Some(target) => targets.push(target)
          None => ()
        }
      }
      let created = UpstreamFanout::{ subgroup_id, targets, }
      conn.upstream_streams[upstream_stream] = created
      created
    }
  }
  let priority : Byte = match header.publisher_priority {
    Some(value) => value
    None => 128
  }
  for frame in frames {
    match frame.status {
      Normal => {
        let cached = CachedObject::{
          group_id: header.group_id,
          subgroup_id: state.subgroup_id,
          object_id: frame.object_id,
          publisher_priority: priority,
          properties: frame.properties,
          payload: frame.payload,
        }
        hub.cache.put(cached)
      }
      _ => ()
    }
  }
  for target in state.targets {
    if target.retired || target.dead {
      continue
    }
    for frame in frames {
      if target.retired || target.dead {
        break
      }
      self.forward_frame_to_target(target, frame)
    }
  }
}

///|
fn RelayCore::open_downstream_target(
  self : RelayCore,
  link : SubscriberLink,
  header : @protocol.SubgroupHeader,
) -> OutgoingTarget? {
  guard self.connections.get(link.connection_id) is Some(conn) else {
    return None
  }
  if conn.closing || conn.failed() {
    return None
  }
  if link.stopping {
    return None
  }
  let rewritten = @protocol.SubgroupHeader::{
    track_alias: link.track_alias.to_uint64(),
    group_id: header.group_id,
    subgroup_id_mode: header.subgroup_id_mode,
    publisher_priority: header.publisher_priority,
    end_of_group: header.end_of_group,
    first_object: header.first_object,
    has_properties: header.has_properties,
  }
  match
    conn.operations.open_object_stream(link.subscription_stream, rewritten) {
    Ok(token) => {
      let target_id = self.next_target_id
      self.next_target_id = target_id + 1L
      let target = OutgoingTarget::{
        id: target_id,
        connection_id: conn.id,
        link,
        token: Some(token),
        stream: None,
        dead: false,
        retired: false,
        finish_requested: false,
        finish_sent: false,
        buffered: [],
        buffered_bytes: 0UL,
      }
      conn.targets[target_id] = target
      conn.targets_by_token[token] = target
      link.active_targets[target_id] = true
      self.drain_opened_streams(conn)
      Some(target)
    }
    Err(Driver(_)) => {
      self.queue_cleanup(conn.id)
      None
    }
    Err(Session(_)) => None
  }
}

///|
fn RelayCore::forward_frame_to_target(
  self : RelayCore,
  target : OutgoingTarget,
  frame : @protocol.SubgroupFrame,
) -> Unit {
  if target.retired || target.dead {
    return
  }
  match target.stream {
    Some(stream) => {
      if target.finish_sent {
        return
      }
      guard self.connections.get(target.connection_id) is Some(conn) else {
        self.abort_downstream_target(target)
        return
      }
      if conn.closing || conn.failed() {
        return
      }
      match conn.operations.send_object(stream, frame) {
        Ok(_) => ()
        Err(Driver(_)) => {
          self.queue_cleanup(conn.id)
          self.abort_downstream_target(target)
        }
        Err(Session(error)) =>
          match error {
            SubscriptionNotAccepted => ()
            _ => self.abort_downstream_target(target)
          }
      }
    }
    None => {
      let bytes = subgroup_frame_bytes(frame)
      if buffer_would_exceed(
          target.buffered_bytes,
          bytes,
          self.config.max_buffered_bytes_per_destination,
        ) {
        self.abort_downstream_target(target)
        return
      }
      target.buffered.push(frame)
      target.buffered_bytes = target.buffered_bytes + bytes
    }
  }
}

///|
fn RelayCore::finish_target_stream(
  self : RelayCore,
  target : OutgoingTarget,
) -> Unit {
  if target.retired || target.dead {
    return
  }
  target.finish_requested = true
  match target.stream {
    None => ()
    Some(stream) =>
      if !target.finish_sent {
        target.finish_sent = true
        match self.connections.get(target.connection_id) {
          Some(conn) =>
            if !conn.closing && !conn.failed() {
              match conn.operations.finish_object_stream(stream) {
                Ok(_) => ()
                Err(Driver(_)) => {
                  self.queue_cleanup(conn.id)
                  self.abort_downstream_target(target)
                }
                Err(Session(_)) => self.abort_downstream_target(target)
              }
            }
          None => self.abort_downstream_target(target)
        }
      }
  }
}

///|
fn RelayCore::handle_object_stream_finished(
  self : RelayCore,
  conn : RelayConnection,
  upstream_stream : @session.StreamId,
) -> Unit {
  let state = match conn.upstream_streams.remove_and_get(upstream_stream) {
    Some(value) => value
    None => return
  }
  for target in state.targets {
    if target.retired || target.dead {
      continue
    }
    target.finish_requested = true
    self.finish_target_stream(target)
  }
}

///|
fn RelayCore::handle_object_stream_reset(
  self : RelayCore,
  conn : RelayConnection,
  upstream_stream : @session.StreamId,
) -> Unit {
  let state = match conn.upstream_streams.remove_and_get(upstream_stream) {
    Some(value) => value
    None => return
  }
  for target in state.targets {
    if target.retired {
      continue
    }
    self.abort_downstream_target(target)
  }
}

///|
fn RelayCore::handle_datagram_notice(
  self : RelayCore,
  conn : RelayConnection,
  notice : @session.DatagramNotice,
) -> Unit {
  match notice {
    ObjectDatagramReceivedNotice(request_id, _track, datagram) =>
      self.handle_object_datagram(conn, request_id, datagram)
    _ => ()
  }
}

///|
fn RelayCore::handle_object_datagram(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
  datagram : @protocol.ObjectDatagram,
) -> Unit {
  let publisher = match conn.publishers.get(request_id) {
    Some(value) => value
    None => return
  }
  let hub = match self.tracks.get(publisher.track_key) {
    Some(value) => value
    None => return
  }
  for link in hub.links.copy() {
    if !link.active || link.done_sent || link.stopping {
      continue
    }
    guard self.connections.get(link.connection_id) is Some(target_conn) else {
      continue
    }
    if target_conn.closing || target_conn.failed() {
      continue
    }
    let rewritten = @protocol.ObjectDatagram::{
      ..datagram,
      track_alias: link.track_alias.to_uint64(),
    }
    match
      target_conn.operations.send_object_datagram(
        link.subscription_stream,
        rewritten,
      ) {
      Ok(_) => ()
      Err(Driver(_)) => self.queue_cleanup(target_conn.id)
      Err(Session(_)) => ()
    }
  }
}

///|
fn RelayCore::complete_target_for_stream(
  self : RelayCore,
  conn : RelayConnection,
  stream : @session.StreamId,
) -> Unit {
  match conn.targets_by_stream.get(stream) {
    Some(target) => {
      self.retire_target(target)
      if target.link.pending_done is Some(_) {
        self.try_complete_link(target.link)
      }
    }
    None => ()
  }
}

///|
fn RelayCore::finish_fill_stream(
  self : RelayCore,
  conn : RelayConnection,
  stream : @session.StreamId,
) -> Unit {
  match conn.fill_stream_refs.remove_and_get(stream) {
    Some(entry) => {
      match conn.fill_request_links.get(entry.request_id) {
        Some(owner) =>
          if owner == entry.link_id {
            conn.fill_request_links.remove(entry.request_id)
          }
        None => ()
      }
      self.finish_fill_for_link(conn, entry.link_id)
    }
    None => ()
  }
}

///|
fn RelayCore::handle_stream_notice(
  self : RelayCore,
  conn : RelayConnection,
  notice : @session.StreamNotice,
) -> Unit {
  match notice {
    ObjectStreamSendFinishedNotice(stream) =>
      self.complete_target_for_stream(conn, stream)
    StreamSendFinishedNotice(stream, completion) =>
      match completion {
        Reset => {
          self.finish_fill_stream(conn, stream)
          self.complete_target_for_stream(conn, stream)
        }
        _ => ()
      }
    StreamDroppedNotice(stream, _reason) => {
      self.finish_fill_stream(conn, stream)
      self.complete_target_for_stream(conn, stream)
    }
  }
}

///|
fn RelayCore::handle_fetch_notice(
  self : RelayCore,
  conn : RelayConnection,
  notice : @session.FetchNotice,
) -> Unit {
  match notice {
    PeerFetchRequestedNotice(token, track, start, end, parameters) =>
      self.handle_peer_fetch(conn, token, track, start, end, parameters)
    PeerFetchFinishedNotice(request_id) => {
      self.finish_fill_for_request(conn, request_id)
      self.handle_downstream_fetch_finished(conn, request_id)
    }
    PeerFetchResetNotice(request_id, stream, _code) => {
      self.handle_peer_fetch_reset(conn, request_id, stream)
      self.handle_downstream_fetch_cancelled(conn, request_id)
    }
    PeerFetchUpdateRequestedNotice(update, parameters) =>
      self.handle_fetch_update(conn, update, parameters)
    PeerFetchUpdateRejectedNotice(update, _error) =>
      self.handle_downstream_fetch_cancelled(conn, update.request_id())
    PeerFetchCancelledNotice(token, _code) => {
      self.finish_fill_for_request(conn, token.request_id())
      self.handle_downstream_fetch_cancelled(conn, token.request_id())
    }
    LocalFetchAcceptedNotice(_request_id, _stream) => ()
    LocalFetchEndOfTrackNotice(_request_id) => ()
    LocalFetchResponseAcceptedNotice(request_id, _stream, response) =>
      self.handle_upstream_fetch_response(conn, request_id, response)
    FetchObjectReceivedNotice(request_id, object) =>
      self.handle_upstream_fetch_object(conn, request_id, object)
    FetchRangeEndedNotice(request_id, range_end) =>
      self.handle_upstream_fetch_range_end(conn, request_id, range_end)
    LocalFetchFinishedNotice(request_id) =>
      self.handle_upstream_fetch_finished(conn, request_id)
    LocalFetchFailedNotice(request_id, error) =>
      self.handle_upstream_fetch_failed(conn, request_id, error)
    LocalFetchResetNotice(request_id, _stream, code) =>
      self.handle_upstream_fetch_reset(conn, request_id, code)
    LocalFetchCancelledNotice(request_id, code) =>
      self.handle_upstream_fetch_cancelled(conn, request_id, code)
    _ => ()
  }
}
