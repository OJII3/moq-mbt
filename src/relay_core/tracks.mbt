///|
fn hub_track_is_removable(track : HubTrack) -> Bool {
  track.publishers.is_empty() &&
  track.links.is_empty() &&
  track.cache.objects.is_empty() &&
  track.cache.tail is None &&
  track.largest_object is None
}

///|
fn RelayCore::maybe_remove_empty_track(self : RelayCore, key : String) -> Unit {
  for job_id in sorted_int64_keys(self.upstream_fetches) {
    guard self.upstream_fetches.get(job_id) is Some(job) else { continue }
    if job.track_key == key && !job.closed {
      return
    }
  }
  if self.has_pending_subscription_for_track(key) ||
    self.has_pending_upstream_subscription_for_track(key) {
    return
  }
  for id in self.connection_ids() {
    guard self.connections.get(id) is Some(conn) else { continue }
    for request_id in sorted_request_id_keys(conn.upstream_subscriptions) {
      guard conn.upstream_subscriptions.get(request_id) is Some(subscription) else {
        continue
      }
      if subscription.track_key == key {
        return
      }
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
  for job_id in sorted_int64_keys(self.upstream_fetches) {
    guard self.upstream_fetches.get(job_id) is Some(job) else { continue }
    if !job.closed && job.track_key == key {
      return true
    }
  }
  false
}

///|
fn RelayCore::find_reclaimable_retained_track(self : RelayCore) -> String? {
  let mut oldest_key : String? = None
  let mut oldest_seq = 0UL
  for key in sorted_string_keys(self.tracks) {
    guard self.tracks.get(key) is Some(track) else { continue }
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
    if self.has_pending_upstream_subscription_for_track(key) {
      continue
    }
    let mut has_upstream = false
    for id in self.connection_ids() {
      guard self.connections.get(id) is Some(conn) else { continue }
      for request_id in sorted_request_id_keys(conn.upstream_subscriptions) {
        guard conn.upstream_subscriptions.get(request_id) is Some(subscription) else {
          continue
        }
        if subscription.track_key == key {
          has_upstream = true
        }
      }
    }
    if has_upstream {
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
    Some(track) => self.clear_track_cache(track)
    None => ()
  }
  self.tracks.remove(key)
  self.prune_skipped_track(key)
}
