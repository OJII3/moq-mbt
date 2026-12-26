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
    Some(track) => self.clear_track_cache(track)
    None => ()
  }
  self.tracks.remove(key)
  self.prune_skipped_track(key)
}
