///|
fn Session::has_pending_object_stream_for(
  self : Session,
  subscription_stream : StreamId,
) -> Bool {
  self.objects.has_pending_for(subscription_stream)
}

///|
fn Session::has_outgoing_object_stream_for(
  self : Session,
  subscription_stream : StreamId,
) -> Bool {
  self.objects.has_outgoing_for(subscription_stream)
}

///|
fn Session::has_incoming_object_stream_for(
  self : Session,
  request_id : RequestId,
) -> Bool {
  self.objects.has_incoming_for(request_id)
}

///|
fn Session::has_fill_fetch_for(self : Session, owner : RequestId) -> Bool {
  for (_, fetch) in self.requests.fetch.fetches {
    if fetch.fill && fetch.fill_owner == Some(owner) {
      return true
    }
  }
  false
}

///|
fn Session::has_published_subscription_for_request(
  self : Session,
  request_id : RequestId,
) -> Bool {
  for
    (stream, subscription) in self.requests.track_requests.published_subscriptions {
    if subscription.request_id == request_id {
      return true
    }
    match self.router.owner(stream) {
      Some(owner) if owner.family() == InboundSubscriptionFamily =>
        match self.requests.inbound_subscription(stream) {
          Some(inbound) if inbound.publisher_request_id == Some(request_id) =>
            return true
          _ => ()
        }
      _ => ()
    }
  }
  false
}

///|
fn Session::has_fetch_stream_for(
  self : Session,
  request_id : RequestId,
) -> Bool {
  for (_, inbound) in self.requests.fetch.inbound_fetch_streams {
    if inbound.request_id == request_id {
      return true
    }
  }
  for (_, outgoing) in self.requests.fetch.outgoing_fetch_streams {
    if outgoing.request_id == request_id {
      return true
    }
  }
  false
}

///|
/// Whether a fetch record is a streamless fill fetch (a fill fetch attached to
/// a subscription stream that never owns its own request stream).
fn Session::fetch_is_streamless(self : Session, request_id : RequestId) -> Bool {
  match self.requests.fetch_record(request_id) {
    Some(fetch) => fetch.fill && fetch.core.stream is None
    None => false
  }
}

///|
/// Family-specific part of the retention predicate. The shared base
/// (`RequestCore::evictable_base`) is checked by `request_evictable` first;
/// this function only adds cross-family reference checks and per-family
/// pending-work checks.
fn Session::request_extra_evictable(self : Session, key : RequestKey) -> Bool {
  match key {
    TrackRequestRecord(request_id) =>
      match self.requests.track_request(request_id) {
        Some(request) => {
          if request.has_active_work() ||
            self.has_incoming_object_stream_for(request_id) ||
            self.has_fill_fetch_for(request_id) {
            return false
          }
          match request.core.stream {
            Some(stream) =>
              if self.has_pending_object_stream_for(stream) ||
                self.has_outgoing_object_stream_for(stream) {
                return false
              }
            None => ()
          }
          if request.kind == Publishing {
            if self.has_published_subscription_for_request(request_id) {
              return false
            }
            for
              (_, inbound) in self.requests.track_requests.inbound_subscriptions {
              if inbound.publisher_request_id == Some(request_id) ||
                (
                  inbound.publisher_request_id is None &&
                  inbound.track == request.track &&
                  !inbound.core.state.is_terminal()
                ) {
                return false
              }
            }
          }
          true
        }
        None => true
      }
    InboundSubscriptionRecord(stream) =>
      match self.requests.inbound_subscription(stream) {
        Some(inbound) =>
          self.requests.published_subscription(stream) is None &&
          !self.has_fill_fetch_for(inbound.request_id) &&
          !self.has_pending_object_stream_for(stream) &&
          !self.has_outgoing_object_stream_for(stream)
        None => true
      }
    PublishedSubscriptionRecord(stream) =>
      match self.requests.published_subscription(stream) {
        Some(subscription) => {
          if !subscription.pending_updates.is_empty() ||
            subscription.pending_failure is Some(_) ||
            subscription.open_stream_count != 0UL ||
            self.has_pending_object_stream_for(stream) ||
            self.has_outgoing_object_stream_for(stream) ||
            self.has_fill_fetch_for(subscription.request_id) {
            return false
          }
          match self.requests.inbound_subscription(stream) {
            Some(inbound) =>
              inbound.core.state.is_terminal() &&
              inbound.core.lifetime.local_send_closed &&
              inbound.core.lifetime.peer_send_closed
            None =>
              match self.requests.track_request(subscription.request_id) {
                Some(request) =>
                  request.core.state.is_terminal() &&
                  request.core.lifetime.local_send_closed &&
                  request.core.lifetime.peer_send_closed
                None => true
              }
          }
        }
        None => true
      }
    FetchRecord(request_id) =>
      match self.requests.fetch_record(request_id) {
        Some(fetch) =>
          fetch.pending_update_id is None &&
          fetch.data_stream is None &&
          self.requests.inbound_fetch_request_stream(request_id) is None &&
          !self.has_fetch_stream_for(request_id)
        None => true
      }
    NamespaceRequestRecord(request_id) =>
      match self.requests.namespace_request(request_id) {
        Some(request) =>
          request.pending_updates.is_empty() &&
          request.pending_local_update_id is None
        None => true
      }
    NamespaceSubscriptionRecord(request_id) =>
      match self.requests.namespace_subscription(request_id) {
        Some(request) =>
          request.pending_update is None && request.active_namespaces.is_empty()
        None => true
      }
    InboundNamespaceSubscriptionRecord(stream) =>
      match self.requests.inbound_namespace_subscription(stream) {
        Some(inbound) =>
          inbound.pending_updates.is_empty() &&
          inbound.active_namespaces.is_empty()
        None => true
      }
    SubscribeTracksRequestRecord(request_id) =>
      match self.requests.subscribe_tracks_request(request_id) {
        Some(request) => request.pending_update is None
        None => true
      }
    InboundSubscribeTracksRecord(stream) =>
      match self.requests.inbound_subscribe_tracks(stream) {
        Some(inbound) => inbound.pending_updates.is_empty()
        None => true
      }
    TrackStatusRequestRecord(_) => true
    InboundTrackStatusRecord(_) => true
  }
}

///|
/// The single retention predicate for every request family. A missing record is
/// treated as already evicted. The shared base comes from the family metadata
/// and `RequestCore`; only the family-specific reference checks live in
/// `request_extra_evictable`.
fn Session::request_evictable(self : Session, key : RequestKey) -> Bool {
  let core = match self.request_core(key) {
    Some(core) => core
    None => return true
  }
  let base = match key.family().meta().evict_base {
    OwnCore => core.evictable_base(false)
    OwnCoreOrStreamless =>
      core.evictable_base(
        match key {
          FetchRecord(request_id) => self.fetch_is_streamless(request_id)
          _ => false
        },
      )
    Paired => true
  }
  base && self.request_extra_evictable(key)
}

///|
fn Session::collect_completed_requests(self : Session) -> Bool {
  let before = self.completed_requests.length()
  for family in RequestFamily::all() {
    for key in self.request_keys_in_family(family) {
      match self.request_core(key) {
        Some(core) =>
          if !core.completed_queued && self.request_evictable(key) {
            core.completed_queued = true
            self.completed_requests.push(key)
          }
        None => ()
      }
    }
  }
  self.completed_requests.length() > before
}

///|
fn Session::clear_request_stream_companions(
  self : Session,
  stream : StreamId,
) -> Unit {
  self.release_peer_update_ids_for_stream(stream)
  self.release_inbound_buffer(stream)
  self.router.clear_request_goaway(stream)
  self.router.release_peer_request_ids_for_stream(stream)
}

///|
fn Session::evict_completed_request(self : Session, key : RequestKey) -> Bool {
  match self.request_core(key) {
    None => true
    Some(_) =>
      if !self.request_evictable(key) {
        false
      } else {
        self.remove_request_record(key)
        true
      }
  }
}

///|
/// Enforce `max_completed_requests`. This runs after every action batch and
/// only walks the retained records when the O(1) record count exceeds the
/// limit, so the common path costs one sum over the family map lengths.
///
/// Retention contract (see also `completed_retention_wbtest.mbt`):
/// - A completed request record becomes evictable from protocol state alone:
///   its `RequestPhase` is terminal, its request stream is closed in both
///   send directions (`local_send_closed && peer_send_closed`), and no other
///   family or object/fetch stream still references it.
/// - Transport completion is deliberately not part of the predicate. Pending
///   sends are tracked separately in `pending_sends` and gate session drain
///   (`has_drain_work`), not record retention. Evicting a record never
///   releases or forgets a pending send.
/// - After eviction, late transport events for the stream (`SendCompleted`,
///   `StreamReset`, `StreamDropped`, `StreamDataCommitted`) are resolved via
///   the request-stream route tombstone and sink to no-ops; see
///   `late_transport_event_after_eviction_wbtest`.
fn Session::evict_completed_requests(self : Session) -> Unit {
  let limit = self.config.max_completed_requests
  if limit == 0UL {
    return
  }
  if self.retained_request_record_count() <= limit {
    return
  }
  ignore(self.collect_completed_requests())
  while true {
    let mut evicted = false
    let mut index = 0
    while self.completed_requests.length().to_uint64() > limit &&
          index < self.completed_requests.length() {
      let key = self.completed_requests[index]
      if self.evict_completed_request(key) {
        ignore(self.completed_requests.remove(index))
        evicted = true
      } else {
        index = index + 1
      }
    }
    if !evicted {
      break
    }
    if self.completed_requests.length().to_uint64() <= limit &&
      self.retained_request_record_count() <= limit {
      break
    }
    if !self.collect_completed_requests() &&
      self.completed_requests.length().to_uint64() <= limit {
      break
    }
  }
}

///|
fn Session::find_evicted_fetch(
  self : Session,
  request_id : RequestId,
) -> EvictedFetchTombstone? {
  self.requests.find_evicted_fetch(request_id)
}
