///|
priv enum CompletedRequestKey {
  TrackRequestRecord(RequestId)
  InboundSubscriptionRecord(StreamId)
  PublishedSubscriptionRecord(StreamId)
  FetchRecord(RequestId)
  NamespaceRequestRecord(RequestId)
  NamespaceSubscriptionRecord(RequestId)
  InboundNamespaceSubscriptionRecord(StreamId)
  SubscribeTracksRequestRecord(RequestId)
  InboundSubscribeTracksRecord(StreamId)
  TrackStatusRequestRecord(RequestId)
  InboundTrackStatusRecord(StreamId)
}

///|
fn opened_request_stream_fully_closed(
  stream : StreamId?,
  lifetime : @lifecycle.RequestLifetime,
) -> Bool {
  match stream {
    None => false
    Some(_) => lifetime.local_send_closed && lifetime.peer_send_closed
  }
}

///|
fn Session::has_pending_object_stream_for(
  self : Session,
  subscription_stream : StreamId,
) -> Bool {
  for (_, pending) in self.object_streams.pending_object_streams {
    if pending.subscription_stream == subscription_stream {
      return true
    }
  }
  false
}

///|
fn Session::has_outgoing_object_stream_for(
  self : Session,
  subscription_stream : StreamId,
) -> Bool {
  for (_, outgoing) in self.object_streams.outgoing_object_streams {
    if outgoing.subscription_stream == subscription_stream {
      return true
    }
  }
  false
}

///|
fn Session::has_incoming_object_stream_for(
  self : Session,
  request_id : RequestId,
) -> Bool {
  for (_, incoming) in self.object_streams.incoming_object_streams {
    if incoming.request_id == Some(request_id) {
      return true
    }
  }
  false
}

///|
fn Session::has_fill_fetch_for(self : Session, owner : RequestId) -> Bool {
  for (_, fetch) in self.fetch.fetches {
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
  for (stream, subscription) in self.track_requests.published_subscriptions {
    if subscription.request_id == request_id {
      return true
    }
    match self.request_routing.request_stream_routes.get(stream) {
      Some(InboundSubscription(_)) =>
        match self.track_requests.inbound_subscriptions.get(stream) {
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
fn Session::client_request_evictable(
  self : Session,
  request_id : RequestId,
  request : ClientRequest,
) -> Bool {
  if !request.state.is_terminal() ||
    request.has_active_work() ||
    request.pending_local_update is Some(_) ||
    !opened_request_stream_fully_closed(request.stream, request.lifetime) {
    return false
  }
  if self.has_incoming_object_stream_for(request_id) {
    return false
  }
  match request.stream {
    Some(stream) =>
      if self.has_pending_object_stream_for(stream) ||
        self.has_outgoing_object_stream_for(stream) {
        return false
      }
    None => ()
  }
  if self.has_fill_fetch_for(request_id) {
    return false
  }
  if request.kind == Publishing {
    if self.has_published_subscription_for_request(request_id) {
      return false
    }
    for (_, inbound) in self.track_requests.inbound_subscriptions {
      if inbound.publisher_request_id == Some(request_id) ||
        (
          inbound.publisher_request_id is None &&
          inbound.track == request.track &&
          !inbound.state.is_terminal()
        ) {
        return false
      }
    }
  }
  true
}

///|
fn Session::inbound_subscription_evictable(
  self : Session,
  stream : StreamId,
  inbound : InboundSubscription,
) -> Bool {
  if !inbound.state.is_terminal() ||
    !inbound.lifetime.local_send_closed ||
    !inbound.lifetime.peer_send_closed {
    return false
  }
  if self.track_requests.published_subscriptions.get(stream) is Some(_) {
    return false
  }
  if self.has_fill_fetch_for(inbound.request_id) ||
    self.has_pending_object_stream_for(stream) ||
    self.has_outgoing_object_stream_for(stream) {
    return false
  }
  true
}

///|
fn Session::published_subscription_evictable(
  self : Session,
  stream : StreamId,
  subscription : PublishedSubscription,
) -> Bool {
  if !subscription.pending_updates.is_empty() ||
    subscription.pending_failure is Some(_) ||
    subscription.open_stream_count != 0UL ||
    self.has_pending_object_stream_for(stream) ||
    self.has_outgoing_object_stream_for(stream) ||
    self.has_fill_fetch_for(subscription.request_id) {
    return false
  }
  match self.track_requests.inbound_subscriptions.get(stream) {
    Some(inbound) =>
      inbound.state.is_terminal() &&
      inbound.lifetime.local_send_closed &&
      inbound.lifetime.peer_send_closed
    None =>
      match self.track_requests.requests.get(subscription.request_id) {
        Some(request) =>
          request.state.is_terminal() &&
          request.lifetime.local_send_closed &&
          request.lifetime.peer_send_closed
        None => true
      }
  }
}

///|
fn fill_fetch_is_streamless(fetch : ClientFetch) -> Bool {
  fetch.fill && fetch.stream is None
}

///|
fn Session::fetch_evictable(self : Session, fetch : ClientFetch) -> Bool {
  let stream_closed = fill_fetch_is_streamless(fetch) ||
    opened_request_stream_fully_closed(fetch.stream, fetch.lifetime)
  if !fetch.state.is_terminal() ||
    fetch.pending_update_id is Some(_) ||
    fetch.data_stream is Some(_) ||
    !stream_closed {
    return false
  }
  if self.fetch.inbound_fetch_request_ids.get(fetch.request_id) is Some(_) {
    return false
  }
  for (_, inbound) in self.fetch.inbound_fetch_streams {
    if inbound.request_id == fetch.request_id {
      return false
    }
  }
  for (_, outgoing) in self.fetch.outgoing_fetch_streams {
    if outgoing.request_id == fetch.request_id {
      return false
    }
  }
  true
}

///|
fn namespace_request_evictable(request : NamespaceRequest) -> Bool {
  request.state.is_terminal() &&
  request.pending_updates.is_empty() &&
  request.pending_local_update_id is None &&
  opened_request_stream_fully_closed(request.stream, request.lifetime)
}

///|
fn namespace_subscription_evictable(request : NamespaceSubscription) -> Bool {
  request.state.is_terminal() &&
  request.pending_update is None &&
  request.active_namespaces.is_empty() &&
  opened_request_stream_fully_closed(request.stream, request.lifetime)
}

///|
fn inbound_namespace_subscription_evictable(
  inbound : InboundNamespaceSubscription,
) -> Bool {
  inbound.state.is_terminal() &&
  inbound.lifetime.local_send_closed &&
  inbound.lifetime.peer_send_closed &&
  inbound.pending_updates.is_empty() &&
  inbound.active_namespaces.is_empty()
}

///|
fn subscribe_tracks_request_evictable(request : SubscribeTracksRequest) -> Bool {
  request.state.is_terminal() &&
  request.pending_update is None &&
  opened_request_stream_fully_closed(request.stream, request.lifetime)
}

///|
fn inbound_subscribe_tracks_evictable(inbound : InboundSubscribeTracks) -> Bool {
  inbound.state.is_terminal() &&
  inbound.lifetime.local_send_closed &&
  inbound.lifetime.peer_send_closed &&
  inbound.pending_updates.is_empty()
}

///|
fn track_status_request_evictable(request : TrackStatusRequest) -> Bool {
  request.state.is_terminal() &&
  opened_request_stream_fully_closed(request.stream, request.lifetime)
}

///|
fn inbound_track_status_evictable(inbound : InboundTrackStatus) -> Bool {
  inbound.state.is_terminal() &&
  inbound.lifetime.local_send_closed &&
  inbound.lifetime.peer_send_closed
}

///|
fn Session::collect_completed_requests(self : Session) -> Bool {
  let before = self.completed_requests.length()
  for (request_id, request) in self.track_requests.requests {
    if !request.completed_queued &&
      self.client_request_evictable(request_id, request) {
      request.completed_queued = true
      self.completed_requests.push(TrackRequestRecord(request_id))
    }
  }
  for (stream, inbound) in self.track_requests.inbound_subscriptions {
    if !inbound.completed_queued &&
      self.inbound_subscription_evictable(stream, inbound) {
      inbound.completed_queued = true
      self.completed_requests.push(InboundSubscriptionRecord(stream))
    }
  }
  for (stream, subscription) in self.track_requests.published_subscriptions {
    if !subscription.completed_queued &&
      self.published_subscription_evictable(stream, subscription) {
      subscription.completed_queued = true
      self.completed_requests.push(PublishedSubscriptionRecord(stream))
    }
  }
  for (request_id, fetch) in self.fetch.fetches {
    if !fetch.completed_queued && self.fetch_evictable(fetch) {
      fetch.completed_queued = true
      self.completed_requests.push(FetchRecord(request_id))
    }
  }
  for (request_id, request) in self.namespaces.namespace_requests {
    if !request.completed_queued && namespace_request_evictable(request) {
      request.completed_queued = true
      self.completed_requests.push(NamespaceRequestRecord(request_id))
    }
  }
  for (request_id, request) in self.namespaces.namespace_subscriptions {
    if !request.completed_queued && namespace_subscription_evictable(request) {
      request.completed_queued = true
      self.completed_requests.push(NamespaceSubscriptionRecord(request_id))
    }
  }
  for (stream, inbound) in self.namespaces.inbound_namespace_subscriptions {
    if !inbound.completed_queued &&
      inbound_namespace_subscription_evictable(inbound) {
      inbound.completed_queued = true
      self.completed_requests.push(InboundNamespaceSubscriptionRecord(stream))
    }
  }
  for
    (request_id, request) in self.subscription_tracks.subscribe_tracks_requests {
    if !request.completed_queued && subscribe_tracks_request_evictable(request) {
      request.completed_queued = true
      self.completed_requests.push(SubscribeTracksRequestRecord(request_id))
    }
  }
  for (stream, inbound) in self.subscription_tracks.inbound_subscribe_tracks {
    if !inbound.completed_queued && inbound_subscribe_tracks_evictable(inbound) {
      inbound.completed_queued = true
      self.completed_requests.push(InboundSubscribeTracksRecord(stream))
    }
  }
  for (request_id, request) in self.track_status.track_status_requests {
    if !request.completed_queued && track_status_request_evictable(request) {
      request.completed_queued = true
      self.completed_requests.push(TrackStatusRequestRecord(request_id))
    }
  }
  for (stream, inbound) in self.track_status.inbound_track_status {
    if !inbound.completed_queued && inbound_track_status_evictable(inbound) {
      inbound.completed_queued = true
      self.completed_requests.push(InboundTrackStatusRecord(stream))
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
  self.request_routing.inbound_buffers.remove(stream)
  self.request_routing.request_goaway_streams.remove(stream)
  self.request_routing.request_goaway_deadlines.remove(stream)
  let peer_ids = self.request_routing.peer_request_ids
    .iter()
    .filter_map(fn(entry) {
      let (request_id, mapped_stream) = entry
      if mapped_stream == stream {
        Some(request_id)
      } else {
        None
      }
    })
    .to_array()
  for request_id in peer_ids {
    self.request_routing.peer_request_ids.remove(request_id)
  }
}

///|
fn Session::evict_completed_request(
  self : Session,
  key : CompletedRequestKey,
) -> Bool {
  match key {
    TrackRequestRecord(request_id) =>
      match self.track_requests.requests.get(request_id) {
        None => true
        Some(request) =>
          if !self.client_request_evictable(request_id, request) {
            false
          } else {
            self.track_requests.requests.remove(request_id)
            self.track_requests.largest_published_locations.remove(request_id)
            match request.track_alias {
              Some(track_alias) if self.track_requests.aliases.get(track_alias) ==
                Some(request_id) =>
                self.track_requests.aliases.remove(track_alias)
              _ => ()
            }
            match request.stream {
              Some(stream) => self.clear_request_stream_companions(stream)
              None => ()
            }
            true
          }
      }
    InboundSubscriptionRecord(stream) =>
      match self.track_requests.inbound_subscriptions.get(stream) {
        None => true
        Some(inbound) =>
          if !self.inbound_subscription_evictable(stream, inbound) {
            false
          } else {
            self.track_requests.inbound_subscriptions.remove(stream)
            self.clear_request_stream_companions(stream)
            true
          }
      }
    PublishedSubscriptionRecord(stream) =>
      match self.track_requests.published_subscriptions.get(stream) {
        None => true
        Some(subscription) =>
          if !self.published_subscription_evictable(stream, subscription) {
            false
          } else {
            self.remove_pending_joining_location(
              subscription.publisher_request_id,
              stream,
            )
            self.track_requests.published_subscriptions.remove(stream)
            true
          }
      }
    FetchRecord(request_id) =>
      match self.fetch.fetches.get(request_id) {
        None => true
        Some(fetch) =>
          if !self.fetch_evictable(fetch) {
            false
          } else {
            self.fetch.fetches.remove(request_id)
            self.fetch.evicted_fetches.push({
              request_id,
              locally_initiated: fetch.locally_initiated,
              error_code: fetch.lifetime.cancel_error_code.unwrap_or(1UL),
            })
            let limit = self.config.max_completed_requests
            while self.fetch.evicted_fetches.length().to_uint64() > limit {
              ignore(self.fetch.evicted_fetches.remove(0))
            }
            match fetch.stream {
              Some(stream) => self.clear_request_stream_companions(stream)
              None => ()
            }
            true
          }
      }
    NamespaceRequestRecord(request_id) =>
      match self.namespaces.namespace_requests.get(request_id) {
        None => true
        Some(request) =>
          if !namespace_request_evictable(request) {
            false
          } else {
            self.namespaces.namespace_requests.remove(request_id)
            match request.stream {
              Some(stream) => self.clear_request_stream_companions(stream)
              None => ()
            }
            true
          }
      }
    NamespaceSubscriptionRecord(request_id) =>
      match self.namespaces.namespace_subscriptions.get(request_id) {
        None => true
        Some(request) =>
          if !namespace_subscription_evictable(request) {
            false
          } else {
            self.namespaces.namespace_subscriptions.remove(request_id)
            match request.stream {
              Some(stream) => self.clear_request_stream_companions(stream)
              None => ()
            }
            true
          }
      }
    InboundNamespaceSubscriptionRecord(stream) =>
      match self.namespaces.inbound_namespace_subscriptions.get(stream) {
        None => true
        Some(inbound) =>
          if !inbound_namespace_subscription_evictable(inbound) {
            false
          } else {
            self.namespaces.inbound_namespace_subscriptions.remove(stream)
            self.clear_request_stream_companions(stream)
            true
          }
      }
    SubscribeTracksRequestRecord(request_id) =>
      match self.subscription_tracks.subscribe_tracks_requests.get(request_id) {
        None => true
        Some(request) =>
          if !subscribe_tracks_request_evictable(request) {
            false
          } else {
            self.subscription_tracks.subscribe_tracks_requests.remove(
              request_id,
            )
            match request.stream {
              Some(stream) => self.clear_request_stream_companions(stream)
              None => ()
            }
            true
          }
      }
    InboundSubscribeTracksRecord(stream) =>
      match self.subscription_tracks.inbound_subscribe_tracks.get(stream) {
        None => true
        Some(inbound) =>
          if !inbound_subscribe_tracks_evictable(inbound) {
            false
          } else {
            self.subscription_tracks.inbound_subscribe_tracks.remove(stream)
            self.clear_request_stream_companions(stream)
            true
          }
      }
    TrackStatusRequestRecord(request_id) =>
      match self.track_status.track_status_requests.get(request_id) {
        None => true
        Some(request) =>
          if !track_status_request_evictable(request) {
            false
          } else {
            self.track_status.track_status_requests.remove(request_id)
            match request.stream {
              Some(stream) => self.clear_request_stream_companions(stream)
              None => ()
            }
            true
          }
      }
    InboundTrackStatusRecord(stream) =>
      match self.track_status.inbound_track_status.get(stream) {
        None => true
        Some(inbound) =>
          if !inbound_track_status_evictable(inbound) {
            false
          } else {
            self.track_status.inbound_track_status.remove(stream)
            self.clear_request_stream_companions(stream)
            true
          }
      }
  }
}

///|

///|
/// Count every retained request record, including active requests. The
/// aggregate receive budget charges all of them as retained metadata: active
/// records pin the same state and companion route entries as completed ones,
/// so limiting the charge to terminal records would let peer-driven active
/// requests bypass `max_session_buffered_bytes`.
fn Session::retained_request_record_count(self : Session) -> UInt64 {
  self.track_requests.requests.length().to_uint64() +
  self.track_requests.inbound_subscriptions.length().to_uint64() +
  self.track_requests.published_subscriptions.length().to_uint64() +
  self.fetch.fetches.length().to_uint64() +
  self.namespaces.namespace_requests.length().to_uint64() +
  self.namespaces.namespace_subscriptions.length().to_uint64() +
  self.namespaces.inbound_namespace_subscriptions.length().to_uint64() +
  self.subscription_tracks.subscribe_tracks_requests.length().to_uint64() +
  self.subscription_tracks.inbound_subscribe_tracks.length().to_uint64() +
  self.track_status.track_status_requests.length().to_uint64() +
  self.track_status.inbound_track_status.length().to_uint64()
}

///|
fn Session::evict_completed_requests(self : Session) -> Unit {
  let limit = self.config.max_completed_requests
  if limit == 0UL {
    return
  }
  if !self.retention_dirty {
    return
  }
  self.retention_dirty = false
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
  self.retention_dirty = false
}

///|
fn Session::find_evicted_fetch(
  self : Session,
  request_id : RequestId,
) -> EvictedFetchTombstone? {
  for tombstone in self.fetch.evicted_fetches {
    if tombstone.request_id == request_id {
      return Some(tombstone)
    }
  }
  None
}
