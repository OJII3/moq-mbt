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
  self.streams.has_outgoing_for(subscription_stream)
}

///|
fn Session::fetch_is_streamless(self : Session, request_id : RequestId) -> Bool {
  match self.requests.fetch_record(request_id) {
    Some(fetch) => fetch.fill && fetch.core.stream is None
    None => false
  }
}

///|
/// The paired record that keeps a published subscription alive: the inbound
/// subscription on the same stream when it exists, otherwise the local track
/// request that owns the subscription.
fn Session::paired_subscription_closed(
  self : Session,
  stream : StreamId,
  request_id : RequestId,
) -> Bool {
  match self.requests.records.get(InboundSubscriptionRecord(stream)) {
    Some(record) => {
      let core = record.core()
      core.state.is_terminal() &&
      core.lifetime.local_send_closed &&
      core.lifetime.peer_send_closed
    }
    None =>
      match self.requests.records.get(TrackRequestRecord(request_id)) {
        Some(record) => {
          let core = record.core()
          core.state.is_terminal() &&
          core.lifetime.local_send_closed &&
          core.lifetime.peer_send_closed
        }
        None => true
      }
  }
}

///|
/// Extra eviction conditions derived only from the record's owned links and
/// family payload, never from scanning unrelated maps.
fn Session::request_record_evictable_extra(
  self : Session,
  key : RequestKey,
) -> Bool {
  let record = match self.requests.record(key) {
    Some(record) => record
    None => return true
  }
  if record.has_owned_links() {
    return false
  }
  match record.payload {
    TrackRequestPayload(request) => !request.has_active_work()
    InboundSubscriptionPayload(_) =>
      match key {
        InboundSubscriptionRecord(stream) =>
          !self.requests.records.contains(PublishedSubscriptionRecord(stream))
        _ => true
      }
    PublishedSubscriptionPayload(subscription) =>
      subscription.pending_updates.is_empty() &&
      subscription.pending_failure is None &&
      subscription.open_stream_count == 0UL &&
      (match key {
        PublishedSubscriptionRecord(stream) =>
          self.paired_subscription_closed(stream, subscription.request_id)
        _ => true
      })
    FetchPayload(fetch) =>
      fetch.pending_update_id is None &&
      fetch.pending_peer_updates.is_empty() &&
      fetch.data_stream is None
    NamespaceRequestPayload(request) =>
      request.pending_updates.is_empty() &&
      request.pending_local_update_id is None
    NamespaceSubscriptionPayload(request) =>
      request.pending_update is None && request.active_namespaces.is_empty()
    InboundNamespaceSubscriptionPayload(inbound) =>
      inbound.pending_updates.is_empty() && inbound.active_namespaces.is_empty()
    SubscribeTracksRequestPayload(request) => request.pending_update is None
    InboundSubscribeTracksPayload(inbound) => inbound.pending_updates.is_empty()
    TrackStatusRequestPayload(_) => true
    InboundTrackStatusPayload(_) => true
  }
}

///|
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
  base && self.request_record_evictable_extra(key)
}

///|
fn Session::collect_completed_requests(self : Session) -> Bool {
  let before = self.completed_requests.length()
  for key in self.requests.all_keys() {
    match self.request_core(key) {
      Some(core) =>
        if !core.completed_queued && self.request_evictable(key) {
          core.completed_queued = true
          self.completed_requests.push(key)
        }
      None => ()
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
  self.goaways.clear_request_goaway(stream)
  self.clear_request_goaway_deadlines(stream)
  self.requests.release_peer_request_ids_for_stream(stream)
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
