///|
/// One variant per request family. Every family owns exactly one family map in
/// the session state; the metadata returned by `RequestFamily::meta()` describes
/// how the shared `RequestCore` operations treat that map.
#derive(Eq)
priv enum RequestFamily {
  TrackRequestFamily
  InboundSubscriptionFamily
  PublishedSubscriptionFamily
  FetchFamily
  NamespaceRequestFamily
  NamespaceSubscriptionFamily
  InboundNamespaceSubscriptionFamily
  SubscribeTracksRequestFamily
  InboundSubscribeTracksFamily
  TrackStatusRequestFamily
  InboundTrackStatusFamily
}

///|
fn RequestFamily::all() -> Array[RequestFamily] {
  [
    TrackRequestFamily,
    InboundSubscriptionFamily,
    PublishedSubscriptionFamily,
    FetchFamily,
    NamespaceRequestFamily,
    NamespaceSubscriptionFamily,
    InboundNamespaceSubscriptionFamily,
    SubscribeTracksRequestFamily,
    InboundSubscribeTracksFamily,
    TrackStatusRequestFamily,
    InboundTrackStatusFamily,
  ]
}

///|
/// How a family derives the shared part of its retention predicate.
priv enum RequestEvictBase {
  /// Terminal phase plus a fully closed request stream.
  OwnCore
  /// Like `OwnCore`, but a record that never opened a stream (a streamless
  /// fill fetch) is also closed.
  OwnCoreOrStreamless
  /// The record has no lifecycle of its own; a paired record decides.
  Paired
}

///|
priv struct RequestFamilyMeta {
  owns_request_stream : Bool
  evict_base : RequestEvictBase
  accepts_peer_goaway : Bool
  inbound_route_family : InboundRouteFamily?
}

///|
fn RequestFamily::meta(self : RequestFamily) -> RequestFamilyMeta {
  match self {
    TrackRequestFamily =>
      {
        owns_request_stream: true,
        evict_base: OwnCore,
        accepts_peer_goaway: false,
        inbound_route_family: None,
      }
    InboundSubscriptionFamily =>
      {
        owns_request_stream: true,
        evict_base: OwnCore,
        accepts_peer_goaway: true,
        inbound_route_family: Some(InboundSubscriptionRoute),
      }
    PublishedSubscriptionFamily =>
      {
        owns_request_stream: false,
        evict_base: Paired,
        accepts_peer_goaway: false,
        inbound_route_family: None,
      }
    FetchFamily =>
      {
        owns_request_stream: true,
        evict_base: OwnCoreOrStreamless,
        accepts_peer_goaway: false,
        inbound_route_family: None,
      }
    NamespaceRequestFamily =>
      {
        owns_request_stream: true,
        evict_base: OwnCore,
        accepts_peer_goaway: true,
        inbound_route_family: Some(NamespaceRequestRoute),
      }
    NamespaceSubscriptionFamily =>
      {
        owns_request_stream: true,
        evict_base: OwnCore,
        accepts_peer_goaway: false,
        inbound_route_family: None,
      }
    InboundNamespaceSubscriptionFamily =>
      {
        owns_request_stream: true,
        evict_base: OwnCore,
        accepts_peer_goaway: true,
        inbound_route_family: Some(InboundNamespaceSubscriptionRoute),
      }
    SubscribeTracksRequestFamily =>
      {
        owns_request_stream: true,
        evict_base: OwnCore,
        accepts_peer_goaway: false,
        inbound_route_family: None,
      }
    InboundSubscribeTracksFamily =>
      {
        owns_request_stream: true,
        evict_base: OwnCore,
        accepts_peer_goaway: true,
        inbound_route_family: Some(InboundSubscribeTracksRoute),
      }
    TrackStatusRequestFamily =>
      {
        owns_request_stream: true,
        evict_base: OwnCore,
        accepts_peer_goaway: false,
        inbound_route_family: None,
      }
    InboundTrackStatusFamily =>
      {
        owns_request_stream: true,
        evict_base: OwnCore,
        accepts_peer_goaway: true,
        inbound_route_family: Some(InboundTrackStatusRoute),
      }
  }
}

///|
/// The single key used to address any request family record in retention,
/// routing, and removal. Variant names are stable across the family maps.
priv enum RequestKey {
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
fn RequestKey::family(self : RequestKey) -> RequestFamily {
  match self {
    TrackRequestRecord(_) => TrackRequestFamily
    InboundSubscriptionRecord(_) => InboundSubscriptionFamily
    PublishedSubscriptionRecord(_) => PublishedSubscriptionFamily
    FetchRecord(_) => FetchFamily
    NamespaceRequestRecord(_) => NamespaceRequestFamily
    NamespaceSubscriptionRecord(_) => NamespaceSubscriptionFamily
    InboundNamespaceSubscriptionRecord(_) => InboundNamespaceSubscriptionFamily
    SubscribeTracksRequestRecord(_) => SubscribeTracksRequestFamily
    InboundSubscribeTracksRecord(_) => InboundSubscribeTracksFamily
    TrackStatusRequestRecord(_) => TrackStatusRequestFamily
    InboundTrackStatusRecord(_) => InboundTrackStatusFamily
  }
}

///|
/// Build the family's key from its two possible identifiers. Stream-keyed
/// families ignore `request_id`; request-id-keyed families ignore `stream`.
fn RequestKey::from_family(
  family : RequestFamily,
  request_id : RequestId,
  stream : StreamId,
) -> RequestKey {
  match family {
    TrackRequestFamily => TrackRequestRecord(request_id)
    InboundSubscriptionFamily => InboundSubscriptionRecord(stream)
    PublishedSubscriptionFamily => PublishedSubscriptionRecord(stream)
    FetchFamily => FetchRecord(request_id)
    NamespaceRequestFamily => NamespaceRequestRecord(request_id)
    NamespaceSubscriptionFamily => NamespaceSubscriptionRecord(request_id)
    InboundNamespaceSubscriptionFamily =>
      InboundNamespaceSubscriptionRecord(stream)
    SubscribeTracksRequestFamily => SubscribeTracksRequestRecord(request_id)
    InboundSubscribeTracksFamily => InboundSubscribeTracksRecord(stream)
    TrackStatusRequestFamily => TrackStatusRequestRecord(request_id)
    InboundTrackStatusFamily => InboundTrackStatusRecord(stream)
  }
}

///|
/// The shared core of a family record, or `None` when the record was already
/// evicted. The returned value is the record's own core (not a copy), so
/// mutating it updates the retained record.
fn RequestTable::core(self : RequestTable, key : RequestKey) -> RequestCore? {
  match key {
    TrackRequestRecord(request_id) =>
      match self.track_requests.requests.get(request_id) {
        Some(record) => Some(record.core)
        None => None
      }
    InboundSubscriptionRecord(stream) =>
      match self.track_requests.inbound_subscriptions.get(stream) {
        Some(record) => Some(record.core)
        None => None
      }
    PublishedSubscriptionRecord(stream) =>
      match self.track_requests.published_subscriptions.get(stream) {
        Some(record) => Some(record.core)
        None => None
      }
    FetchRecord(request_id) =>
      match self.fetch.fetches.get(request_id) {
        Some(record) => Some(record.core)
        None => None
      }
    NamespaceRequestRecord(request_id) =>
      match self.namespaces.namespace_requests.get(request_id) {
        Some(record) => Some(record.core)
        None => None
      }
    NamespaceSubscriptionRecord(request_id) =>
      match self.namespaces.namespace_subscriptions.get(request_id) {
        Some(record) => Some(record.core)
        None => None
      }
    InboundNamespaceSubscriptionRecord(stream) =>
      match self.namespaces.inbound_namespace_subscriptions.get(stream) {
        Some(record) => Some(record.core)
        None => None
      }
    SubscribeTracksRequestRecord(request_id) =>
      match self.subscription_tracks.subscribe_tracks_requests.get(request_id) {
        Some(record) => Some(record.core)
        None => None
      }
    InboundSubscribeTracksRecord(stream) =>
      match self.subscription_tracks.inbound_subscribe_tracks.get(stream) {
        Some(record) => Some(record.core)
        None => None
      }
    TrackStatusRequestRecord(request_id) =>
      match self.track_status.track_status_requests.get(request_id) {
        Some(record) => Some(record.core)
        None => None
      }
    InboundTrackStatusRecord(stream) =>
      match self.track_status.inbound_track_status.get(stream) {
        Some(record) => Some(record.core)
        None => None
      }
  }
}

///|
/// Every key in one family map, in map iteration order.
fn RequestTable::keys_in_family(
  self : RequestTable,
  family : RequestFamily,
) -> Array[RequestKey] {
  let keys : Array[RequestKey] = []
  match family {
    TrackRequestFamily =>
      for (request_id, _) in self.track_requests.requests {
        keys.push(TrackRequestRecord(request_id))
      }
    InboundSubscriptionFamily =>
      for (stream, _) in self.track_requests.inbound_subscriptions {
        keys.push(InboundSubscriptionRecord(stream))
      }
    PublishedSubscriptionFamily =>
      for (stream, _) in self.track_requests.published_subscriptions {
        keys.push(PublishedSubscriptionRecord(stream))
      }
    FetchFamily =>
      for (request_id, _) in self.fetch.fetches {
        keys.push(FetchRecord(request_id))
      }
    NamespaceRequestFamily =>
      for (request_id, _) in self.namespaces.namespace_requests {
        keys.push(NamespaceRequestRecord(request_id))
      }
    NamespaceSubscriptionFamily =>
      for (request_id, _) in self.namespaces.namespace_subscriptions {
        keys.push(NamespaceSubscriptionRecord(request_id))
      }
    InboundNamespaceSubscriptionFamily =>
      for (stream, _) in self.namespaces.inbound_namespace_subscriptions {
        keys.push(InboundNamespaceSubscriptionRecord(stream))
      }
    SubscribeTracksRequestFamily =>
      for (request_id, _) in self.subscription_tracks.subscribe_tracks_requests {
        keys.push(SubscribeTracksRequestRecord(request_id))
      }
    InboundSubscribeTracksFamily =>
      for (stream, _) in self.subscription_tracks.inbound_subscribe_tracks {
        keys.push(InboundSubscribeTracksRecord(stream))
      }
    TrackStatusRequestFamily =>
      for (request_id, _) in self.track_status.track_status_requests {
        keys.push(TrackStatusRequestRecord(request_id))
      }
    InboundTrackStatusFamily =>
      for (stream, _) in self.track_status.inbound_track_status {
        keys.push(InboundTrackStatusRecord(stream))
      }
  }
  keys
}

///|
/// The number of retained records in one family map.
fn RequestTable::record_count_in_family(
  self : RequestTable,
  family : RequestFamily,
) -> UInt64 {
  match family {
    TrackRequestFamily => self.track_requests.requests.length().to_uint64()
    InboundSubscriptionFamily =>
      self.track_requests.inbound_subscriptions.length().to_uint64()
    PublishedSubscriptionFamily =>
      self.track_requests.published_subscriptions.length().to_uint64()
    FetchFamily => self.fetch.fetches.length().to_uint64()
    NamespaceRequestFamily =>
      self.namespaces.namespace_requests.length().to_uint64()
    NamespaceSubscriptionFamily =>
      self.namespaces.namespace_subscriptions.length().to_uint64()
    InboundNamespaceSubscriptionFamily =>
      self.namespaces.inbound_namespace_subscriptions.length().to_uint64()
    SubscribeTracksRequestFamily =>
      self.subscription_tracks.subscribe_tracks_requests.length().to_uint64()
    InboundSubscribeTracksFamily =>
      self.subscription_tracks.inbound_subscribe_tracks.length().to_uint64()
    TrackStatusRequestFamily =>
      self.track_status.track_status_requests.length().to_uint64()
    InboundTrackStatusFamily =>
      self.track_status.inbound_track_status.length().to_uint64()
  }
}

///|
/// The total number of retained request records across every family.
fn RequestTable::retained_record_count(self : RequestTable) -> UInt64 {
  let mut total = 0UL
  for family in RequestFamily::all() {
    total = total + self.record_count_in_family(family)
  }
  total
}

///|
/// Whether one family still holds request work that keeps the session
/// draining. Most families are active until their core phase is terminal;
/// `TrackRequest` also counts object drain and pending local updates, and a
/// namespace subscription stays active until its peer send direction closes or
/// it is cancelled. `PublishedSubscription` is derived state and never keeps
/// the session draining on its own.
fn RequestTable::family_has_active_work(
  self : RequestTable,
  family : RequestFamily,
) -> Bool {
  match family {
    TrackRequestFamily => {
      for (_, request) in self.track_requests.requests {
        if request.has_active_work() {
          return true
        }
      }
      false
    }
    InboundSubscriptionFamily => {
      for (_, inbound) in self.track_requests.inbound_subscriptions {
        if !inbound.core.state.is_terminal() {
          return true
        }
      }
      false
    }
    PublishedSubscriptionFamily => false
    FetchFamily => {
      for (_, fetch) in self.fetch.fetches {
        if !fetch.core.state.is_terminal() {
          return true
        }
      }
      false
    }
    NamespaceRequestFamily => {
      for (_, request) in self.namespaces.namespace_requests {
        if !request.core.state.is_terminal() {
          return true
        }
      }
      false
    }
    NamespaceSubscriptionFamily => {
      for (_, request) in self.namespaces.namespace_subscriptions {
        if !request.core.lifetime.cancelled &&
          !request.core.lifetime.peer_send_closed {
          return true
        }
      }
      false
    }
    InboundNamespaceSubscriptionFamily => {
      for (_, inbound) in self.namespaces.inbound_namespace_subscriptions {
        if !inbound.core.state.is_terminal() {
          return true
        }
      }
      false
    }
    SubscribeTracksRequestFamily => {
      for (_, request) in self.subscription_tracks.subscribe_tracks_requests {
        if !request.core.state.is_terminal() {
          return true
        }
      }
      false
    }
    InboundSubscribeTracksFamily => {
      for (_, inbound) in self.subscription_tracks.inbound_subscribe_tracks {
        if !inbound.core.state.is_terminal() {
          return true
        }
      }
      false
    }
    TrackStatusRequestFamily => {
      for (_, request) in self.track_status.track_status_requests {
        if !request.core.state.is_terminal() {
          return true
        }
      }
      false
    }
    InboundTrackStatusFamily => {
      for (_, inbound) in self.track_status.inbound_track_status {
        if !inbound.core.state.is_terminal() {
          return true
        }
      }
      false
    }
  }
}

///|
/// Whether any request family still has active work.
fn RequestTable::has_active_work(self : RequestTable) -> Bool {
  for family in RequestFamily::all() {
    if self.family_has_active_work(family) {
      return true
    }
  }
  false
}

///|
/// Drop one family map entry. Callers must use `remove_request_record` so the
/// tracked response buffer is released before the entry disappears.
fn RequestTable::remove_entry(self : RequestTable, key : RequestKey) -> Unit {
  match key {
    TrackRequestRecord(request_id) =>
      self.track_requests.requests.remove(request_id)
    InboundSubscriptionRecord(stream) =>
      self.track_requests.inbound_subscriptions.remove(stream)
    PublishedSubscriptionRecord(stream) =>
      self.track_requests.published_subscriptions.remove(stream)
    FetchRecord(request_id) => self.fetch.fetches.remove(request_id)
    NamespaceRequestRecord(request_id) =>
      self.namespaces.namespace_requests.remove(request_id)
    NamespaceSubscriptionRecord(request_id) =>
      self.namespaces.namespace_subscriptions.remove(request_id)
    InboundNamespaceSubscriptionRecord(stream) =>
      self.namespaces.inbound_namespace_subscriptions.remove(stream)
    SubscribeTracksRequestRecord(request_id) =>
      self.subscription_tracks.subscribe_tracks_requests.remove(request_id)
    InboundSubscribeTracksRecord(stream) =>
      self.subscription_tracks.inbound_subscribe_tracks.remove(stream)
    TrackStatusRequestRecord(request_id) =>
      self.track_status.track_status_requests.remove(request_id)
    InboundTrackStatusRecord(stream) =>
      self.track_status.inbound_track_status.remove(stream)
  }
}

///|
/// The only individual-record deletion path for request families. It releases
/// the tracked response buffer before removing the map entry (so buffer
/// accounting cannot leak), runs the family's companion cleanup, and returns
/// the request stream the record was attached to so the session can clear the
/// stream-scoped routing companions for families that own their route.
fn RequestTable::remove_record(
  self : RequestTable,
  key : RequestKey,
  max_completed_requests : UInt64,
) -> StreamId? {
  let core = self.core(key)
  let stream = match core {
    Some(core) => {
      core.release_response_buffer()
      core.stream
    }
    None => None
  }
  match key {
    TrackRequestRecord(request_id) =>
      match self.track_requests.requests.get(request_id) {
        Some(request) => {
          match request.track_alias {
            Some(track_alias) =>
              if self.track_requests.aliases.get(track_alias) ==
                Some(request_id) {
                self.track_requests.aliases.remove(track_alias)
              }
            _ => ()
          }
          self.track_requests.largest_published_locations.remove(request_id)
          self.track_requests.pending_joining_locations.remove(request_id)
        }
        None => ()
      }
    PublishedSubscriptionRecord(stream) =>
      match self.track_requests.published_subscriptions.get(stream) {
        Some(subscription) =>
          self.remove_pending_joining_location(
            subscription.publisher_request_id,
            stream,
          )
        None => ()
      }
    FetchRecord(request_id) =>
      match self.fetch.fetches.get(request_id) {
        Some(fetch) => {
          self.fetch.evicted_fetches.push({
            request_id,
            locally_initiated: fetch.locally_initiated,
            error_code: fetch.core.lifetime.cancel_error_code.unwrap_or(1UL),
          })
          while self.fetch.evicted_fetches.length().to_uint64() >
                max_completed_requests {
            ignore(self.fetch.evicted_fetches.remove(0))
          }
        }
        None => ()
      }
    _ => ()
  }
  self.remove_entry(key)
  stream
}

///|
/// Release every tracked request response buffer before a connection-scoped
/// reset clears the family maps. The counter is reset as part of the same
/// teardown, so zeroing each queue's retained bytes keeps any stale reference
/// from subtracting from a later connection's counter.
fn RequestTable::release_all_response_buffers(self : RequestTable) -> Unit {
  for family in RequestFamily::all() {
    for key in self.keys_in_family(family) {
      match self.core(key) {
        Some(core) => core.release_response_buffer()
        None => ()
      }
    }
  }
}

///|
/// Session-facing accessors over the request table. The table owns the family
/// maps and the invariants; the session only orchestrates stream-scoped
/// companion cleanup around a removal.
fn Session::request_core(self : Session, key : RequestKey) -> RequestCore? {
  self.requests.core(key)
}

///|
fn Session::request_keys_in_family(
  self : Session,
  family : RequestFamily,
) -> Array[RequestKey] {
  self.requests.keys_in_family(family)
}

///|
fn Session::retained_request_record_count(self : Session) -> UInt64 {
  self.requests.retained_record_count()
}

///|
fn Session::has_active_request_family_work(self : Session) -> Bool {
  self.requests.has_active_work()
}

///|
fn Session::remove_request_record(self : Session, key : RequestKey) -> Unit {
  let stream = self.requests.remove_record(
    key,
    self.config.max_completed_requests,
  )
  if key.family().meta().owns_request_stream {
    match stream {
      Some(stream) => self.clear_request_stream_companions(stream)
      None => ()
    }
  }
}

///|
fn Session::release_all_request_response_buffers(self : Session) -> Unit {
  self.requests.release_all_response_buffers()
}
