///|
priv struct TrackRequestsState {
  requests : Map[RequestId, ClientRequest]
  inbound_subscriptions : Map[StreamId, InboundSubscription]
  published_subscriptions : Map[StreamId, PublishedSubscription]
  aliases : Map[TrackAlias, RequestId]
  largest_published_locations : Map[RequestId, (UInt64, UInt64)]
  pending_joining_locations : Map[RequestId, Array[StreamId]]
  mut next_track_alias : UInt64
}

///|
fn TrackRequestsState::new() -> TrackRequestsState {
  {
    requests: {},
    inbound_subscriptions: {},
    published_subscriptions: {},
    aliases: {},
    largest_published_locations: {},
    pending_joining_locations: {},
    next_track_alias: 1UL,
  }
}

///|
fn TrackRequestsState::clear(self : TrackRequestsState) -> Unit {
  self.requests.clear()
  self.inbound_subscriptions.clear()
  self.published_subscriptions.clear()
  self.aliases.clear()
  self.largest_published_locations.clear()
  self.pending_joining_locations.clear()
}

///|
priv struct EvictedFetchTombstone {
  request_id : RequestId
  locally_initiated : Bool
  error_code : UInt64
}

///|
priv struct FetchState {
  fetches : Map[RequestId, ClientFetch]
  inbound_fetch_streams : Map[StreamId, InboundFetchDataStream]
  inbound_fetch_request_ids : Map[RequestId, StreamId]
  outgoing_fetch_streams : Map[StreamId, OutgoingFetchDataStream]
  evicted_fetches : Array[EvictedFetchTombstone]
}

///|
fn FetchState::new() -> FetchState {
  {
    fetches: {},
    inbound_fetch_streams: {},
    inbound_fetch_request_ids: {},
    outgoing_fetch_streams: {},
    evicted_fetches: [],
  }
}

///|
fn FetchState::clear(self : FetchState) -> Unit {
  self.fetches.clear()
  self.inbound_fetch_streams.clear()
  self.inbound_fetch_request_ids.clear()
  self.outgoing_fetch_streams.clear()
  self.evicted_fetches.clear()
}

///|
priv struct NamespaceState {
  namespace_requests : Map[RequestId, NamespaceRequest]
  namespace_subscriptions : Map[RequestId, NamespaceSubscription]
  inbound_namespace_subscriptions : Map[StreamId, InboundNamespaceSubscription]
  application_namespaces : Array[@protocol.TrackNamespace]
}

///|
fn NamespaceState::new() -> NamespaceState {
  {
    namespace_requests: {},
    namespace_subscriptions: {},
    inbound_namespace_subscriptions: {},
    application_namespaces: [],
  }
}

///|
fn NamespaceState::clear(self : NamespaceState) -> Unit {
  self.namespace_requests.clear()
  self.namespace_subscriptions.clear()
  self.inbound_namespace_subscriptions.clear()
  self.application_namespaces.clear()
}

///|
priv struct SubscriptionTracksState {
  subscribe_tracks_requests : Map[RequestId, SubscribeTracksRequest]
  inbound_subscribe_tracks : Map[StreamId, InboundSubscribeTracks]
}

///|
fn SubscriptionTracksState::new() -> SubscriptionTracksState {
  { subscribe_tracks_requests: {}, inbound_subscribe_tracks: {}, }
}

///|
fn SubscriptionTracksState::clear(self : SubscriptionTracksState) -> Unit {
  self.subscribe_tracks_requests.clear()
  self.inbound_subscribe_tracks.clear()
}

///|
priv struct TrackStatusState {
  track_status_requests : Map[RequestId, TrackStatusRequest]
  inbound_track_status : Map[StreamId, InboundTrackStatus]
}

///|
fn TrackStatusState::new() -> TrackStatusState {
  { track_status_requests: {}, inbound_track_status: {}, }
}

///|
fn TrackStatusState::clear(self : TrackStatusState) -> Unit {
  self.track_status_requests.clear()
  self.inbound_track_status.clear()
}

///|
/// Owns the eleven request-family maps grouped by protocol area and the shared
/// record bookkeeping. Every record exposes a `RequestCore`, so admission,
/// retention, and response-buffer release are handled here instead of by the
/// session touching each family map.
priv struct RequestTable {
  track_requests : TrackRequestsState
  fetch : FetchState
  namespaces : NamespaceState
  subscription_tracks : SubscriptionTracksState
  track_status : TrackStatusState
}

///|
fn RequestTable::new() -> RequestTable {
  {
    track_requests: TrackRequestsState::new(),
    fetch: FetchState::new(),
    namespaces: NamespaceState::new(),
    subscription_tracks: SubscriptionTracksState::new(),
    track_status: TrackStatusState::new(),
  }
}

///|
fn RequestTable::clear(self : RequestTable) -> Unit {
  self.track_requests.clear()
  self.fetch.clear()
  self.namespaces.clear()
  self.subscription_tracks.clear()
  self.track_status.clear()
}

///|
/// Read accessors for the family maps. Family-specific code still owns the
/// writes and iteration, but lookups go through the table so the map layout
/// stays a detail of this file.
fn RequestTable::track_request(
  self : RequestTable,
  request_id : RequestId,
) -> ClientRequest? {
  self.track_requests.requests.get(request_id)
}

///|
fn RequestTable::published_subscription(
  self : RequestTable,
  stream : StreamId,
) -> PublishedSubscription? {
  self.track_requests.published_subscriptions.get(stream)
}

///|
fn RequestTable::inbound_subscription(
  self : RequestTable,
  stream : StreamId,
) -> InboundSubscription? {
  self.track_requests.inbound_subscriptions.get(stream)
}

///|
fn RequestTable::track_alias_request(
  self : RequestTable,
  track_alias : TrackAlias,
) -> RequestId? {
  self.track_requests.aliases.get(track_alias)
}

///|
fn RequestTable::largest_published_location(
  self : RequestTable,
  request_id : RequestId,
) -> (UInt64, UInt64)? {
  self.track_requests.largest_published_locations.get(request_id)
}

///|
fn RequestTable::fetch_record(
  self : RequestTable,
  request_id : RequestId,
) -> ClientFetch? {
  self.fetch.fetches.get(request_id)
}

///|
fn RequestTable::inbound_fetch_stream(
  self : RequestTable,
  stream : StreamId,
) -> InboundFetchDataStream? {
  self.fetch.inbound_fetch_streams.get(stream)
}

///|
fn RequestTable::outgoing_fetch_stream(
  self : RequestTable,
  stream : StreamId,
) -> OutgoingFetchDataStream? {
  self.fetch.outgoing_fetch_streams.get(stream)
}

///|
fn RequestTable::inbound_fetch_request_stream(
  self : RequestTable,
  request_id : RequestId,
) -> StreamId? {
  self.fetch.inbound_fetch_request_ids.get(request_id)
}

///|
fn RequestTable::namespace_request(
  self : RequestTable,
  request_id : RequestId,
) -> NamespaceRequest? {
  self.namespaces.namespace_requests.get(request_id)
}

///|
fn RequestTable::namespace_subscription(
  self : RequestTable,
  request_id : RequestId,
) -> NamespaceSubscription? {
  self.namespaces.namespace_subscriptions.get(request_id)
}

///|
fn RequestTable::inbound_namespace_subscription(
  self : RequestTable,
  stream : StreamId,
) -> InboundNamespaceSubscription? {
  self.namespaces.inbound_namespace_subscriptions.get(stream)
}

///|
fn RequestTable::subscribe_tracks_request(
  self : RequestTable,
  request_id : RequestId,
) -> SubscribeTracksRequest? {
  self.subscription_tracks.subscribe_tracks_requests.get(request_id)
}

///|
fn RequestTable::inbound_subscribe_tracks(
  self : RequestTable,
  stream : StreamId,
) -> InboundSubscribeTracks? {
  self.subscription_tracks.inbound_subscribe_tracks.get(stream)
}

///|
fn RequestTable::track_status_request(
  self : RequestTable,
  request_id : RequestId,
) -> TrackStatusRequest? {
  self.track_status.track_status_requests.get(request_id)
}

///|
fn RequestTable::inbound_track_status(
  self : RequestTable,
  stream : StreamId,
) -> InboundTrackStatus? {
  self.track_status.inbound_track_status.get(stream)
}

///|
/// Record the largest published location for a publisher, advancing the pending
/// joining subscriptions attached to it. Family-local helper on the track
/// request group.
fn RequestTable::add_pending_joining_location(
  self : RequestTable,
  publisher_request_id : RequestId,
  stream : StreamId,
) -> Unit {
  match
    self.track_requests.pending_joining_locations.get(publisher_request_id) {
    Some(streams) => if !streams.contains(stream) { streams.push(stream) }
    None =>
      self.track_requests.pending_joining_locations[publisher_request_id] = [
        stream,
      ]
  }
}

///|
fn RequestTable::remove_pending_joining_location(
  self : RequestTable,
  publisher_request_id : RequestId,
  stream : StreamId,
) -> Unit {
  match
    self.track_requests.pending_joining_locations.get(publisher_request_id) {
    Some(streams) =>
      match streams.search(stream) {
        Some(index) => {
          ignore(streams.remove(index))
          if streams.is_empty() {
            self.track_requests.pending_joining_locations.remove(
              publisher_request_id,
            )
          }
        }
        None => ()
      }
    None => ()
  }
}

///|
fn RequestTable::find_evicted_fetch(
  self : RequestTable,
  request_id : RequestId,
) -> EvictedFetchTombstone? {
  for tombstone in self.fetch.evicted_fetches {
    if tombstone.request_id == request_id {
      return Some(tombstone)
    }
  }
  None
}
