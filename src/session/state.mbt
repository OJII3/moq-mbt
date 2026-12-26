///|
priv struct ControlState {
  mut outbound_control_stream : StreamId?
  mut peer_control_stream : StreamId?
  control_buffer : ByteQueue
  mut control_goaway_sent : Bool
  mut control_goaway_received : Bool
  mut peer_goaway_boundary : UInt64?
  mut control_goaway_deadline : UInt64?
}

///|
fn ControlState::new() -> ControlState {
  {
    outbound_control_stream: None,
    peer_control_stream: None,
    control_buffer: ByteQueue::new(),
    control_goaway_sent: false,
    control_goaway_received: false,
    peer_goaway_boundary: None,
    control_goaway_deadline: None,
  }
}

///|
fn ControlState::clear(self : ControlState) -> Unit {
  self.control_goaway_deadline = None
  self.control_buffer.clear()
}

///|
priv struct RequestRoutingState {
  request_stream_routes : Map[StreamId, RequestStreamOwner]
  closed_request_stream_routes : Array[StreamId]
  discarded_request_stream_routes : Array[StreamId]
  inbound_buffers : Map[StreamId, ByteQueue]
  peer_request_ids : Map[RequestId, StreamId]
  peer_update_ids : Map[RequestId, StreamId]
  peer_update_id_history : Array[RequestId]
  request_goaway_streams : Map[StreamId, Bool]
  request_goaway_deadlines : Map[StreamId, UInt64]
}

///|
fn RequestRoutingState::new() -> RequestRoutingState {
  {
    request_stream_routes: {},
    closed_request_stream_routes: [],
    discarded_request_stream_routes: [],
    inbound_buffers: {},
    peer_request_ids: {},
    peer_update_ids: {},
    peer_update_id_history: [],
    request_goaway_streams: {},
    request_goaway_deadlines: {},
  }
}

///|
fn RequestRoutingState::clear(self : RequestRoutingState) -> Unit {
  self.request_stream_routes.clear()
  self.closed_request_stream_routes.clear()
  self.discarded_request_stream_routes.clear()
  self.inbound_buffers.clear()
  self.peer_request_ids.clear()
  self.peer_update_ids.clear()
  self.peer_update_id_history.clear()
  self.request_goaway_streams.clear()
  self.request_goaway_deadlines.clear()
}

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
fn TrackRequestsState::has_active_work(self : TrackRequestsState) -> Bool {
  for (_, request) in self.requests {
    if request.has_active_work() {
      return true
    }
  }
  for (_, inbound) in self.inbound_subscriptions {
    if !inbound.state.is_terminal() {
      return true
    }
  }
  false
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
fn FetchState::has_active_work(self : FetchState) -> Bool {
  for (_, fetch) in self.fetches {
    if !fetch.state.is_terminal() {
      return true
    }
  }
  false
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
fn NamespaceState::has_active_work(self : NamespaceState) -> Bool {
  for (_, request) in self.namespace_requests {
    if !request.state.is_terminal() {
      return true
    }
  }
  for (_, request) in self.namespace_subscriptions {
    if !request.lifetime.cancelled && !request.lifetime.peer_send_closed {
      return true
    }
  }
  for (_, inbound) in self.inbound_namespace_subscriptions {
    if !inbound.state.is_terminal() {
      return true
    }
  }
  false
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
fn SubscriptionTracksState::has_active_work(
  self : SubscriptionTracksState,
) -> Bool {
  for (_, request) in self.subscribe_tracks_requests {
    if !request.state.is_terminal() {
      return true
    }
  }
  for (_, inbound) in self.inbound_subscribe_tracks {
    if !inbound.state.is_terminal() {
      return true
    }
  }
  false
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
fn TrackStatusState::has_active_work(self : TrackStatusState) -> Bool {
  for (_, request) in self.track_status_requests {
    if !request.state.is_terminal() {
      return true
    }
  }
  for (_, inbound) in self.inbound_track_status {
    if !inbound.state.is_terminal() {
      return true
    }
  }
  false
}

///|
priv struct ObjectStreamsState {
  incoming_object_streams : Map[StreamId, IncomingObjectStream]
  ignored_object_streams : Map[StreamId, IgnoredObjectStream]
  pending_object_streams : Map[ObjectStreamToken, PendingObjectStream]
  outgoing_object_streams : Map[StreamId, OutgoingObjectStream]
  group_streams : Map[ObjectStreamToken, StreamId]
  mut next_object_token : UInt64
  mut next_datagram_token : UInt64
  mut timed_outgoing_streams : Int32
}

///|
fn ObjectStreamsState::new() -> ObjectStreamsState {
  {
    incoming_object_streams: {},
    ignored_object_streams: {},
    pending_object_streams: {},
    outgoing_object_streams: {},
    group_streams: {},
    next_object_token: 0UL,
    next_datagram_token: 0UL,
    timed_outgoing_streams: 0,
  }
}

///|
fn ObjectStreamsState::clear(self : ObjectStreamsState) -> Unit {
  self.incoming_object_streams.clear()
  self.ignored_object_streams.clear()
  self.pending_object_streams.clear()
  self.outgoing_object_streams.clear()
  self.group_streams.clear()
  self.timed_outgoing_streams = 0
}
