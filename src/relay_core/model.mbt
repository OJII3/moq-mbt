///|
/// Limits enforced by one relay server. Cache byte/object limits apply per
/// track; `max_buffered_bytes_per_destination` caps frames buffered in the
/// relay core for one outgoing target or relayed upstream FETCH job.
/// `max_connections`, `max_namespaces`, and `max_upstream_fetch_jobs` bound
/// aggregate relay state; `max_request_wait_ms` caps how long a relayed
/// upstream FETCH job or an outgoing PUBLISH waits for progress before timing
/// out (0 disables the wait deadline). Timeouts are in milliseconds.
#derive(Debug, Eq)
pub(all) struct RelayConfig {
  max_cache_bytes_per_track : UInt64
  max_cached_objects_per_track : UInt64
  max_tracks : UInt64
  max_pending_subscriptions : UInt64
  max_rendezvous_timeout_ms : UInt64
  max_buffered_bytes_per_destination : UInt64
  max_connections : UInt64
  max_namespaces : UInt64
  max_upstream_fetch_jobs : UInt64
  max_request_wait_ms : UInt64
}

///|
/// Default relay limits: 64 MiB / 65536 Objects per track cache, 1024 tracks,
/// 256 pending rendezvous subscriptions, a 60 second rendezvous cap, and
/// 16 MiB buffered per outgoing target or relayed upstream FETCH job, with up
/// to 1024 connections, 1024 namespaces, 256 active relayed upstream FETCH
/// jobs, and a 60 second wait deadline for relayed requests.
pub fn RelayConfig::default() -> RelayConfig {
  {
    max_cache_bytes_per_track: 64UL * 1024UL * 1024UL,
    max_cached_objects_per_track: 65536UL,
    max_tracks: 1024UL,
    max_pending_subscriptions: 256UL,
    max_rendezvous_timeout_ms: 60000UL,
    max_buffered_bytes_per_destination: 16UL * 1024UL * 1024UL,
    max_connections: 1024UL,
    max_namespaces: 1024UL,
    max_upstream_fetch_jobs: 256UL,
    max_request_wait_ms: 60000UL,
  }
}

///|
struct RelayCore {
  config : RelayConfig
  mut closed : Bool
  mut now_ms : UInt64
  mut next_connection_id : Int64
  mut next_link_id : Int64
  mut next_target_id : Int64
  mut next_upstream_fetch_id : Int64
  mut next_track_seq : UInt64
  connections : Map[Int64, RelayConnection]
  tracks : Map[String, HubTrack]
  namespaces : Map[String, HubNamespace]
  upstream_fetches : Map[Int64, UpstreamFetchJob]
  mut pending_subscriptions : Array[PendingSubscription]
  cleanup_queue : Array[Int64]
  mut retry_deadline_ms : UInt64?
}

///|
/// Transport-facing callbacks for one relay connection. The relay core owns
/// the clock and calls `set_time` before invoking any callback that may observe
/// time (`receive`, `tick`, and connection operations), so the adapter must
/// apply the delivered time to its driver before that callback runs.
struct RelayConnectionPort {
  operations : @driver.SessionOperations
  failed : () -> Bool
  receive : (@session.SessionEvent) -> Unit
  set_time : (UInt64) -> Unit
  tick : () -> Unit
  next_deadline_ms : () -> UInt64?
  take_notices : () -> Array[@session.SessionNotice]
  take_opened_streams : () -> Array[(@session.StreamPurpose, @session.StreamId)]
  close : () -> Unit
}

///|
/// Build a transport-facing connection port from driver callbacks.
pub fn RelayConnectionPort::new(
  operations~ : @driver.SessionOperations,
  failed~ : () -> Bool,
  receive~ : (@session.SessionEvent) -> Unit,
  set_time~ : (UInt64) -> Unit,
  tick~ : () -> Unit,
  next_deadline_ms~ : () -> UInt64?,
  take_notices~ : () -> Array[@session.SessionNotice],
  take_opened_streams~ : () -> Array[
    (@session.StreamPurpose, @session.StreamId),
  ],
  close~ : () -> Unit,
) -> RelayConnectionPort {
  {
    operations,
    failed,
    receive,
    set_time,
    tick,
    next_deadline_ms,
    take_notices,
    take_opened_streams,
    close,
  }
}

///|
priv struct RelayConnection {
  id : Int64
  port : RelayConnectionPort
  operations : @driver.SessionOperations
  mut closing : Bool
  mut started : Bool
  registrations : Map[Int64, LocalTrackRegistration]
  publishers : Map[@session.RequestId, PublisherRef]
  namespace_publishers : Map[@session.RequestId, String]
  subscribe_tracks : Map[@session.RequestId, SubscribeTracksRegistration]
  outgoing_publishes : Map[@session.RequestId, OutgoingPublish]
  links_by_stream : Map[@session.StreamId, SubscriberLink]
  links_by_id : Map[Int64, SubscriberLink]
  targets : Map[Int64, OutgoingTarget]
  targets_by_stream : Map[@session.StreamId, OutgoingTarget]
  targets_by_token : Map[@session.ObjectStreamToken, OutgoingTarget]
  upstream_streams : Map[@session.StreamId, UpstreamFanout]
  fill_request_links : Map[@session.RequestId, Int64]
  fill_stream_refs : Map[@session.StreamId, FillStreamRef]
  upstream_fetch_jobs : Map[@session.RequestId, Int64]
  downstream_fetch_jobs : Map[@session.RequestId, Int64]
}

///|
fn RelayConnection::failed(self : RelayConnection) -> Bool {
  (self.port.failed)()
}

///|
priv struct HubTrack {
  track : @protocol.TrackName
  mut creation_seq : UInt64
  mut properties : Bytes
  mut parameters : Array[@protocol.MessageParameter]
  mut publishers : Array[PublisherSource]
  mut links : Array[SubscriberLink]
  cache : TrackCache
}

///|
/// Replace the publisher metadata when a track has no publishers left and
/// clear objects retained under the previous publisher incarnation.
fn HubTrack::set_published_metadata(
  self : HubTrack,
  properties : Bytes,
  parameters : Array[@protocol.MessageParameter],
) -> Unit {
  self.properties = properties
  self.parameters = parameters
  self.cache.clear()
}

///|
/// Whether a parameter is in the Draft 22 PUBLISH parameter scope.
fn publish_scope_parameter(kind : UInt64) -> Bool {
  kind == 0x02UL ||
  kind == 0x03UL ||
  kind == 0x06UL ||
  kind == 0x08UL ||
  kind == 0x09UL ||
  kind == 0x10UL ||
  kind == 0x20UL ||
  kind == 0x21UL ||
  kind == 0x22UL
}

///|
/// Keep only PUBLISH-scope parameters while preserving their order.
fn publish_scope_parameters(
  parameters : Array[@protocol.MessageParameter],
) -> Array[@protocol.MessageParameter] {
  let result : Array[@protocol.MessageParameter] = []
  for parameter in parameters {
    if publish_scope_parameter(parameter.kind) {
      result.push(parameter)
    }
  }
  result
}

///|
/// Keep only PUBLISH-scope parameters forwarded from SUBSCRIBE_TRACKS,
/// preserving their order. AUTHORIZATION_TOKEN (0x03) is hop-by-hop and must
/// not be copied into the resulting PUBLISH.
fn subscribe_tracks_publish_parameters(
  parameters : Array[@protocol.MessageParameter],
) -> Array[@protocol.MessageParameter] {
  let result : Array[@protocol.MessageParameter] = []
  for parameter in parameters {
    if parameter.kind != 0x03UL && publish_scope_parameter(parameter.kind) {
      result.push(parameter)
    }
  }
  result
}

///|
priv struct HubNamespace {
  track_namespace : @protocol.TrackNamespace
  mut publishers : Array[PublisherSource]
}

///|
fn HubNamespace::add_publisher(
  self : HubNamespace,
  connection_id : Int64,
  request_id : @session.RequestId,
) -> Unit {
  for source in self.publishers {
    if source.connection_id == connection_id && source.request_id == request_id {
      return
    }
  }
  self.publishers.push({ connection_id, request_id, })
}

///|
fn HubNamespace::remove_publisher(
  self : HubNamespace,
  connection_id : Int64,
  request_id : @session.RequestId,
) -> Bool {
  let kept : Array[PublisherSource] = []
  let mut removed = false
  for source in self.publishers {
    if source.connection_id == connection_id && source.request_id == request_id {
      removed = true
    } else {
      kept.push(source)
    }
  }
  if removed {
    self.publishers = kept
  }
  removed
}

///|
priv struct SubscribeTracksRegistration {
  request_id : @session.RequestId
  stream : @session.StreamId
  mut prefix : @protocol.TrackNamespace
  parameters : Array[@protocol.MessageParameter]
  include_properties : Bool
  skipped : Map[String, Bool]
}

///|
priv struct OutgoingPublish {
  track_key : String
  track : @protocol.TrackName
  track_alias : @session.TrackAlias
  subscribe_tracks_request_id : @session.RequestId
  mut request_stream : @session.StreamId?
  mut accepted : Bool
  mut link_created : Bool
  mut link_id : Int64?
  mut deadline_ms : UInt64?
}

///|
fn outgoing_publish_map_has_track(
  publishes : Map[@session.RequestId, OutgoingPublish],
  track_key : String,
) -> Bool {
  for (_, state) in publishes {
    if state.track_key == track_key {
      return true
    }
  }
  false
}

///|
priv struct PublisherSource {
  connection_id : Int64
  request_id : @session.RequestId
}

///|
priv struct PublisherRef {
  track_key : String
}

///|
priv struct LocalTrackRegistration {
  request_id : @session.RequestId
  track_alias : @session.TrackAlias
}

///|
priv struct PendingDone {
  code : UInt64
  reason : Bytes
}

///|
priv enum SubscriberLinkKind {
  RegisteredSubscription
  OutgoingPublishSubscription(@session.RequestId)
}

///|
priv struct SubscriberLink {
  id : Int64
  connection_id : Int64
  subscription_stream : @session.StreamId
  track_key : String
  track_alias : @session.TrackAlias
  kind : SubscriberLinkKind
  mut stopping : Bool
  mut retry_on_timer : Bool
  mut active : Bool
  mut done_sent : Bool
  active_targets : Map[Int64, Bool]
  mut fill_pending : Int32
  mut pending_done : PendingDone?
}

///|
priv struct OutgoingTarget {
  id : Int64
  connection_id : Int64
  link : SubscriberLink
  mut token : @session.ObjectStreamToken?
  mut stream : @session.StreamId?
  mut dead : Bool
  mut retired : Bool
  mut finish_requested : Bool
  mut finish_sent : Bool
  mut buffered : Array[@protocol.SubgroupFrame]
  mut buffered_bytes : UInt64
}

///|
priv struct UpstreamFanout {
  subgroup_id : UInt64
  targets : Array[OutgoingTarget]
}

///|
priv struct PendingSubscription {
  connection_id : Int64
  token : @session.InboundRequest
  track : @protocol.TrackName
  track_key : String
  deadline_ms : UInt64
  fill_descending : Bool
}

///|
priv struct FillStreamRef {
  link_id : Int64
  request_id : @session.RequestId
}

///|
/// A standalone FETCH relayed from one downstream connection to one publisher
/// connection. The job buffers upstream data frames until the downstream
/// FETCH has been accepted and its FETCH_DATA stream is open.
priv struct UpstreamFetchJob {
  id : Int64
  track_key : String
  publisher_connection_id : Int64
  publisher_request_id : @session.RequestId
  upstream_request_id : @session.RequestId
  downstream_connection_id : Int64
  downstream_request_id : @session.RequestId
  downstream_token : @session.InboundRequest
  downstream_start : @protocol.FetchLocation
  downstream_end : @protocol.FetchLocation
  downstream_parameters : Array[@protocol.MessageParameter]
  mut downstream_accepted : Bool
  mut downstream_stream_open : Bool
  mut finish_requested : Bool
  mut finished : Bool
  mut closed : Bool
  mut deadline_ms : UInt64?
  buffered : Array[UpstreamFetchFrame]
  mut buffered_bytes : UInt64
}

///|
priv enum UpstreamFetchFrame {
  UpstreamFetchObject(@protocol.FetchObject)
  UpstreamFetchRangeEnd(@protocol.FetchRangeEnd)
}
