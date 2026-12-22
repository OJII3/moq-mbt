///|
/// Limits enforced by one relay server. Cache byte/object limits apply per
/// track; `max_rendezvous_timeout_ms` is in milliseconds.
#derive(Debug, Eq)
pub(all) struct RelayConfig {
  max_cache_bytes_per_track : UInt64
  max_cached_objects_per_track : UInt64
  max_tracks : UInt64
  max_pending_subscriptions : UInt64
  max_rendezvous_timeout_ms : UInt64
}

///|
/// Default relay limits: 64 MiB / 65536 Objects per track cache, 1024 tracks,
/// 256 pending rendezvous subscriptions, and a 60 second rendezvous cap.
pub fn RelayConfig::default() -> RelayConfig {
  {
    max_cache_bytes_per_track: 64UL * 1024UL * 1024UL,
    max_cached_objects_per_track: 65536UL,
    max_tracks: 1024UL,
    max_pending_subscriptions: 256UL,
    max_rendezvous_timeout_ms: 60000UL,
  }
}

///|
struct RelayServer {
  listener : @transport.Server
  config : RelayConfig
  mut closed : Bool
  mut next_connection_id : Int64
  mut next_link_id : Int64
  mut next_target_id : Int64
  connections : Map[Int64, RelayConnection]
  tracks : Map[String, HubTrack]
  namespaces : Map[String, HubNamespace]
  mut pending_subscriptions : Array[PendingSubscription]
  cleanup_queue : Array[Int64]
  mut retry_deadline_ms : UInt64?
}

///|
priv struct RelayConnection {
  id : Int64
  connection : @transport.Connection
  driver : @transport.QuicSessionDriver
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
}

///|
priv struct HubTrack {
  track : @protocol.TrackName
  mut properties : Bytes
  mut publishers : Array[PublisherSource]
  mut links : Array[SubscriberLink]
  cache : TrackCache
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
