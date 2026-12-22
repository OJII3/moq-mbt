///|
struct RelayServer {
  listener : @transport.Server
  mut closed : Bool
  mut next_connection_id : Int64
  mut next_link_id : Int64
  mut next_target_id : Int64
  connections : Map[Int64, RelayConnection]
  tracks : Map[String, HubTrack]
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
  registrations : Map[String, LocalTrackRegistration]
  publishers : Map[@session.RequestId, PublisherRef]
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
  mut properties : Bytes
  mut publishers : Array[PublisherSource]
  mut links : Array[SubscriberLink]
  cache : TrackCache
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
  mut refcount : Int32
}

///|
priv struct PendingDone {
  code : UInt64
  reason : Bytes
}

///|
priv struct SubscriberLink {
  id : Int64
  connection_id : Int64
  subscription_stream : @session.StreamId
  track_key : String
  track_alias : @session.TrackAlias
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
