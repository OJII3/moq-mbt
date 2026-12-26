///|
/// How a link whose opened Object stream cannot keep up with a slow subscriber
/// is handled when its queued frame bytes exceed `max_link_queued_bytes`.
/// `DropFrames` discards new frames and counts them in `RelayStats`, keeping
/// the connection and link alive. `AbortTarget` retires the outgoing target
/// stream instead. The policy applies only to the send queue of an opened
/// Object stream; buffers held before the stream opens (and relayed upstream
/// FETCH job buffers) always retire or abort the target/job on overflow,
/// regardless of this setting.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum RelayLinkOverflowPolicy {
  DropFrames
  AbortTarget
}

///|
/// Limits and component configuration for one relay server. Cache byte/object
/// limits apply per track; `max_cache_bytes_total` bounds all track caches.
/// `max_buffered_bytes_per_destination` caps frames buffered for one outgoing
/// target or relayed upstream FETCH job, `max_buffered_bytes_total` bounds all
/// relay-owned buffers, `max_buffered_bytes_per_connection` bounds the relay
/// send buffers held for one connection (opened target queues, pending-open
/// target buffers, and relayed upstream FETCH job buffers whose downstream
/// connection it is), and `max_link_queued_bytes` bounds one opened target's
/// send queue before `link_overflow_policy` applies. A zero per-connection
/// budget allows no relay send buffering on that connection.
/// `max_fetch_response_bytes` bounds the peer-FETCH response emissions
/// (standalone FETCH and fill fetch, per connection) queued while the driver is
/// backpressured; a standalone FETCH whose response would exceed it is rejected
/// with `EXCESSIVE_LOAD`, and a fill response is finished early. Zero allows no
/// queued FETCH response data. `max_connections`, `max_namespaces`, and
/// `max_upstream_fetch_jobs` bound aggregate relay state; `max_request_wait_ms`
/// caps how long a relayed upstream FETCH job or an outgoing PUBLISH waits for
/// progress before timing out (0 disables the wait deadline). Timeouts are in
/// milliseconds.
///
/// `session_config`, `driver_config`, and `transport_config` are passed to
/// every connection created by the adapter; the relay's per-connection receive
/// budget is `session_config.max_session_buffered_bytes`. `goaway_timeout_ms`
/// is both the timeout advertised in a relay-sent GOAWAY and the core drain
/// deadline (0 advertises no timeout and relies on session drain only).
/// `publish_done_retry_ms` is the initial retry delay for a PUBLISH_DONE that
/// is temporarily rejected with `ObjectStreamsStillOpen`, doubling up to
/// `publish_done_retry_max_ms`. `max_filter_ranges` is advertised in SETUP.
#derive(Debug, Eq)
pub(all) struct RelayConfig {
  max_cache_bytes_per_track : UInt64
  max_cached_objects_per_track : UInt64
  max_cache_bytes_total : UInt64
  max_tracks : UInt64
  max_pending_subscriptions : UInt64
  max_rendezvous_timeout_ms : UInt64
  max_buffered_bytes_per_destination : UInt64
  max_buffered_bytes_total : UInt64
  max_buffered_bytes_per_connection : UInt64
  max_fetch_response_bytes : UInt64
  max_link_queued_bytes : UInt64
  link_overflow_policy : RelayLinkOverflowPolicy
  max_connections : UInt64
  max_namespaces : UInt64
  max_upstream_fetch_jobs : UInt64
  max_request_wait_ms : UInt64
  max_filter_ranges : UInt64
  goaway_timeout_ms : UInt64
  publish_done_retry_ms : UInt64
  publish_done_retry_max_ms : UInt64
  session_config : @session.SessionConfig
  driver_config : @driver.SessionDriverConfig
  transport_config : @transport.TransportConfig
}

///|
/// Default relay limits: 64 MiB / 65536 Objects per track cache and 256 MiB
/// across all track caches, 1024 tracks, 256 pending rendezvous subscriptions,
/// a 60 second rendezvous cap, 16 MiB buffered per outgoing target or relayed
/// upstream FETCH job, 256 MiB across the relay, 64 MiB per connection, and
/// 64 MiB of queued peer-FETCH response data per connection, a 4 MiB per-link
/// send queue with `DropFrames` overflow handling, up to 1024 connections, 1024
/// namespaces, 256 active relayed upstream FETCH jobs, a 60 second wait
/// deadline for relayed requests, 64 filter ranges, a 5 second GOAWAY drain
/// timeout, and a 10 ms to 1 s exponential PUBLISH_DONE retry delay. Component
/// configs default to `SessionConfig::default`, `SessionDriverConfig::default`,
/// and `TransportConfig::default`.
pub fn RelayConfig::default() -> RelayConfig {
  {
    max_cache_bytes_per_track: 64UL * 1024UL * 1024UL,
    max_cached_objects_per_track: 65536UL,
    max_cache_bytes_total: 256UL * 1024UL * 1024UL,
    max_tracks: 1024UL,
    max_pending_subscriptions: 256UL,
    max_rendezvous_timeout_ms: 60000UL,
    max_buffered_bytes_per_destination: 16UL * 1024UL * 1024UL,
    max_buffered_bytes_total: 256UL * 1024UL * 1024UL,
    max_buffered_bytes_per_connection: 64UL * 1024UL * 1024UL,
    max_fetch_response_bytes: 64UL * 1024UL * 1024UL,
    max_link_queued_bytes: 4UL * 1024UL * 1024UL,
    link_overflow_policy: DropFrames,
    max_connections: 1024UL,
    max_namespaces: 1024UL,
    max_upstream_fetch_jobs: 256UL,
    max_request_wait_ms: 60000UL,
    max_filter_ranges: 64UL,
    goaway_timeout_ms: 5000UL,
    publish_done_retry_ms: 10UL,
    publish_done_retry_max_ms: 1000UL,
    session_config: @session.SessionConfig::default(),
    driver_config: @driver.SessionDriverConfig::default(),
    transport_config: @transport.TransportConfig::default(),
  }
}

///|
/// Observable relay counters. `unexpected_session_errors` counts session
/// operation failures that are not stale link/request errors, while
/// `stale_session_errors` counts expected errors such as an operation on an
/// ended link. `driver_failures` counts failed connection drivers.
/// `dropped_frames` counts frames the relay intentionally discarded for a slow
/// subscriber (only `DropFrames` discards frames), and `dropped_datagrams`
/// counts discarded Object Datagrams. `link_overflows` counts every attempt to
/// queue a frame on an outgoing target past a relay buffer or queue limit:
/// the per-destination target budget, the per-connection send-buffer budget,
/// or the aggregate relay send-buffer budget, for both pending-open buffers and
/// opened link send queues, regardless of `link_overflow_policy`.
/// `cache_rejected_objects` counts Objects that were not retained by the cache
/// because of the cache budget while still advancing the Largest Published
/// Location.
#derive(Debug, Eq)
pub(all) struct RelayStats {
  unexpected_session_errors : UInt64
  stale_session_errors : UInt64
  driver_failures : UInt64
  dropped_frames : UInt64
  dropped_datagrams : UInt64
  link_overflows : UInt64
  cache_rejected_objects : UInt64
  cache_bytes : UInt64
  buffered_bytes : UInt64
}

///|
/// A failure the relay could not resolve as an expected stale operation. The
/// adapter can drain these with `RelayCore::take_failures` and report or log
/// them; counters are also available from `RelayCore::stats`.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum RelayFailure {
  UnexpectedSessionError(Int64, @session.SessionError)
  DriverFailed(Int64)
  /// An Object Datagram was dropped for a subscriber. The first ID is the
  /// publisher connection and the second is the subscriber connection.
  DroppedDatagram(Int64, Int64, @session.SessionError)
}

///|
struct RelayCore {
  config : RelayConfig
  mut closed : Bool
  mut draining : Bool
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
  retry_links : Map[Int64, Int64]
  mut cache_bytes : UInt64
  mut buffered_bytes : UInt64
  mut unexpected_session_errors : UInt64
  mut stale_session_errors : UInt64
  mut driver_failures : UInt64
  mut dropped_frames : UInt64
  mut dropped_datagrams : UInt64
  mut link_overflows : UInt64
  mut cache_rejected_objects : UInt64
  mut failures : Array[RelayFailure]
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
/// Callback surface a relay connection driver exposes to `RelayConnectionPort`.
/// `SessionDriver` and `QuicSessionPump` implement this trait, so adapters can
/// build a port from one typed handle (`RelayConnectionPort::from_driver`)
/// instead of wiring nine labeled closures by hand.
pub(open) trait RelayConnectionDriver {
  /// Session operations owned by the driver.
  fn operations(Self) -> @driver.SessionOperations
  /// Whether the driver entered its terminal failure state.
  fn failed(Self) -> Bool
  /// Deliver one session event to the driver.
  fn receive(Self, @session.SessionEvent) -> Unit
  /// Set the driver's current monotonic time in milliseconds.
  fn set_time(Self, UInt64) -> Unit
  /// Advance the driver at its current time.
  fn tick(Self) -> Unit
  /// Earliest driver deadline in milliseconds, if any.
  fn next_deadline_ms(Self) -> UInt64?
  /// Drain queued session notices.
  fn take_notices(Self) -> Array[@session.SessionNotice]
  /// Drain streams opened by the session.
  fn take_opened_streams(Self) -> Array[
    (@session.StreamPurpose, @session.StreamId),
  ]
  /// Begin or record connection shutdown. Must not block.
  fn close(Self) -> Unit
}

///|
/// Build a transport-facing connection port from a typed driver handle.
/// Prefer this over `RelayConnectionPort::new` so the driver callbacks cannot
/// be wired to the wrong labels.
pub fn[D : RelayConnectionDriver] RelayConnectionPort::from_driver(
  driver~ : D,
) -> RelayConnectionPort {
  let operations = driver.operations()
  {
    operations,
    failed: fn() { driver.failed() },
    receive: fn(event) { driver.receive(event) },
    set_time: fn(now_ms) { driver.set_time(now_ms) },
    tick: fn() { driver.tick() },
    next_deadline_ms: fn() { driver.next_deadline_ms() },
    take_notices: fn() { driver.take_notices() },
    take_opened_streams: fn() { driver.take_opened_streams() },
    close: fn() { driver.close() },
  }
}

///|
/// Adapt a `SessionDriver` to the relay port callback surface. `close` is a
/// no-op because a standalone driver does not own the connection; use
/// `QuicSessionPump` (which closes through `ConnectionOps`) for native
/// connections.
pub impl[T : @driver.SessionTransport] RelayConnectionDriver for @driver.SessionDriver[
  T,
] with fn operations(self) {
  @driver.SessionDriver::operations(self)
}

///|
pub impl[T : @driver.SessionTransport] RelayConnectionDriver for @driver.SessionDriver[
  T,
] with fn failed(self) {
  @driver.SessionDriver::failed(self)
}

///|
pub impl[T : @driver.SessionTransport] RelayConnectionDriver for @driver.SessionDriver[
  T,
] with fn receive(self, event) {
  ignore(@driver.SessionDriver::receive(self, event))
}

///|
pub impl[T : @driver.SessionTransport] RelayConnectionDriver for @driver.SessionDriver[
  T,
] with fn set_time(self, now_ms) {
  @driver.SessionDriver::set_now_ms(self, now_ms)
}

///|
pub impl[T : @driver.SessionTransport] RelayConnectionDriver for @driver.SessionDriver[
  T,
] with fn tick(self) {
  @driver.SessionDriver::tick(self)
}

///|
pub impl[T : @driver.SessionTransport] RelayConnectionDriver for @driver.SessionDriver[
  T,
] with fn next_deadline_ms(self) {
  @driver.SessionDriver::next_deadline_ms(self)
}

///|
pub impl[T : @driver.SessionTransport] RelayConnectionDriver for @driver.SessionDriver[
  T,
] with fn take_notices(self) {
  @driver.SessionDriver::take_notices(self)
}

///|
pub impl[T : @driver.SessionTransport] RelayConnectionDriver for @driver.SessionDriver[
  T,
] with fn take_opened_streams(self) {
  @driver.SessionDriver::take_opened_streams(self)
}

///|
pub impl[T : @driver.SessionTransport] RelayConnectionDriver for @driver.SessionDriver[
  T,
] with fn close(self) {
  ignore(self)
}

///|
/// Adapt a `QuicSessionPump` to the relay port callback surface. `close`
/// begins a non-blocking connection shutdown through `ConnectionOps`.
pub impl[T : @transport.ConnectionOps] RelayConnectionDriver for @transport.QuicSessionPump[
  T,
] with fn operations(self) {
  @transport.QuicSessionPump::operations(self)
}

///|
pub impl[T : @transport.ConnectionOps] RelayConnectionDriver for @transport.QuicSessionPump[
  T,
] with fn failed(self) {
  @transport.QuicSessionPump::failed(self)
}

///|
pub impl[T : @transport.ConnectionOps] RelayConnectionDriver for @transport.QuicSessionPump[
  T,
] with fn receive(self, event) {
  @transport.QuicSessionPump::receive(self, event)
}

///|
pub impl[T : @transport.ConnectionOps] RelayConnectionDriver for @transport.QuicSessionPump[
  T,
] with fn set_time(self, now_ms) {
  @transport.QuicSessionPump::set_now_ms(self, now_ms)
}

///|
pub impl[T : @transport.ConnectionOps] RelayConnectionDriver for @transport.QuicSessionPump[
  T,
] with fn tick(self) {
  @transport.QuicSessionPump::tick(self)
}

///|
pub impl[T : @transport.ConnectionOps] RelayConnectionDriver for @transport.QuicSessionPump[
  T,
] with fn next_deadline_ms(self) {
  @transport.QuicSessionPump::next_deadline_ms(self)
}

///|
pub impl[T : @transport.ConnectionOps] RelayConnectionDriver for @transport.QuicSessionPump[
  T,
] with fn take_notices(self) {
  @transport.QuicSessionPump::take_notices(self)
}

///|
pub impl[T : @transport.ConnectionOps] RelayConnectionDriver for @transport.QuicSessionPump[
  T,
] with fn take_opened_streams(self) {
  @transport.QuicSessionPump::take_opened_streams(self)
}

///|
pub impl[T : @transport.ConnectionOps] RelayConnectionDriver for @transport.QuicSessionPump[
  T,
] with fn close(self) {
  @transport.QuicSessionPump::begin_close(self)
}

///|
priv struct RelayConnection {
  id : Int64
  port : RelayConnectionPort
  operations : @driver.SessionOperations
  /// Relay send-buffer bytes currently held for this connection: opened
  /// target queues, pending-open target buffers, and relayed upstream FETCH
  /// job buffers whose downstream connection this is.
  mut buffered_bytes : UInt64
  mut closing : Bool
  mut started : Bool
  mut draining : Bool
  mut goaway_sent : Bool
  mut drain_deadline_ms : UInt64?
  mut failure_recorded : Bool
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
  fetch_responses : Map[@session.RequestId, FetchResponseJob]
  /// Queued peer-FETCH response bytes for this connection, bounded by
  /// `RelayConfig::max_fetch_response_bytes`.
  mut fetch_response_bytes : UInt64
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
  mut retry_delay_ms : UInt64
  mut retry_due_ms : UInt64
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
  buffered : Array[@protocol.SubgroupFrame]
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
