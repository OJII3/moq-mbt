///|
/// Applies only to the send queue of an opened Object stream that exceeds
/// `max_link_queued_bytes`; buffers held before the stream opens and relayed
/// upstream FETCH job buffers always retire or abort on overflow regardless of
/// this setting. `DropFrames` counts discarded frames in `RelayStats`.
/// Queued Object Datagrams are dropped on overflow under either policy and
/// counted in `RelayStats::dropped_datagrams` and `RelayStats::link_overflows`.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum RelayLinkOverflowPolicy {
  DropFrames
  AbortTarget
}

///|
/// Limits and component configuration for one relay server. Cache byte/object
/// limits apply per track; `max_cache_bytes_total` bounds all track caches.
/// `max_buffered_bytes_total` bounds every relay-owned retained byte: outgoing
/// target send queues, pending-open target buffers, relayed upstream FETCH job
/// buffers, peer-FETCH response emissions, queued Object Datagrams, and track
/// cache bytes. A cache
/// Object is rejected (and counted in `cache_rejected_objects`) when it would
/// exceed either this aggregate limit or `max_cache_bytes_total`; send buffers
/// are retired or rejected when they would exceed it. Zero allows no
/// relay-owned retained bytes at all.
/// `max_buffered_bytes_per_destination` caps frames buffered for one outgoing
/// target or relayed upstream FETCH job, and `max_buffered_bytes_per_connection`
/// bounds the relay send buffers held for one connection (opened target
/// queues, pending-open target buffers, relayed upstream FETCH job buffers whose
/// downstream connection it is, peer-FETCH response emissions, and queued
/// Object Datagrams). A zero
/// per-connection budget allows no relay send buffering on that connection.
/// `max_link_queued_bytes` bounds one opened target's send queue before
/// `link_overflow_policy` applies, and also bounds the queued Object Datagram
/// bytes for one subscription link (overflow drops the datagram).
/// `max_fetch_response_bytes` is a per-connection sub-budget for peer-FETCH
/// response emissions (standalone FETCH and fill fetch) queued while the driver
/// is backpressured; a standalone FETCH whose response would exceed it is
/// rejected with `EXCESSIVE_LOAD`, and a fill response is finished early. Zero
/// allows no queued FETCH response data.
/// `max_failures` bounds the queued `RelayFailure` records drained by
/// `take_failures`; overflow increments `RelayStats::failure_overflows` instead
/// of growing the queue (zero records no failure details).
/// Count and byte limits treat zero as a capacity of zero: `max_cache_bytes_per_track`,
/// `max_cached_objects_per_track`, `max_cache_bytes_total`,
/// `max_buffered_bytes_per_destination`, `max_link_queued_bytes`, and
/// `max_filter_ranges` retain or queue nothing; `max_tracks`, `max_connections`,
/// `max_namespaces`, and `max_upstream_fetch_jobs` accept no new entry.
/// `max_connections`, `max_namespaces`, and
/// `max_upstream_fetch_jobs` bound aggregate relay state;
/// `max_pending_subscriptions` bounds pending rendezvous subscriptions (0
/// rejects every pending rendezvous subscription); `max_rendezvous_timeout_ms`
/// caps the rendezvous wait (0 caps it to 0);
/// `max_request_wait_ms` bounds relayed upstream FETCH jobs (refreshed by
/// upstream progress), outgoing PUBLISH requests until their link is created,
/// upstream SUBSCRIBE requests until they are accepted (pending rendezvous
/// subscription deadlines), link-stop drain deadlines, and peer-FETCH response
/// streams that have not opened yet, and it caps an upstream FETCH job's
/// FILL_TIMEOUT wait. Zero disables those wait deadlines and the FILL_TIMEOUT
/// cap. Timeouts are in milliseconds.
///
/// `goaway_uri` is the New Session URI advertised in relay-sent GOAWAY
/// messages. The empty byte string (the default) advertises no migration URI
/// so peers reuse the current connection. A non-empty URI is only valid when
/// the relay session is the server role; clients must send a zero-length URI.
/// A URI longer than 8,192 bytes (Draft 22 §9.2) makes the GOAWAY send fail
/// with `SessionError::InvalidGoAwayUri`; `drain` records that failure and
/// schedules the connection for cleanup without sending a GOAWAY.
///
/// `session_config` and `driver_config` are passed to every connection created
/// by the adapter; the relay's per-connection receive budget is
/// `session_config.max_session_buffered_bytes`. `goaway_timeout_ms` is both the
/// timeout advertised in a relay-sent GOAWAY and the core drain deadline (0
/// advertises no timeout and relies on session drain only).
/// `publish_done_retry_ms` is the initial retry delay for a PUBLISH_DONE that
/// is temporarily rejected with `ObjectStreamsStillOpen` (0 is treated as
/// 1 ms), doubling up to `publish_done_retry_max_ms`. `max_filter_ranges` is
/// advertised in SETUP. `session_config.max_request_updates` is advertised
/// as the Draft 22 MAX_REQUEST_UPDATES Setup Option (0x08) when nonzero, and
/// is enforced as the per-request-stream inbound REQUEST_UPDATE limit.
/// `max_auth_token_cache_size` is advertised in SETUP as the Draft 22
/// MAX_AUTH_TOKEN_CACHE_SIZE option (0x04), in bytes; zero follows the Draft
/// 22 default and prohibits token aliases (SETUP REGISTER is treated as
/// USE_VALUE and non-SETUP REGISTER closes with AUTH_TOKEN_CACHE_OVERFLOW).
/// `priority_scheduling` enables the Draft 22 §5.1.2 priority scheduler for
/// queued downstream subscription Objects, fill fetch emissions, and Object
/// Datagrams (subscriber priority, publisher priority, group order,
/// fill/subscription tie-breaks). Standalone FETCH responses and relayed
/// upstream FETCH job buffers are not scheduled and drain FIFO subject to
/// driver backpressure. It is a boolean: true (the default) enables priority
/// ordering and false drains every queued item in global arrival order (FIFO).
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
  max_failures : UInt64
  max_filter_ranges : UInt64
  max_auth_token_cache_size : UInt64
  goaway_timeout_ms : UInt64
  goaway_uri : Bytes
  publish_done_retry_ms : UInt64
  publish_done_retry_max_ms : UInt64
  priority_scheduling : Bool
  session_config : @session.SessionConfig
  driver_config : @driver.SessionDriverConfig
}

///|
#warnings("-missing_doc")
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
    max_failures: 1024UL,
    max_filter_ranges: 64UL,
    max_auth_token_cache_size: 0UL,
    goaway_timeout_ms: 5000UL,
    goaway_uri: b"",
    publish_done_retry_ms: 10UL,
    publish_done_retry_max_ms: 1000UL,
    priority_scheduling: true,
    session_config: @session.SessionConfig::default(),
    driver_config: @driver.SessionDriverConfig::default(),
  }
}

///|
/// Relay datagram send capability re-exported from primitives. `max_length`
/// is the largest datagram payload the transport can send in bytes.
pub type RelayDatagramCapability = @primitives.DatagramSendCapability

///|
/// Observable relay counters. `unexpected_session_errors` counts session
/// operation failures that are not stale link/request errors, while
/// `stale_session_errors` counts expected errors such as an operation on an
/// ended link. `driver_failures` counts failed connection drivers.
/// `dropped_frames` counts frames the relay intentionally discarded for a slow
/// subscriber (only `DropFrames` discards frames), and `dropped_datagrams`
/// counts discarded Object Datagrams, including datagrams dropped when the
/// link, per-connection, or aggregate buffer budget would be exceeded; dropped
/// datagrams are not counted as unexpected session errors. `link_overflows`
/// counts every attempt to
/// queue a frame on an outgoing target past a relay buffer or queue limit:
/// the per-destination target budget, the per-connection send-buffer budget,
/// or the aggregate relay send-buffer budget, for both pending-open buffers and
/// opened link send queues, regardless of `link_overflow_policy`, plus every
/// datagram dropped by the datagram queue budget.
/// `cache_rejected_objects` counts Objects that were not retained by the cache
/// because of the cache budget while still advancing the Largest Published
/// Location. `cache_bytes` is the current track-cache total, `buffered_bytes`
/// is the current send-buffer total (target queues, pending-open target
/// buffers, relayed upstream FETCH job buffers, peer-FETCH response emissions,
/// and queued Object Datagrams), and `retained_bytes` is their sum, bounded by
/// `max_buffered_bytes_total`. `failure_overflows` counts failures dropped
/// because `max_failures` was reached.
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
  retained_bytes : UInt64
  failure_overflows : UInt64
}

///|
/// A failure the relay could not resolve as an expected stale operation. The
/// adapter can drain these with `RelayCore::take_failures`.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum RelayFailure {
  UnexpectedSessionError(Int64, @session.SessionError)
  DriverFailed(Int64, @driver.SessionDriverFailureReason?)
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
  mut next_schedule_seq : UInt64
  connections : Map[Int64, RelayConnection]
  tracks : Map[String, HubTrack]
  namespaces : Map[String, HubNamespace]
  upstream_fetches : Map[Int64, UpstreamFetchJob]
  mut pending_subscriptions : Array[PendingSubscription]
  cleanup_queue : Array[Int64]
  mut retry_deadline_ms : UInt64?
  retry_links : Map[Int64, Int64]
  buffers : BufferBudget
  mut unexpected_session_errors : UInt64
  mut stale_session_errors : UInt64
  mut driver_failures : UInt64
  mut dropped_frames : UInt64
  mut dropped_datagrams : UInt64
  mut link_overflows : UInt64
  mut cache_rejected_objects : UInt64
  mut failure_overflows : UInt64
  mut failures : Array[RelayFailure]
}

///|
#warnings("-missing_doc")
pub(all) enum RelayTransportPoll {
  Progressed
  Idle
  /// Input backpressure blocks pulling until notices are drained.
  Blocked
  /// The transport completed its handshake with this datagram capability.
  Connected(RelayDatagramCapability?)
  Closed
}

///|
/// The relay core owns the clock and calls `set_time` before invoking any
/// callback that may observe time (`receive`, `tick`, and connection
/// operations); the adapter must apply the delivered time to its driver before
/// that callback runs.
struct RelayConnectionPort {
  operations : @driver.SessionOperations
  failed : () -> Bool
  failure_reason : () -> @driver.SessionDriverFailureReason?
  receive : (@session.SessionEvent) -> Unit
  set_time : (UInt64) -> Unit
  tick : () -> Unit
  next_deadline_ms : () -> UInt64?
  take_notices : () -> Array[@session.SessionNotice]
  take_opened_streams : () -> Array[(@session.StreamPurpose, @session.StreamId)]
  close : () -> Unit
  poll_transport : () -> RelayTransportPoll
  input_backpressured : () -> Bool
}

///|
#warnings("-missing_doc")
pub(open) trait RelayConnectionDriver {
  fn operations(Self) -> @driver.SessionOperations
  fn failed(Self) -> Bool
  fn failure_reason(Self) -> @driver.SessionDriverFailureReason?
  fn receive(Self, @session.SessionEvent) -> Unit
  /// Set the driver's current monotonic time in milliseconds.
  fn set_time(Self, UInt64) -> Unit
  fn tick(Self) -> Unit
  fn next_deadline_ms(Self) -> UInt64?
  fn take_notices(Self) -> Array[@session.SessionNotice]
  fn take_opened_streams(Self) -> Array[
    (@session.StreamPurpose, @session.StreamId),
  ]
  /// Must not block.
  fn close(Self) -> Unit
}

///|
#warnings("-missing_doc")
pub fn[D : RelayConnectionDriver] RelayConnectionPort::from_driver(
  driver~ : D,
) -> RelayConnectionPort {
  let operations = driver.operations()
  {
    operations,
    failed: fn() { driver.failed() },
    failure_reason: fn() { driver.failure_reason() },
    receive: fn(event) { driver.receive(event) },
    set_time: fn(now_ms) { driver.set_time(now_ms) },
    tick: fn() { driver.tick() },
    next_deadline_ms: fn() { driver.next_deadline_ms() },
    take_notices: fn() { driver.take_notices() },
    take_opened_streams: fn() { driver.take_opened_streams() },
    close: fn() { driver.close() },
    poll_transport: fn() { Idle },
    input_backpressured: fn() { false },
  }
}

///|
#warnings("-missing_doc")
pub fn[D : RelayConnectionDriver] RelayConnectionPort::with_transport_poll(
  driver~ : D,
  poll_transport~ : () -> RelayTransportPoll,
  input_backpressured~ : () -> Bool = fn() { false },
) -> RelayConnectionPort {
  let port = RelayConnectionPort::from_driver(driver~)
  {
    operations: port.operations,
    failed: port.failed,
    failure_reason: port.failure_reason,
    receive: port.receive,
    set_time: port.set_time,
    tick: port.tick,
    next_deadline_ms: port.next_deadline_ms,
    take_notices: port.take_notices,
    take_opened_streams: port.take_opened_streams,
    close: port.close,
    poll_transport,
    input_backpressured,
  }
}

///|
#warnings("-missing_doc")
pub fn RelayConnectionPort::poll_transport(
  self : RelayConnectionPort,
) -> RelayTransportPoll {
  (self.poll_transport)()
}

///|
#warnings("-missing_doc")
pub fn RelayConnectionPort::set_time(
  self : RelayConnectionPort,
  now_ms : UInt64,
) -> Unit {
  (self.set_time)(now_ms)
}

///|
/// Begin a non-blocking close of the connection through the driver.
pub fn RelayConnectionPort::close(self : RelayConnectionPort) -> Unit {
  (self.close)()
}

///|
#warnings("-missing_doc")
pub fn RelayConnectionPort::operations(
  self : RelayConnectionPort,
) -> @driver.SessionOperations {
  self.operations
}

///|
/// Whether the driver is holding staged output that does not fit its queues.
pub fn RelayConnectionPort::backpressured(self : RelayConnectionPort) -> Bool {
  self.operations.backpressured()
}

///|
/// Whether the driver needs notices drained before consuming more transport
/// events.
pub fn RelayConnectionPort::input_backpressured(
  self : RelayConnectionPort,
) -> Bool {
  (self.input_backpressured)()
}

///|
#warnings("-missing_doc")
pub fn RelayConnectionPort::failed(self : RelayConnectionPort) -> Bool {
  (self.failed)()
}

///|
/// The reason the driver entered its terminal failure state, if any.
pub fn RelayConnectionPort::failure_reason(
  self : RelayConnectionPort,
) -> @driver.SessionDriverFailureReason? {
  (self.failure_reason)()
}

///|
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
] with fn failure_reason(self) {
  @driver.SessionDriver::failure(self)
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
priv struct RelayConnection {
  id : Int64
  port : RelayConnectionPort
  operations : @driver.SessionOperations
  mut closing : Bool
  mut started : Bool
  mut draining : Bool
  mut goaway_sent : Bool
  mut drain_deadline_ms : UInt64?
  mut peer_drain_deadline_ms : UInt64?
  mut failure_recorded : Bool
  registrations : Map[Int64, LocalTrackRegistration]
  publishers : Map[@session.RequestId, PublisherRef]
  upstream_subscriptions : Map[@session.RequestId, UpstreamSubscription]
  namespace_publishers : Map[@session.RequestId, String]
  subscribe_tracks : Map[@session.RequestId, SubscribeTracksRegistration]
  outgoing_publishes : Map[@session.RequestId, OutgoingPublish]
  links_by_stream : Map[@session.StreamId, SubscriberLink]
  links_by_id : Map[Int64, SubscriberLink]
  stopping_links : Map[Int64, Bool]
  targets : Map[Int64, OutgoingTarget]
  targets_by_stream : Map[@session.StreamId, OutgoingTarget]
  targets_by_token : Map[@session.ObjectStreamToken, OutgoingTarget]
  upstream_streams : Map[@session.StreamId, UpstreamFanout]
  fill_request_links : Map[@session.RequestId, Int64]
  fill_stream_refs : Map[@session.StreamId, FillStreamRef]
  upstream_fetch_jobs : Map[@session.RequestId, Int64]
  downstream_fetch_jobs : Map[@session.RequestId, Int64]
  fetch_responses : Map[@session.RequestId, FetchResponseJob]
  mut fetch_response_bytes : UInt64
}

///|
priv struct HubTrack {
  track : @protocol.TrackName
  mut creation_seq : UInt64
  mut properties : Bytes
  mut parameters : Array[@protocol.MessageParameter]
  mut publishers : Array[PublisherSource]
  upstream_by_connection : Map[Int64, @session.RequestId]
  mut largest_object : (UInt64, UInt64)?
  links : Map[Int64, SubscriberLink]
  mut sorted_link_cache : Array[Int64]?
  cache : TrackCache
}

///|
fn HubTrack::invalidate_sorted_link_ids(self : HubTrack) -> Unit {
  self.sorted_link_cache = None
}

///|
/// Returns the link ids in ascending order without re-sorting on every hot-path
/// call. The cached array is rebuilt when link membership changes or when a
/// whitebox caller mutates the links map directly.
fn HubTrack::sorted_link_ids(self : HubTrack) -> Array[Int64] {
  match self.sorted_link_cache {
    Some(ids) => if hub_link_ids_cache_valid(self.links, ids) { return ids }
    None => ()
  }
  let ids = sorted_int64_keys(self.links)
  self.sorted_link_cache = Some(ids)
  ids
}

///|
fn hub_link_ids_cache_valid(
  links : Map[Int64, SubscriberLink],
  ids : Array[Int64],
) -> Bool {
  if links.length() != ids.length() {
    return false
  }
  for id in ids {
    if !links.contains(id) {
      return false
    }
  }
  true
}

///|
fn HubTrack::set_published_metadata_and_clear_cache(
  self : HubTrack,
  properties : Bytes,
  parameters : Array[@protocol.MessageParameter],
) -> Unit {
  self.properties = properties
  self.parameters = parameters
  self.cache.clear()
  self.largest_object = None
}

///|
fn HubTrack::advance_largest_object(
  self : HubTrack,
  group_id : UInt64,
  object_id : UInt64,
) -> Bool {
  match self.largest_object {
    None => {
      self.largest_object = Some((group_id, object_id))
      true
    }
    Some((group, object)) =>
      if group_id > group || (group_id == group && object_id > object) {
        self.largest_object = Some((group_id, object_id))
        true
      } else {
        false
      }
  }
}

///|
fn publish_scope_parameter(parameter : @protocol.MessageParameter) -> Bool {
  let kind = parameter.kind()
  @protocol.parameter_allowed_in_scope(kind, ScopePublish) &&
  !@protocol.range_filter_kind_valid(kind)
}

///|
fn publish_scope_parameters(
  parameters : Array[@protocol.MessageParameter],
) -> Array[@protocol.MessageParameter] {
  let result : Array[@protocol.MessageParameter] = []
  for parameter in parameters {
    match parameter {
      AuthorizationToken(token) =>
        match forwardable_auth_token(token) {
          Some(value) => result.push(value)
          None => ()
        }
      _ => if publish_scope_parameter(parameter) { result.push(parameter) }
    }
  }
  result
}

///|
fn subscriber_priority_from_parameters(
  parameters : Array[@protocol.MessageParameter],
) -> Byte {
  for parameter in parameters {
    if parameter is SubscriberPriority(value) {
      return value
    }
  }
  @protocol.default_priority
}

///|
fn link_group_order(
  parameters : Array[@protocol.MessageParameter],
  track_properties : Bytes,
) -> @protocol.FetchGroupOrder {
  match @protocol.effective_group_order(parameters, track_properties) {
    Ok(order) => order
    Err(_) => Ascending
  }
}

///|
fn effective_subscription_parameters(
  hub_parameters : Array[@protocol.MessageParameter],
  subscription_parameters : Array[@protocol.MessageParameter],
) -> Array[@protocol.MessageParameter] {
  @protocol.merge_parameters(
    publish_scope_parameters(hub_parameters),
    publish_scope_parameters(subscription_parameters),
  )
}

///|
/// Normalize an Authorization Token for forwarding to another session. Token
/// aliases are session-specific, so only the Token Type and Token Value are
/// forwarded: REGISTER becomes USE_VALUE and USE_ALIAS/DELETE are dropped
/// defensively (the Session resolves inbound aliases to USE_VALUE already).
fn forwardable_auth_token(
  token : @protocol.AuthToken,
) -> @protocol.MessageParameter? {
  match token {
    UseValue(token_type, value) | Register(_, token_type, value) =>
      Some(AuthorizationToken(UseValue(token_type, value)))
    UseAlias(_) | Delete(_) => None
    @protocol.AuthToken::.. => None
  }
}

///|
/// AUTHORIZATION_TOKEN (0x03) is hop-by-hop and must not be copied into the
/// resulting PUBLISH.
fn subscribe_tracks_publish_parameters(
  parameters : Array[@protocol.MessageParameter],
) -> Array[@protocol.MessageParameter] {
  let result : Array[@protocol.MessageParameter] = []
  for parameter in parameters {
    if !(parameter is AuthorizationToken(_)) &&
      publish_scope_parameter(parameter) {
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
  subscriber_priority : Byte
  group_order : @protocol.FetchGroupOrder
  forward : Bool
  mut request_stream : @session.StreamId?
  mut accepted : Bool
  mut link_created : Bool
  mut link_id : Int64?
  mut deadline_ms : UInt64?
  mut malformed : Bool
}

///|
fn outgoing_publish_map_has_track(
  publishes : Map[@session.RequestId, OutgoingPublish],
  track_key : String,
) -> Bool {
  for request_id in sorted_request_id_keys(publishes) {
    guard publishes.get(request_id) is Some(state) else { continue }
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
priv struct SourceState {
  mut forward : Bool
  mut dynamic_groups : Bool
  mut pending_forward : Bool?
  mut pending_new_group : UInt64?
  mut outstanding_new_group : (UInt64, UInt64)?
  mut rollback : (Bool, (UInt64, UInt64)?)?
}

///|
fn SourceState::new(forward : Bool, dynamic_groups : Bool) -> SourceState {
  {
    forward,
    dynamic_groups,
    pending_forward: None,
    pending_new_group: None,
    outstanding_new_group: None,
    rollback: None,
  }
}

///|
priv struct PublisherRef {
  track_key : String
  cache_duration_ms : UInt64?
  source : SourceState
}

///|
priv struct UpstreamSubscription {
  track_key : String
  track : @protocol.TrackName
  namespace_publisher_request_id : @session.RequestId?
  mut accepted : Bool
  mut cache_duration_ms : UInt64?
  mut deadline_ms : UInt64?
  source : SourceState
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
  mut subscriber_priority : Byte
  mut publisher_priority : Byte
  mut group_order : @protocol.FetchGroupOrder
  mut forward : Bool
  mut subscription_parameters : Array[@protocol.MessageParameter]
  scheduler : LinkScheduler
  mut stopping : Bool
  mut retry_on_timer : Bool
  mut retry_delay_ms : UInt64
  mut retry_due_ms : UInt64
  mut active : Bool
  mut done_sent : Bool
  mut queued_datagram_bytes : UInt64
  active_targets : Map[Int64, Bool]
  mut fill_pending : Int32
  mut pending_done : PendingDone?
  mut drain_deadline_ms : UInt64?
}

///|
priv struct OutgoingTarget {
  id : Int64
  connection_id : Int64
  link_id : Int64
  group_id : UInt64
  subgroup_id : UInt64?
  publisher_priority : Byte
  mut token : @session.ObjectStreamToken?
  mut stream : @session.StreamId?
  mut dead : Bool
  mut retired : Bool
  mut finish_requested : Bool
  mut finish_sent : Bool
  mut buffered_bytes : UInt64
}

///|
priv struct UpstreamFanout {
  targets : Array[(Int64, Int64)]
}

///|
priv struct PendingSubscription {
  connection_id : Int64
  token : @session.InboundRequest
  track : @protocol.TrackName
  track_key : String
  deadline_ms : UInt64
  parameters : Array[@protocol.MessageParameter]
}

///|
priv struct FillStreamRef {
  link_id : Int64
  request_id : @session.RequestId
}

///|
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
  fill_timeout_deadline_ms : UInt64?
  mut fill_timed_out : Bool
  mut cache_duration_ms : UInt64?
  mut downstream_end_location : @protocol.FetchLocation?
  mut last_sent_location : (UInt64, UInt64)?
  buffered : Array[UpstreamFetchFrame]
  mut buffered_bytes : UInt64
}

///|
priv enum UpstreamFetchFrame {
  UpstreamFetchObject(@protocol.FetchObject, UInt64?)
  UpstreamFetchRangeEnd(@protocol.FetchRangeEnd)
}
