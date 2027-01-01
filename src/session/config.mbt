///|
/// Session limits. The fields form two groups:
///
/// - Receive memory budgets (`control_stream_buffer_limit`,
///   `request_stream_buffer_limit`, `fetch_data_buffer_limit`,
///   `unclassified_stream_buffer_limit`, `max_object_buffer_bytes`,
///   `max_early_datagram_count`, `max_early_datagram_bytes`,
///   `max_early_object_streams`, `max_closed_request_stream_routes`,
///   `max_completed_requests`, `max_peer_update_ids`,
///   `max_active_namespaces`, `max_datagram_token_tracks`,
///   `max_track_validation_entries`, `max_session_buffered_bytes`). Zero
///   gives the corresponding buffer or table zero capacity unless the field
///   documents zero as "no limit".
/// - Wire/protocol policy (`publish_done_drain_timeout_ms`,
///   `max_request_updates`). These select timing and the advertised
///   MAX_REQUEST_UPDATES value; zero has the per-field meaning documented
///   below (no timer fallback / no limit).
///
/// A zero byte limit gives the corresponding buffer zero capacity, so incoming
/// buffered bytes fail with a buffer-limit protocol error.
#derive(Debug, Eq)
pub(all) struct SessionConfig {
  /// Maximum buffered bytes on the peer control stream, including the SETUP
  /// handshake. Default 1 MiB.
  control_stream_buffer_limit : UInt64
  /// Maximum buffered bytes for inbound request-stream protocol messages,
  /// including peer requests and local request responses across every request
  /// family. Default `@protocol.max_control_message_bytes()` (65,545 bytes:
  /// widest vi64 message type + 16-bit Length field + 65,535-byte payload),
  /// derived from the protocol limit so a maximum-size control message fits.
  request_stream_buffer_limit : UInt64
  /// Maximum buffered bytes for an inbound FETCH data stream. Default 1 MiB.
  fetch_data_buffer_limit : UInt64
  /// Maximum buffered bytes while classifying an inbound stream header that
  /// has not yet been identified as control, data, fetch, padding, or request.
  /// Default 1 MiB.
  unclassified_stream_buffer_limit : UInt64
  /// Maximum buffered bytes for one incoming Subgroup/Object, including
  /// framing and partial payload. Default 16 MiB.
  max_object_buffer_bytes : UInt64
  /// Maximum number of early Object Datagrams held across all Track Aliases
  /// whose subscription is not yet established, including unknown aliases and
  /// known aliases of requests pending acceptance. Early Datagrams are
  /// received with a Track Alias before the corresponding SUBSCRIBE_OK or
  /// PUBLISH acceptance is processed (Draft 22 §3.1.3, §3.1.3.1). When the
  /// bound is exceeded the incoming Datagram is dropped without failing the
  /// session. Zero disables early Datagram buffering (every early Datagram is
  /// dropped). Default 256, enough to cover relay replay bursts while keeping
  /// per-session metadata bounded.
  max_early_datagram_count : UInt64
  /// Maximum total encoded bytes of early Object Datagrams held across all
  /// Track Aliases whose subscription is not yet established (unknown aliases
  /// or pending acceptance). Counts each received Object Datagram's wire
  /// bytes, including framing, properties, and payload; each held Datagram
  /// also charges the fixed session metadata entry cost to the session budget.
  /// When the bound is exceeded the incoming Datagram is dropped without
  /// failing the session. Zero gives early Datagram buffering zero capacity.
  /// Default 1 MiB, matching the other single-stream receive buffer defaults
  /// while remaining a small fraction of `max_session_buffered_bytes`.
  max_early_datagram_bytes : UInt64
  /// Maximum number of inbound Object Streams held while the Track Alias in
  /// their Subgroup header is unknown or belongs to a request pending
  /// acceptance. Held stream bytes count toward `max_object_buffer_bytes` and
  /// `max_session_buffered_bytes` through their receive buffer. When the bound
  /// is exceeded the incoming stream is rejected with `UnknownRequest`
  /// handling (`StopReceiving`): this is unchanged for unknown aliases, and is
  /// now also applied to a known alias whose request is pending acceptance.
  /// Zero disables holding and returns the same `StopReceiving` handling for
  /// every early stream, including a known alias whose request is pending
  /// acceptance. Default 64, enough for concurrent early Subgroups without
  /// allowing unbounded stream state.
  max_early_object_streams : UInt64
  /// Maximum time in milliseconds a received PUBLISH_DONE waits for Object
  /// Streams to match its Stream Count before the subscriber releases the
  /// PublishDone notice and stops the remaining streams. Draft 22 §9.9
  /// recommends a timer of at least the larger of SUBGROUP_DELIVERY_TIMEOUT
  /// and OBJECT_DELIVERY_TIMEOUT; the effective wait is the larger of this
  /// value and the subscription's nonzero delivery timeouts. Zero disables
  /// the fallback timer when the subscription has no delivery timeout; a
  /// nonzero subscription delivery timeout still arms the timer. Default
  /// 10000 ms. A Stream Count of 2^64-1 (the publisher could not count its
  /// streams) releases the notice as soon as the currently open streams close
  /// instead of waiting for the timer; streams that open later are discarded
  /// because waiting for 2^64-1 observed streams is impossible. Draft 22 §9.9
  /// allows a timer or another mechanism for this case.
  publish_done_drain_timeout_ms : UInt64
  /// Maximum number of retained closed request-stream route tombstones, and
  /// maximum number of lightweight discarded markers retained for evicted
  /// closed routes. Active routes are never evicted. When the closed route
  /// bound is exceeded the oldest fully closed route is evicted to a discarded
  /// marker, and older discarded markers are dropped past the same bound.
  /// Zero disables eviction and retains closed routes for the session lifetime.
  /// Default 1024.
  max_closed_request_stream_routes : UInt64
  /// Maximum number of completed request records retained across request
  /// families (track requests, inbound and published subscriptions, fetches,
  /// namespace requests/subscriptions, subscribe-tracks, and track-status).
  /// Active or otherwise referenced records are never evicted, and a record
  /// whose request stream has not opened yet is retained until a delayed
  /// `StreamOpened` closes it. When the bound is exceeded, the oldest safe
  /// completed record is evicted together with its companion entries,
  /// including any cancelled SUBSCRIBE alias. Zero disables eviction and
  /// retains completed records for the session lifetime. Default 1024.
  max_completed_requests : UInt64
  /// Maximum number of resolved peer REQUEST_UPDATE IDs retained in the
  /// duplicate-detection history window. Active pending update IDs are
  /// bounded by `max_request_updates` per request and released when the
  /// update is accepted or rejected; a released ID moves here so reuse is
  /// still detected. When the history exceeds this bound the oldest resolved
  /// ID is evicted. Zero disables eviction and retains the history for the
  /// session lifetime. Default 1024.
  max_peer_update_ids : UInt64
  /// Default value advertised in the local SETUP as MAX_REQUEST_UPDATES
  /// (Draft 22 §9.1.7, Setup Option 0x08) when the caller's Setup does not
  /// already contain that option. The effective advertised value is also the
  /// inbound enforcement limit: one request stream may have at most this many
  /// unanswered peer REQUEST_UPDATE messages outstanding (counted in
  /// messages per request stream). Receiving one more closes the session with
  /// TOO_MANY_REQUEST_UPDATES (0x1B). An explicit MAX_REQUEST_UPDATES option
  /// in the local Setup takes precedence over this field. Zero omits the
  /// option and means no limit, matching the Draft 22 default. Default 16
  /// preserves the previous per-request pending-update bound while making it
  /// visible on the wire so peers can honor it.
  max_request_updates : UInt64
  /// Maximum number of active namespaces tracked by one namespace
  /// subscription. On exceed a received NAMESPACE ends the session with
  /// PROTOCOL_VIOLATION, and a local publish operation returns
  /// `BufferLimitExceeded`. Zero disables the bound. Default 1024.
  max_active_namespaces : UInt64
  /// Maximum number of Object Datagram tokens whose sending track is retained
  /// for `Session::datagram_track`, counted in token entries. When the bound is
  /// exceeded the oldest recorded token is evicted. Zero disables eviction and
  /// retains every token for the session lifetime. Default 256, which covers
  /// several in-flight Datagram windows without retaining one entry per token
  /// on a long-lived connection.
  max_datagram_token_tracks : UInt64
  /// Maximum number of retained per-track validation entries (received Object
  /// fingerprints, Subgroup priorities and finals, Group finals, and Prior Gap
  /// ranges) counted across all tracks on the session. Each entry costs the
  /// fixed session metadata entry cost (64 bytes) against
  /// `max_session_buffered_bytes`. When the bound is exceeded the oldest
  /// retained entries are evicted FIFO, narrowing the duplicate, delivery-mode,
  /// priority, and Prior Gap detection window. Zero disables eviction and
  /// retains every entry for the session lifetime. Default 4096, bounding the
  /// state to about 256 KiB while retaining a useful malformed-track detection
  /// window.
  max_track_validation_entries : UInt64
  /// Aggregate byte budget across all receive buffers plus retained metadata:
  /// closed request-stream route tombstones, discarded markers, retained
  /// request records (active as well as completed), and resolved peer update
  /// ID history each cost a fixed 64 bytes. Appends that would exceed the
  /// budget fail with `BufferLimitExceeded`; the per-buffer limits still apply
  /// first. Zero gives the session zero buffered capacity. Default 64 MiB.
  max_session_buffered_bytes : UInt64
}

///|
#warnings("-missing_doc")
pub fn SessionConfig::default() -> SessionConfig {
  {
    control_stream_buffer_limit: 1024UL * 1024UL,
    request_stream_buffer_limit: @protocol.max_control_message_bytes(),
    fetch_data_buffer_limit: 1024UL * 1024UL,
    unclassified_stream_buffer_limit: 1024UL * 1024UL,
    max_object_buffer_bytes: 16UL * 1024UL * 1024UL,
    max_early_datagram_count: 256UL,
    max_early_datagram_bytes: 1024UL * 1024UL,
    max_early_object_streams: 64UL,
    publish_done_drain_timeout_ms: 10000UL,
    max_closed_request_stream_routes: 1024UL,
    max_completed_requests: 1024UL,
    max_peer_update_ids: 1024UL,
    max_request_updates: 16UL,
    max_active_namespaces: 1024UL,
    max_datagram_token_tracks: 256UL,
    max_track_validation_entries: 4096UL,
    max_session_buffered_bytes: 64UL * 1024UL * 1024UL,
  }
}

///|
pub extend SessionConfig with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend SessionConfig with Eq::{equal, not_equal}

///|
fn buffer_limit_exceeded(
  current_length : Int32,
  incoming_length : Int32,
  limit : UInt64,
) -> Bool {
  current_length.to_uint64() + incoming_length.to_uint64() > limit
}

///|
let session_retained_entry_cost : UInt64 = 64UL
