///|
/// Operational limits for one `Session`.
///
/// Byte limits are maximum buffered bytes and use the same `UInt64` width.
/// A zero byte limit gives the corresponding buffer zero capacity, so incoming
/// buffered bytes fail with a buffer-limit protocol error. The control stream
/// buffer limit applies during the SETUP handshake as well as after SETUP.
/// `max_closed_request_stream_routes` bounds both retained closed request-stream
/// route tombstones and the lightweight discarded markers kept for evicted
/// routes in separate FIFOs of that size; zero means unlimited retention.
/// `max_completed_requests` bounds completed request records across request
/// families; zero means unlimited retention.
#derive(Debug, Eq)
pub(all) struct SessionConfig {
  /// Maximum buffered bytes on the peer control stream, including the SETUP
  /// handshake. Default 1 MiB.
  control_stream_buffer_limit : UInt64
  /// Maximum buffered bytes for inbound request-stream protocol messages,
  /// including peer requests and local request responses across every request
  /// family. Default 65546 bytes (the maximum Draft 22 control message).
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
  /// bounded by `max_pending_peer_updates` per request and released when the
  /// update is accepted or rejected; a released ID moves here so reuse is
  /// still detected. When the history exceeds this bound the oldest resolved
  /// ID is evicted. Zero disables eviction and retains the history for the
  /// session lifetime. Default 1024.
  max_peer_update_ids : UInt64
  /// Maximum number of queued peer REQUEST_UPDATE messages per subscription,
  /// namespace request, namespace subscription, or SUBSCRIBE_TRACKS request
  /// awaiting a local response. On exceed the session rejects the update with
  /// EXCESSIVE_LOAD (0x9) and terminates that request as if the update were
  /// rejected. Zero disables the bound. Default 16.
  max_pending_peer_updates : UInt64
  /// Maximum number of active namespaces tracked by one namespace
  /// subscription. On exceed a received NAMESPACE ends the session with
  /// PROTOCOL_VIOLATION, and a local publish operation returns
  /// `BufferLimitExceeded`. Zero disables the bound. Default 1024.
  max_active_namespaces : UInt64
  /// Aggregate byte budget across all receive buffers plus retained metadata:
  /// closed request-stream route tombstones, discarded markers, retained
  /// request records, and resolved peer update ID history each cost a fixed
  /// 64 bytes. Appends that would exceed the budget fail with
  /// `BufferLimitExceeded`; the per-buffer limits still apply first. Zero
  /// gives the session zero buffered capacity. Default 64 MiB.
  max_session_buffered_bytes : UInt64
}

///|
/// Default session limits: 1 MiB control buffer, 65546 byte request-stream
/// buffer, 1 MiB fetch data buffer, 1 MiB unclassified stream header buffer,
/// 16 MiB object buffer, 1024 closed request-stream route tombstones, 1024
/// completed request records, 1024 resolved peer update ID history entries,
/// 16 pending peer updates per request, 1024 active namespaces per namespace
/// subscription, and a 64 MiB aggregate receive budget.
pub fn SessionConfig::default() -> SessionConfig {
  {
    control_stream_buffer_limit: 1024UL * 1024UL,
    request_stream_buffer_limit: 65546UL,
    fetch_data_buffer_limit: 1024UL * 1024UL,
    unclassified_stream_buffer_limit: 1024UL * 1024UL,
    max_object_buffer_bytes: 16UL * 1024UL * 1024UL,
    max_closed_request_stream_routes: 1024UL,
    max_completed_requests: 1024UL,
    max_peer_update_ids: 1024UL,
    max_pending_peer_updates: 16UL,
    max_active_namespaces: 1024UL,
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
/// Fixed aggregate-budget charge for one retained tombstone, marker,
/// completed request record, or resolved peer update ID.
let session_retained_entry_cost : UInt64 = 64UL
