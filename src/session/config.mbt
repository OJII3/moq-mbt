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
/// families; zero means unlimited retention. Defaults match the historical
/// hardcoded limits, with bounded defaults for closed request routes and
/// completed request records.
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
}

///|
/// Default session limits: 1 MiB control buffer, 65546 byte request-stream
/// buffer, 1 MiB fetch data buffer, 1 MiB unclassified stream header buffer,
/// 16 MiB object buffer, 1024 closed request-stream route tombstones, and 1024
/// completed request records.
pub fn SessionConfig::default() -> SessionConfig {
  {
    control_stream_buffer_limit: 1024UL * 1024UL,
    request_stream_buffer_limit: 65546UL,
    fetch_data_buffer_limit: 1024UL * 1024UL,
    unclassified_stream_buffer_limit: 1024UL * 1024UL,
    max_object_buffer_bytes: 16UL * 1024UL * 1024UL,
    max_closed_request_stream_routes: 1024UL,
    max_completed_requests: 1024UL,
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
