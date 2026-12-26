///|
/// MsQuic execution profile requested by the native adapter.
///
/// The numeric order matches `QUIC_EXECUTION_PROFILE`; the C stub only maps
/// this value to the MsQuic enum and does not choose a profile itself.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum ExecutionProfile {
  /// Favor latency over throughput. This is the default because MoQ control
  /// messages, request streams, and Object chunks are latency-sensitive.
  LowLatency
  /// Favor throughput over latency for bulk Object transfers.
  MaxThroughput
  /// Use MsQuic's background scavenger profile.
  Scavenger
  /// Use MsQuic's real-time profile.
  RealTime
}

///|
pub extend ExecutionProfile with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend ExecutionProfile with Eq::{equal, not_equal}

///|
/// Return the value passed to the native stub for this execution profile.
fn ExecutionProfile::code(self : ExecutionProfile) -> Int32 {
  match self {
    LowLatency => 0
    MaxThroughput => 1
    Scavenger => 2
    RealTime => 3
  }
}

///|
/// Operational limits and FFI policy for one native QUIC connection or listener.
///
/// Peer QUIC limits, the local stream table, and the adapter active-stream
/// limits are deliberately separate:
/// - `max_peer_bidi_streams` / `max_peer_unidi_streams` are the QUIC transport
///   parameters advertised to the peer.
/// - `max_local_streams` bounds the raw stream handles retained by
///   `Connection`; exhaustion refuses a local open (`Retry` from the adapter)
///   or drops one peer stream instead of closing the connection.
/// - `max_active_incoming_streams` / `max_active_outgoing_streams` bound the
///   streams the adapter keeps active in each direction. Reaching an incoming
///   limit drops only that stream with `StreamDropped(ActiveStreamLimit)`;
///   reaching an outgoing limit makes local opens wait for capacity.
///
/// Event queue limits pause receive callbacks instead of failing the
/// connection. Receive callbacks resume only after the queue drains to the
/// resume thresholds, which avoids repeatedly pausing and resuming at the
/// limit boundary. The local send and datagram queues use `max_queued_bytes`
/// and `max_queued_events` as well.
#derive(Debug, Eq)
pub(all) struct TransportConfig {
  /// Maximum bytes queued for receive events and local pending sends.
  /// Default 1 MiB matches the browser adapter's stream event byte limit and
  /// bounds one connection's queued data while allowing a large Object chunk.
  max_queued_bytes : Int32
  /// Maximum queued receive events and local pending sends. Default 256
  /// matches the browser adapter's stream event count limit.
  max_queued_events : Int32
  /// Queue byte level at which paused receive callbacks resume. Default half of
  /// `max_queued_bytes` gives draining events time to free capacity before more
  /// callbacks are enabled.
  resume_queued_bytes : Int32
  /// Queue event count at which paused receive callbacks resume. Default half
  /// of `max_queued_events` for the same hysteresis reason.
  resume_queued_events : Int32
  /// Maximum raw stream handles retained in `Connection`. Default 64 matches
  /// the browser adapter's active stream limit and bounds native memory per
  /// connection without imposing a small QUIC peer limit.
  max_local_streams : Int32
  /// Maximum peer-initiated streams the adapter keeps active. Default 64
  /// matches the browser adapter's incoming stream limit.
  max_active_incoming_streams : Int32
  /// Maximum locally opened streams the adapter keeps active. Default 64
  /// matches the browser adapter's outgoing stream limit.
  max_active_outgoing_streams : Int32
  /// QUIC peer-initiated bidirectional stream limit. Default 64 preserves the
  /// existing Draft 22 relay/probe behavior.
  max_peer_bidi_streams : Int32
  /// QUIC peer-initiated unidirectional stream limit. Default 64 preserves the
  /// existing Draft 22 relay/probe behavior.
  max_peer_unidi_streams : Int32
  /// QUIC handshake timeout. Default 10 s bounds a stalled TLS/QUIC handshake
  /// while leaving room for slower interop peers.
  handshake_timeout_ms : Int32
  /// QUIC idle timeout. Default 30 s keeps a quiet but healthy MoQ session
  /// alive across normal request gaps without holding dead peers forever.
  idle_timeout_ms : Int32
  /// Maximum datagram sends tracked locally. Default 64 bounds per-connection
  /// datagram send buffers; datagrams are best-effort, so a small queue is
  /// preferable to unbounded memory.
  max_datagram_sends : Int32
  /// MsQuic execution profile. Default `LowLatency` favors control-message and
  /// Object-chunk latency.
  execution_profile : ExecutionProfile
  /// Whether MsQuic buffers stream sends internally. Default `false` keeps the
  /// local send-buffer lifetime under MoonBit's control (`SendComplete`
  /// releases it) and matches the existing behavior.
  send_buffering : Bool
  /// Whether QUIC DATAGRAM receive callbacks are enabled. Default `true` so
  /// Object Datagrams can be received.
  datagram_receive : Bool
  /// Application error code passed to MsQuic when MoonBit decides an internal
  /// allocation failure must shut the connection down. Default 1 matches the
  /// previous native behavior; the decision itself stays in MoonBit.
  internal_shutdown_code : Int64
  /// Per-stage shutdown wait used by `Connection::poll_close` and
  /// `Connection::close`. Default 1000 ms. The non-blocking
  /// `begin_close`/`poll_close` pair does not wait at all; the adapter polls it
  /// from its event loop. After one `close_timeout_ms` without shutdown
  /// completion the connection requests an immediate silent shutdown, then
  /// waits up to one more `close_timeout_ms` for `SHUTDOWN_COMPLETE` before
  /// abandoning the connection context, so a stalled close takes at most
  /// twice `close_timeout_ms`.
  close_timeout_ms : Int32
}

///|
pub extend TransportConfig with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend TransportConfig with Eq::{equal, not_equal}

///|
/// Default limits for one native connection or listener. See each field's
/// documentation for the rationale behind the default value.
pub fn TransportConfig::default() -> TransportConfig {
  {
    max_queued_bytes: 1024 * 1024,
    max_queued_events: 256,
    resume_queued_bytes: 512 * 1024,
    resume_queued_events: 128,
    max_local_streams: 64,
    max_active_incoming_streams: 64,
    max_active_outgoing_streams: 64,
    max_peer_bidi_streams: 64,
    max_peer_unidi_streams: 64,
    handshake_timeout_ms: 10000,
    idle_timeout_ms: 30000,
    max_datagram_sends: 64,
    execution_profile: LowLatency,
    send_buffering: false,
    datagram_receive: true,
    internal_shutdown_code: 1L,
    close_timeout_ms: 1000,
  }
}

///|
/// Reject values that cannot be handed to the native stub. The C stub only
/// performs primitive operations and returns status; all configuration
/// decisions and user-facing messages live here.
fn TransportConfig::validate(
  self : TransportConfig,
) -> Unit raise TransportError {
  if self.max_queued_bytes <= 0 || self.max_queued_events <= 0 {
    raise TransportError("transport queue limits must be positive")
  }
  if self.resume_queued_bytes < 0 ||
    self.resume_queued_bytes > self.max_queued_bytes ||
    self.resume_queued_events < 0 ||
    self.resume_queued_events > self.max_queued_events {
    raise TransportError(
      "transport resume thresholds must be within queue limits",
    )
  }
  if self.max_local_streams <= 0 ||
    self.max_active_incoming_streams <= 0 ||
    self.max_active_outgoing_streams <= 0 {
    raise TransportError("transport stream limits must be positive")
  }
  if self.max_peer_bidi_streams < 0 ||
    self.max_peer_bidi_streams > 65535 ||
    self.max_peer_unidi_streams < 0 ||
    self.max_peer_unidi_streams > 65535 {
    raise TransportError("transport peer stream limits must fit in 16 bits")
  }
  if self.handshake_timeout_ms <= 0 || self.idle_timeout_ms <= 0 {
    raise TransportError("transport timeouts must be positive")
  }
  if self.max_datagram_sends <= 0 {
    raise TransportError("transport datagram send limit must be positive")
  }
  if self.internal_shutdown_code < 0L ||
    self.internal_shutdown_code > 4611686018427387903L {
    raise TransportError("transport shutdown code must fit in a QUIC varint")
  }
  if self.close_timeout_ms <= 0 {
    raise TransportError("transport close timeout must be positive")
  }
}
