///|
/// MsQuic execution profile requested by the native adapter.
///
/// The numeric order matches MsQuic `QUIC_EXECUTION_PROFILE`.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum ExecutionProfile {
  /// Favor latency over throughput.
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
fn ExecutionProfile::code(self : ExecutionProfile) -> Int32 {
  match self {
    LowLatency => 0
    MaxThroughput => 1
    Scavenger => 2
    RealTime => 3
  }
}

///|
/// Address family preference when a listener bind host resolves to both IPv4
/// and IPv6 addresses.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum BindAddressFamily {
  /// Prefer IPv4; fall back to IPv6 when only IPv6 resolves. Default: IPv4
  /// loopback and dual-stack peers are the common interop target, and MsQuic
  /// listeners bind one address family per listener.
  PreferIPv4
  /// Prefer IPv6; fall back to IPv4 when only IPv4 resolves.
  PreferIPv6
}

///|
pub extend BindAddressFamily with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend BindAddressFamily with Eq::{equal, not_equal}

///|
fn BindAddressFamily::code(self : BindAddressFamily) -> Int32 {
  match self {
    PreferIPv4 => 0
    PreferIPv6 => 1
  }
}

///|
let native_registration_name : Bytes = @utf8.encode(
    @protocol.native_probe_product_name,
  ) +
  b"\x00"

///|
/// Operational limits for one native QUIC connection or listener.
///
/// Exhausting `max_local_streams` or `max_active_outgoing_streams` refuses a
/// local open; exhausting `max_active_incoming_streams` drops only that peer
/// stream with `StreamDropped(ActiveStreamLimit)`. Reaching a queue limit pauses
/// receive callbacks until the queue drains to the resume thresholds. The
/// native stub forwards raw events and queue occupancy; MoonBit applies this
/// pause/resume decision.
#derive(Debug, Eq)
pub(all) struct TransportConfig {
  /// Maximum bytes queued for receive events and local pending sends. Default
  /// 1 MiB matches the browser adapter's stream event byte limit and bounds one
  /// connection's queued data while allowing a large Object chunk. A receive
  /// callback already in progress can exceed this by at most its own buffers.
  max_queued_bytes : Int32
  /// Maximum queued receive events and local pending sends. Default 256
  /// matches the browser adapter's stream event count limit.
  max_queued_events : Int32
  /// Queue byte level at which paused receive callbacks resume. Default half of
  /// `max_queued_bytes` leaves room to drain before callbacks resume.
  resume_queued_bytes : Int32
  /// Queue event count at which paused receive callbacks resume. Default half
  /// of `max_queued_events` for the same hysteresis.
  resume_queued_events : Int32
  /// Maximum raw stream handles retained in `Connection`. Exhaustion refuses a
  /// local open or drops one peer stream. Default 64 matches the browser
  /// adapter's active stream limit and bounds native memory per connection
  /// without imposing a small QUIC peer limit.
  max_local_streams : Int32
  /// Maximum peer-initiated streams the adapter keeps active. Reaching it drops
  /// the stream with `StreamDropped(ActiveStreamLimit)`. Default 64 matches the
  /// browser adapter's incoming stream limit.
  max_active_incoming_streams : Int32
  /// Maximum locally opened streams the adapter keeps active. Reaching it makes
  /// local opens wait for capacity. Default 64 matches the browser adapter's
  /// outgoing stream limit.
  max_active_outgoing_streams : Int32
  /// QUIC peer-initiated bidirectional stream limit. Default 64.
  max_peer_bidi_streams : Int32
  /// QUIC peer-initiated unidirectional stream limit. Default 64.
  max_peer_unidi_streams : Int32
  /// QUIC handshake timeout in milliseconds. Default 10 s bounds a stalled
  /// TLS/QUIC handshake while leaving room for slower interop peers.
  handshake_timeout_ms : Int32
  /// QUIC idle timeout in milliseconds. Default 30 s keeps a quiet but healthy
  /// MoQ session alive across normal request gaps without holding dead peers
  /// forever.
  idle_timeout_ms : Int32
  /// Maximum datagram sends tracked locally. Default 64 bounds per-connection
  /// datagram send buffers; datagrams are best-effort, so a small queue is
  /// preferable to unbounded memory.
  max_datagram_sends : Int32
  /// Maximum HTTP/3 / WebTransport actions queued while a transport send is
  /// retried. Default 256 bounds the adapter retry queue; when HTTP/3 queues
  /// more actions than this the adapter fails the connection closed instead of
  /// buffering without limit.
  max_pending_actions : Int32
  /// MsQuic execution profile. Default `LowLatency` favors control-message and
  /// Object-chunk latency.
  execution_profile : ExecutionProfile
  /// Whether MsQuic buffers stream sends internally. Default `false` keeps the
  /// local send-buffer lifetime under MoonBit's control (`SendCompleted`
  /// releases it).
  send_buffering : Bool
  /// Whether QUIC DATAGRAM receive callbacks are enabled. Default `true` so
  /// Object Datagrams can be received.
  datagram_receive : Bool
  /// Application error code passed to MsQuic when MoonBit decides an internal
  /// allocation failure must shut the connection down, and the code used for
  /// the forced silent shutdown requested after `close_timeout_ms` expires.
  /// Default 1; the decision itself stays in MoonBit.
  internal_shutdown_code : Int64
  /// Address family selected when a listener host resolves to both families.
  /// Default `PreferIPv4` preserves IPv4-first bind behavior.
  bind_address_family : BindAddressFamily
  /// Per-stage shutdown wait in milliseconds (default 1000) used by
  /// `Connection::poll_close` and `Connection::close`. After one
  /// `close_timeout_ms` without shutdown completion the connection requests an
  /// immediate silent shutdown, then waits up to one more `close_timeout_ms`
  /// for `SHUTDOWN_COMPLETE` before abandoning the connection context, so a
  /// stalled close takes at most twice `close_timeout_ms`.
  close_timeout_ms : Int32
}

///|
pub extend TransportConfig with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend TransportConfig with Eq::{equal, not_equal}

///|
#warnings("-missing_doc")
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
    max_pending_actions: 256,
    execution_profile: LowLatency,
    send_buffering: false,
    datagram_receive: true,
    internal_shutdown_code: 1L,
    bind_address_family: PreferIPv4,
    close_timeout_ms: 1000,
  }
}

///|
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
  if self.max_pending_actions <= 0 {
    raise TransportError("transport pending action limit must be positive")
  }
  if self.internal_shutdown_code < 0L ||
    self.internal_shutdown_code > 4611686018427387903L {
    raise TransportError("transport shutdown code must fit in a QUIC varint")
  }
  if self.close_timeout_ms <= 0 {
    raise TransportError("transport close timeout must be positive")
  }
}
