///|
/// Browser-side limits for one WebTransport connection.
///
/// The defaults match the native `TransportConfig` where the two surfaces
/// overlap: 1 MiB and 256 entries for receive/event queues, 64 active
/// incoming/outgoing streams, and a 10 s handshake wait. Zero has the meaning
/// documented on each field; fields that describe a queue or active-stream
/// limit use zero as "no capacity" instead of "unlimited".
#derive(Debug, Eq)
pub(all) struct WebTransportConfig {
  /// Maximum queued stream events per connection. Default 256. Zero rejects
  /// every queued stream event with `EventQueueCount` overflow.
  max_stream_events : Int32
  /// Maximum bytes queued for stream event payloads. Default 1 MiB (1024 *
  /// 1024). Zero rejects every non-empty payload with `EventQueueBytes`.
  max_stream_event_bytes : Int32
  /// Maximum concurrent local stream opens awaiting the browser promise.
  /// Default 64. Zero rejects every local open.
  max_pending_stream_opens : Int32
  /// Maximum peer-opened streams kept active. Default 64. Reaching it drops
  /// the new stream with `ActiveStreamLimit`; zero drops every peer stream.
  max_active_incoming_streams : Int32
  /// Maximum locally opened streams kept active. Default 64. Zero refuses
  /// every local open.
  max_active_outgoing_streams : Int32
  /// Maximum queued stream write operations. Default 256. Zero refuses every
  /// stream write.
  max_pending_stream_sends : Int32
  /// Maximum bytes queued for stream writes. Default 1 MiB. Zero refuses
  /// every non-empty stream write.
  max_pending_stream_send_bytes : Int32
  /// Maximum queued datagram sends. Default 64. Zero refuses every datagram
  /// send; a full send budget becomes transport `Retry`, not a failure.
  max_pending_datagram_sends : Int32
  /// Maximum bytes queued for datagram sends. Default 1 MiB. Zero refuses
  /// every non-empty datagram send.
  max_pending_datagram_send_bytes : Int32
  /// Maximum received datagrams buffered for `next_datagram`. Default 256.
  /// Reaching it emits `DatagramReceiveQueueFull` and stops the reader; zero
  /// stops on the first received datagram.
  max_pending_datagram_receives : Int32
  /// Maximum bytes of received datagrams buffered for `next_datagram`.
  /// Default 1 MiB. Zero stops on the first non-empty datagram.
  max_pending_datagram_receive_bytes : Int32
  /// Maximum wait for the WebTransport `ready` handshake before the session
  /// driver fails with `WebTransportSessionFailure::HandshakeTimeout`. Default
  /// 10000 ms matches the native handshake timeout. Zero disables the timeout.
  handshake_timeout_ms : Int32
}

///|
pub extend WebTransportConfig with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend WebTransportConfig with Eq::{equal, not_equal}

///|
/// Default browser transport limits matching the native `TransportConfig`
/// defaults where they overlap.
pub fn WebTransportConfig::default() -> WebTransportConfig {
  {
    max_stream_events: 256,
    max_stream_event_bytes: 1024 * 1024,
    max_pending_stream_opens: 64,
    max_active_incoming_streams: 64,
    max_active_outgoing_streams: 64,
    max_pending_stream_sends: 256,
    max_pending_stream_send_bytes: 1024 * 1024,
    max_pending_datagram_sends: 64,
    max_pending_datagram_send_bytes: 1024 * 1024,
    max_pending_datagram_receives: 256,
    max_pending_datagram_receive_bytes: 1024 * 1024,
    handshake_timeout_ms: 10000,
  }
}

///|
/// Normalize negative limits to zero so `WebTransportConnection::connect`
/// validates the configuration before use. Zero means "no capacity" for every
/// queue and active-stream limit, as documented on each field.
pub fn WebTransportConfig::sanitized(
  self : WebTransportConfig,
) -> WebTransportConfig {
  fn non_negative(value : Int32) -> Int32 {
    if value < 0 {
      0
    } else {
      value
    }
  }

  {
    max_stream_events: non_negative(self.max_stream_events),
    max_stream_event_bytes: non_negative(self.max_stream_event_bytes),
    max_pending_stream_opens: non_negative(self.max_pending_stream_opens),
    max_active_incoming_streams: non_negative(self.max_active_incoming_streams),
    max_active_outgoing_streams: non_negative(self.max_active_outgoing_streams),
    max_pending_stream_sends: non_negative(self.max_pending_stream_sends),
    max_pending_stream_send_bytes: non_negative(
      self.max_pending_stream_send_bytes,
    ),
    max_pending_datagram_sends: non_negative(self.max_pending_datagram_sends),
    max_pending_datagram_send_bytes: non_negative(
      self.max_pending_datagram_send_bytes,
    ),
    max_pending_datagram_receives: non_negative(
      self.max_pending_datagram_receives,
    ),
    max_pending_datagram_receive_bytes: non_negative(
      self.max_pending_datagram_receive_bytes,
    ),
    handshake_timeout_ms: non_negative(self.handshake_timeout_ms),
  }
}
