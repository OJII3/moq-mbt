///|
#warnings("-missing_doc")
#derive(Debug)
pub(all) suberror TransportError {
  TransportError(String)
  ConnectionClosed
  ServerClosed
  SendQueueFull
  SendTooLarge(Int32, Int32)
  /// The local stream table or outgoing active-stream limit is full.
  /// Adapters translate this to `Retry`, not a fatal connection error.
  StreamLimitReached
  DatagramSendUnavailable
  DatagramTooLarge(Int32, Int32)
  DatagramSendQueueFull
  DatagramSendAllocationFailed
  DatagramSendFailed(Int32)
  /// Encoding a WebTransport stream preamble or datagram prefix failed for
  /// the supplied session or stream identifier.
  WebTransportFrame(@http3.WebTransportFrameError)
}

///|
pub extend TransportError with @moonbitlang/core/debug.Debug::{to_repr}

///|
/// A user-facing description of the transport error, including the offending
/// size, status, or application error code when the error carries one.
pub fn TransportError::message(self : TransportError) -> String {
  match self {
    TransportError(message) => message
    ConnectionClosed => "Connection is closed"
    ServerClosed => "Server is closed"
    SendQueueFull => "Transport send queue is full"
    SendTooLarge(length, limit) =>
      "Stream send of \{length} bytes exceeds the transport limit of \{limit} bytes"
    StreamLimitReached => "Local stream limit reached"
    DatagramSendUnavailable =>
      "Datagram sending is unavailable on this transport"
    DatagramTooLarge(length, limit) =>
      "Encoded datagram is \{length} bytes, exceeding the transport limit of \{limit} bytes"
    DatagramSendQueueFull => "Datagram send queue is full"
    DatagramSendAllocationFailed => "Datagram send allocation failed"
    DatagramSendFailed(status) => "Datagram send failed with status \{status}"
    WebTransportFrame(error) =>
      "WebTransport frame encoding failed: \{error.message()}"
  }
}

///|
pub impl Show for TransportError with fn output(self, logger) {
  logger.write_string(self.message())
}

///|
pub extend TransportError with Show::{output}

///|
pub extend TransportError with Show::{to_string}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum StreamDirection {
  Unidirectional
  Bidirectional
}

///|
pub extend StreamDirection with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend StreamDirection with Eq::{equal, not_equal}

///|
/// Maximum payload length is in bytes.
#derive(Debug, Eq)
pub(all) struct DatagramSendCapability {
  enabled : Bool
  max_length : Int32
}

///|
pub extend DatagramSendCapability with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend DatagramSendCapability with Eq::{equal, not_equal}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum DatagramSendState {
  Unknown(Int32)
  Sent
  LostSuspect
  LostDiscarded
  Acknowledged
  AcknowledgedSpurious
  Canceled
}

///|
pub extend DatagramSendState with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend DatagramSendState with Eq::{equal, not_equal}

///|
#warnings("-missing_doc")
pub fn DatagramSendState::is_final(self : DatagramSendState) -> Bool {
  match self {
    LostDiscarded | Acknowledged | AcknowledgedSpurious | Canceled => true
    Unknown(_) | Sent | LostSuspect => false
  }
}

///|
/// Identifies one queued datagram send; compare it with
/// `Event::DatagramSendStateChanged`.
#derive(Debug, Eq, Hash)
pub(all) struct DatagramSendId(Int64)

///|
#warnings("-missing_doc")
pub fn DatagramSendId::to_int64(self : DatagramSendId) -> Int64 {
  self.0
}

///|
pub extend DatagramSendId with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend DatagramSendId with Eq::{equal, not_equal}

///|
fn datagram_send_state_from_code(code : Int32) -> DatagramSendState {
  if code == datagram_send_state_sent_code {
    Sent
  } else if code == datagram_send_state_lost_suspect_code {
    LostSuspect
  } else if code == datagram_send_state_lost_discarded_code {
    LostDiscarded
  } else if code == datagram_send_state_acknowledged_code {
    Acknowledged
  } else if code == datagram_send_state_acknowledged_spurious_code {
    AcknowledgedSpurious
  } else if code == datagram_send_state_canceled_code {
    Canceled
  } else {
    Unknown(code)
  }
}

///|
/// `Timeout` means no event was available within the requested timeout.
#derive(Debug)
#non_exhaustive
pub(all) enum Event {
  Connected
  StreamStarted(@session.StreamId, StreamDirection)
  StreamData(@session.StreamId, Bytes)
  Datagram(Bytes)
  DatagramSendCapabilityChanged(DatagramSendCapability)
  DatagramSendStateChanged(DatagramSendId, DatagramSendState)
  StreamFinished(@session.StreamId)
  /// MsQuic reported QUIC_STREAM_EVENT_SHUTDOWN_COMPLETE for the stream.
  StreamClosed(@session.StreamId)
  /// The adapter stopped one stream because a local limit was reached.
  /// Unlike `TransportClosed`, this does not end the connection.
  StreamDropped(@session.StreamId, @session.StreamDropReason)
  StreamReset(@session.StreamId, Int64)
  SendStopped(@session.StreamId, Int64)
  /// Local send-buffer release; this is not peer acknowledgement.
  SendCompleted(@session.StreamId, Bool)
  /// The peer acknowledged all stream data and the final offset.
  StreamDataCommitted(@session.StreamId)
  /// The peer initiated connection shutdown with this application error code.
  PeerClosed(Int64)
  /// The local adapter closed the connection with this application error
  /// code, for example after a local transport failure or an explicit local
  /// close. This is not a peer-initiated close.
  LocalClosed(Int64)
  /// The QUIC transport failed with this MsQuic status.
  TransportClosed(Int32)
  /// The adapter caught a transport error while reading events. This is a
  /// terminal connection failure carrying the underlying error.
  TransportFailed(TransportError)
  /// The connection finished shutting down. This is a transport lifecycle
  /// event; it does not imply that the peer closed the connection.
  ShutdownComplete
  /// The native event queue could not allocate memory. This is a genuine
  /// connection-level failure, not an event/byte limit; those limits pause
  /// receive callbacks and resume after draining.
  AllocationFailed
  Timeout
}

///|
pub extend Event with @moonbitlang/core/debug.Debug::{to_repr}
