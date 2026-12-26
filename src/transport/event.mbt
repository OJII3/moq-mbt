///|
/// Errors from connection and server operations, distinguishing closed state,
/// queue/stream capacity, datagram limits, and backend failures.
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
}

///|
pub extend TransportError with @moonbitlang/core/debug.Debug::{to_repr}

///|
/// The direction of a stream opened by a local or remote endpoint.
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
/// Whether datagrams can be sent and the maximum payload length.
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
/// The transport-reported state of a queued datagram send.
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
/// Whether this state ends tracking of the datagram send.
pub fn DatagramSendState::is_final(self : DatagramSendState) -> Bool {
  match self {
    LostDiscarded | Acknowledged | AcknowledgedSpurious | Canceled => true
    Unknown(_) | Sent | LostSuspect => false
  }
}

///|
/// Backend-assigned identifier for one queued datagram send. The raw integer
/// representation is an implementation detail of the native transport; callers
/// keep the typed value from `Connection::send_datagram` and compare it with
/// `Event::DatagramSendStateChanged`.
#derive(Debug, Eq, Hash)
pub(all) struct DatagramSendId(Int64)

///|
/// Return the raw native datagram send identifier. Backend-facing code uses
/// this only at the FFI boundary.
pub fn DatagramSendId::to_int64(self : DatagramSendId) -> Int64 {
  self.0
}

///|
pub extend DatagramSendId with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend DatagramSendId with Eq::{equal, not_equal}

///|
fn datagram_send_state_from_code(code : Int32) -> DatagramSendState {
  match code {
    1 => Sent
    2 => LostSuspect
    3 => LostDiscarded
    4 => Acknowledged
    5 => AcknowledgedSpurious
    6 => Canceled
    _ => Unknown(code)
  }
}

///|
/// Events drained from one connection's queue; `Timeout` means no event was
/// available within the requested timeout.
#derive(Debug)
#non_exhaustive
pub(all) enum Event {
  Connected
  StreamStarted(@session.StreamId, StreamDirection)
  Data(@session.StreamId, Bytes)
  Datagram(Bytes)
  DatagramStateChanged(DatagramSendCapability)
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
  SendComplete(@session.StreamId, Bool)
  /// The peer acknowledged all stream data and the final offset.
  StreamDataCommitted(@session.StreamId)
  Closed(Int64)
  TransportClosed(Int32)
  /// The native event queue could not allocate memory. This is a genuine
  /// connection-level failure, not an event/byte limit; those limits pause
  /// receive callbacks and resume after draining.
  AllocationFailed
  Timeout
}

///|
pub extend Event with @moonbitlang/core/debug.Debug::{to_repr}
