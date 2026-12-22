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
pub(all) enum Event {
  Connected
  StreamStarted(Int64, StreamDirection)
  Data(Int64, Bytes)
  Datagram(Bytes)
  DatagramStateChanged(DatagramSendCapability)
  DatagramSendStateChanged(Int64, DatagramSendState)
  StreamFinished(Int64)
  /// MsQuic reported QUIC_STREAM_EVENT_SHUTDOWN_COMPLETE for the stream.
  StreamClosed(Int64)
  StreamReset(Int64, Int64)
  SendStopped(Int64, Int64)
  /// Local send-buffer release; this is not peer acknowledgement.
  SendComplete(Int64, Bool)
  /// The peer acknowledged all stream data and the final offset.
  StreamDataCommitted(Int64)
  Closed(Int64)
  TransportClosed(Int32)
  QueueOverflow
  Timeout
}

///|
pub extend Event with @moonbitlang/core/debug.Debug::{to_repr}
