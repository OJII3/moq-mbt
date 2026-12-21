///|
/// A user-facing description of the error, including available cause details.
pub fn SessionError::message(self : SessionError) -> String {
  match self {
    Handshake(InvalidSetup(_)) => "Peer SETUP is malformed"
    Handshake(DuplicateControlStream) =>
      "Peer opened more than one control stream"
    Handshake(ControlStreamClosed) => "The control stream was closed"
    Handshake(InvalidServerPath) => "Server SETUP must not contain PATH"
    Handshake(InvalidServerAuthority) =>
      "Server SETUP must not contain AUTHORITY"
    Handshake(AlreadyCompleted) => "The handshake has already completed"
    Handshake(BufferLimitExceeded) =>
      "Control stream receive buffer limit exceeded during SETUP"
    Track(InvalidControlMessage) => "Track control message is malformed"
    Track(TrackMismatch) => "Track does not match the request"
    Track(DuplicateSubscription) => "Subscription already exists"
    Track(InvalidRequestId) => "Track request ID is invalid"
    Track(AliasMismatch) => "Track alias does not match the request"
    Track(UnexpectedMessage) =>
      "Track message is unexpected in the current state"
    Track(BufferLimitExceeded) => "Track receive buffer limit exceeded"
    Track(IncompleteObjectStream) =>
      "Object stream ended before it was complete"
    Track(ObjectIdNotIncreasing) => "Object IDs must be strictly increasing"
    Track(ObjectStreamsStillOpen) => "Object streams are still open"
    Encoding(_) => "Cannot encode a protocol message"
    HandshakeNotComplete => "The session handshake has not completed"
    InvalidRequestId => "Request ID is invalid for this operation"
    DuplicateRequestId => "Request ID has already been used"
    DuplicateStream => "Stream is already registered with this session"
    UnknownStream => "Stream is not recognized by this session"
    UnknownRequest => "Request is unknown or is not in the required state"
    InvalidFetchRange => "Fetch range is invalid for this request"
    SessionDraining => "Session is draining and cannot start new requests"
    SessionClosed => "Session is closed"
    TrackNotPublished => "The requested track has not been published"
    AliasInUse => "Track alias is already in use"
    SubscriptionNotAccepted =>
      "Subscription is not in a state that allows this operation"
    RequestUpdatePending => "A request update is already pending"
    PrefixOverlap => "Namespace prefix overlaps another active subscription"
    InvalidFilter => "Range Filter is invalid or exceeds the negotiated limit"
    UnexpectedMessage =>
      "Message or operation is unexpected in the current state"
    DeliveryTimeoutUnsupported =>
      "Transport does not support committed delivery and abort after FIN"
    ClockNotInitialized =>
      "Supply a monotonic Clock event before timed publisher operations"
    ObjectStreamNotReady =>
      "Object stream is still opening; retry after StreamOpened"
    ObjectPayloadLengthMismatch =>
      "Object payload length does not match its declared length"
    BufferLimitExceeded => "Session receive buffer limit exceeded"
    DatagramSendUnavailable =>
      "Datagram sending is unavailable on this transport"
    DatagramTooLarge(length, limit) =>
      "Encoded datagram is \{length} bytes, exceeding the transport limit of \{limit} bytes"
  }
}

///|
pub impl Show for SessionError with fn output(self, logger) {
  logger.write_string(self.message())
}

///|
pub extend SessionError with Show::{output}

///|
pub extend SessionError with Show::{to_string}

///|
/// Return a connection-close code only when carried by a handshake error.
/// Other errors may describe local API misuse or stream-level failures, so
/// their disposition requires session and event context.
pub fn SessionError::close_code(self : SessionError) -> UInt64? {
  match self {
    Handshake(error) => Some(error.close_code())
    _ => None
  }
}

///|
/// Coarse category of a `SessionError` for application error handling.
///
/// `UnexpectedMessage` is classified as `State` because it reports a message
/// or operation that is invalid for the current session or request state.
#derive(Debug, Eq)
pub(all) enum SessionErrorCategory {
  Handshake
  Track
  Encoding
  State
  Request
  Limit
}

///|
/// Return the coarse category of a session error.
pub fn SessionError::category(self : SessionError) -> SessionErrorCategory {
  match self {
    Handshake(_) => Handshake
    Track(_) => Track
    Encoding(_) => Encoding
    HandshakeNotComplete
    | SessionDraining
    | SessionClosed
    | RequestUpdatePending
    | ClockNotInitialized
    | DeliveryTimeoutUnsupported
    | ObjectStreamNotReady
    | UnexpectedMessage => State
    InvalidRequestId
    | DuplicateRequestId
    | DuplicateStream
    | UnknownStream
    | UnknownRequest
    | InvalidFetchRange
    | TrackNotPublished
    | AliasInUse
    | SubscriptionNotAccepted
    | PrefixOverlap
    | InvalidFilter => Request
    BufferLimitExceeded
    | ObjectPayloadLengthMismatch
    | DatagramSendUnavailable
    | DatagramTooLarge(_, _) => Limit
  }
}

///|
/// Return the MoQT connection-close code to use when an error returned from
/// `Session::receive` terminates the connection. Unlike `close_code`, this maps
/// every session error to a protocol close code; `close_code` keeps its
/// handshake-only compatibility behavior for local API errors.
pub fn SessionError::protocol_close_code(self : SessionError) -> UInt64? {
  match self {
    Handshake(error) => Some(error.close_code())
    InvalidRequestId | DuplicateRequestId => Some(close_invalid_request_id)
    _ => Some(close_protocol_violation)
  }
}
