///|
/// A user-facing description of the error, including available cause details.
pub fn SessionError::message(self : SessionError) -> String {
  match self {
    Handshake(InvalidSetup(_)) => "SETUP is malformed or cannot be encoded"
    Handshake(DuplicateControlStream) =>
      "Peer opened more than one control stream"
    Handshake(ControlStreamClosed) => "The control stream was closed"
    Handshake(InvalidServerPath) => "Server SETUP must not contain PATH"
    Handshake(InvalidServerAuthority) =>
      "Server SETUP must not contain AUTHORITY"
    Handshake(MalformedPath) => "Client SETUP PATH is malformed"
    Handshake(MalformedAuthority) => "Client SETUP AUTHORITY is malformed"
    Handshake(AlreadyCompleted) => "The handshake has already completed"
    Handshake(BufferLimitExceeded) =>
      "Control stream receive buffer limit exceeded during SETUP"
    Track(AliasMismatch) => "Track alias does not match the request"
    Track(UnexpectedMessage) =>
      "Track message is unexpected in the current state"
    Track(IncompleteObjectStream) =>
      "Object stream ended before it was complete"
    Track(ObjectIdNotIncreasing) => "Object IDs must be strictly increasing"
    Track(ObjectStreamsStillOpen) => "Object streams are still open"
    Encoding(_) => "Cannot encode a protocol message"
    Decode(error) =>
      match (error.classification(), error.offending_type()) {
        (UnsupportedControlMessage, Some(kind)) =>
          "Unsupported control message type \{kind}"
        (UnsupportedControlMessage, None) => "Unsupported control message type"
        (UnsupportedParameter, Some(kind)) =>
          "Unsupported message parameter type \{kind}"
        (UnsupportedParameter, None) => "Unsupported message parameter type"
        (ParameterScope, Some(kind)) =>
          "Message parameter \{kind} is not allowed in this message"
        (ParameterScope, None) =>
          "Message parameter is not allowed in this message"
        (InvalidValue, Some(kind)) =>
          "Invalid value for message element \{kind}"
        (InvalidValue, None) => "Invalid value in protocol message"
        (Ordering, Some(kind)) =>
          "Message element \{kind} is out of order or duplicated"
        (Ordering, None) => "Protocol message is out of order or duplicated"
        (TooLarge, _) => "Protocol message exceeds its size limit"
        (Malformed, _) => "Cannot decode a protocol message"
        (@protocol.CodecErrorClass::.., _) => "Cannot decode a protocol message"
      }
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
/// `UnexpectedMessage` is classified as `State` because it reports a message
/// or operation that is invalid for the current session or request state.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum SessionErrorCategory {
  Handshake
  Track
  Encoding
  State
  Request
  Limit
}

///|
#warnings("-missing_doc")
pub fn SessionError::category(self : SessionError) -> SessionErrorCategory {
  match self {
    Handshake(_) => Handshake
    Track(_) => Track
    Encoding(_) | Decode(_) => Encoding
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
/// `Session::receive` terminates the connection.
///
/// Only errors that represent a peer protocol violation carry a close code:
/// handshake failures, protocol decode failures, track protocol violations,
/// invalid or duplicate peer request IDs, receive buffer limit violations, and
/// duplicate track aliases. Local API misuse, request-state rejections,
/// encoding failures, and stream-scoped failures return `None`; callers must
/// not turn those into a protocol close code.
pub fn SessionError::protocol_close_code(self : SessionError) -> UInt64? {
  match self {
    Handshake(error) => Some(error.close_code())
    Decode(_) => Some(close_protocol_violation)
    Track(AliasMismatch)
    | Track(IncompleteObjectStream)
    | Track(UnexpectedMessage) => Some(close_protocol_violation)
    InvalidRequestId | DuplicateRequestId => Some(close_invalid_request_id)
    BufferLimitExceeded | AliasInUse => Some(close_protocol_violation)
    _ => None
  }
}
