///|
/// A user-facing description of the error.
pub fn SessionError::message(self : SessionError) -> String {
  match self {
    Handshake(InvalidSetup(cause)) =>
      "SETUP is malformed or cannot be encoded: \{cause.message()}"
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
    Handshake(InvalidAuthTokenStructure) =>
      "SETUP Authorization Token structure is malformed"
    Handshake(InvalidAuthTokenAlias) =>
      "SETUP must not contain Authorization Token DELETE or USE_ALIAS"
    Track(AliasMismatch) => "Track alias does not match the request"
    Track(UnexpectedMessage) =>
      "Track message is unexpected in the current state"
    Track(IncompleteObjectStream) =>
      "Object stream ended before it was complete"
    Track(ObjectIdNotIncreasing) => "Object IDs must be strictly increasing"
    Track(ObjectStreamsStillOpen) => "Object streams are still open"
    Encoding(error) => "Cannot encode a protocol message: \{error.message()}"
    Decode(error) => error.message()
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
    UnexpectedPeerMessage =>
      "Peer message or stream is unexpected in the current state"
    DuplicatePeerStream => "Peer opened a stream ID that is already in use"
    UnexpectedStream => "Transport reported a stream the session did not expect"
    DeliveryTimeoutUnsupported =>
      "Transport does not support committed delivery and abort after FIN"
    ClockNotInitialized =>
      "Supply a monotonic Clock event before timed publisher operations"
    GroupIdExhausted => "No Group ID remains for this track"
    RequestIdExhausted => "No Request ID remains for this role"
    ObjectStreamCountExhausted =>
      "No Object stream count remains for this request"
    ObjectStreamNotReady =>
      "Object stream is still opening; retry after StreamOpened"
    ObjectPayloadLengthMismatch =>
      "Object payload length does not match its declared length"
    BufferLimitExceeded => "Session receive buffer limit exceeded"
    TooManyRequestUpdates =>
      "Peer exceeded the MAX_REQUEST_UPDATES limit on a request stream"
    AuthTokenCacheOverflow => "Authorization Token cache limit exceeded"
    DuplicateAuthTokenAlias => "Authorization Token alias is already registered"
    MalformedAuthToken => "Authorization Token is malformed"
    UnknownAuthTokenAlias => "Authorization Token alias is not registered"
    ExpiredAuthToken => "Authorization Token has expired"
    AuthTokenAliasUnacknowledged =>
      "Authorization Token alias has an unacknowledged use"
    OutboundDuplicateAuthTokenAlias =>
      "Outbound Authorization Token alias is already registered"
    OutboundUnknownAuthTokenAlias =>
      "Outbound Authorization Token alias is not registered"
    OutboundMalformedAuthToken =>
      "Outbound Authorization Token parameters are malformed"
    DatagramSendUnavailable =>
      "Datagram sending is unavailable on this transport"
    DatagramTooLarge(length, limit) =>
      "Encoded datagram is \{length} bytes, exceeding the transport limit of \{limit} bytes"
    ReservedNamespace =>
      "Track Namespace is reserved and cannot be used in a request"
    UnknownMandatoryTrackProperty(kind) =>
      "Track properties contain unsupported mandatory property \{kind}"
    InvalidTrackProperties =>
      "Track properties are malformed or contain an invalid value"
    InvalidGoAwayUri => "GOAWAY New Session URI exceeds the 8192-byte limit"
    ClientGoAwayUriNonEmpty =>
      "A client must send a zero-length GOAWAY New Session URI"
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
/// A user-facing description of a transport failure.
pub fn TransportFailure::message(self : TransportFailure) -> String {
  match self {
    Closed => "Transport is closed"
    Unavailable => "Transport is unavailable"
    QueueOverflow => "Transport queue overflowed"
    Internal => "Transport failed internally"
    Backend(code) => "Transport backend failed with code \{code}"
  }
}

///|
pub impl Show for TransportFailure with fn output(self, logger) {
  logger.write_string(self.message())
}

///|
pub extend TransportFailure with Show::{output}

///|
pub extend TransportFailure with Show::{to_string}

///|
/// A user-facing description of how the session ended.
pub fn SessionEnd::message(self : SessionEnd) -> String {
  match self {
    Local(code, reason) =>
      if reason.is_empty() {
        "Session closed locally (code \{code})"
      } else {
        "Session closed locally (code \{code}): \{@utf8.decode_lossy(reason)}"
      }
    Peer(code) => "Peer closed the session (code \{code})"
    Transport(failure) =>
      "Session ended by transport failure: \{failure.message()}"
  }
}

///|
pub impl Show for SessionEnd with fn output(self, logger) {
  logger.write_string(self.message())
}

///|
pub extend SessionEnd with Show::{output}

///|
pub extend SessionEnd with Show::{to_string}

///|
#warnings("-missing_doc")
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
    | UnexpectedMessage
    | UnexpectedPeerMessage
    | DuplicatePeerStream
    | UnexpectedStream
    | AuthTokenAliasUnacknowledged
    | OutboundDuplicateAuthTokenAlias
    | OutboundUnknownAuthTokenAlias
    | OutboundMalformedAuthToken
    | InvalidGoAwayUri
    | ClientGoAwayUriNonEmpty => State
    InvalidRequestId
    | DuplicateRequestId
    | DuplicateStream
    | UnknownStream
    | UnknownRequest
    | InvalidFetchRange
    | TrackNotPublished
    | AliasInUse
    | SubscriptionNotAccepted
    | DuplicateAuthTokenAlias
    | MalformedAuthToken
    | UnknownAuthTokenAlias
    | ExpiredAuthToken
    | PrefixOverlap
    | InvalidFilter
    | ReservedNamespace
    | UnknownMandatoryTrackProperty(_)
    | InvalidTrackProperties => Request
    BufferLimitExceeded
    | TooManyRequestUpdates
    | AuthTokenCacheOverflow
    | GroupIdExhausted
    | RequestIdExhausted
    | ObjectStreamCountExhausted
    | ObjectPayloadLengthMismatch
    | DatagramSendUnavailable
    | DatagramTooLarge(_, _) => Limit
  }
}

///|
/// The consequence the session applies when an error escapes event handling.
///
/// `Session::receive_effects` resolves `ConnectionClose` and `StreamScoped`
/// errors into actions and notices, and returns every other disposition as
/// `Err`. Methods other than `receive_effects` always return the error to
/// their caller and leave the connection unchanged; their disposition
/// describes what would happen if the same error were produced by a transport
/// event.
#derive(Debug, Eq)
pub(all) enum SessionErrorDisposition {
  /// Peer protocol violation that terminates the connection with this code.
  ConnectionClose(UInt64)
  /// Peer violation confined to the stream that produced it. `receive_effects`
  /// aborts or stops that stream and closes the connection only when the
  /// stream is the control stream or has no request route.
  StreamScoped(UInt64)
  /// Local API misuse or an unmet caller precondition.
  LocalMisuse
  /// A request-state rejection or local limit.
  RequestRejected
  /// A local encoding failure.
  EncodeFailure
}

///|
#warnings("-missing_doc")
pub fn SessionError::disposition(
  self : SessionError,
) -> SessionErrorDisposition {
  match self {
    Handshake(error) => ConnectionClose(error.close_code())
    Track(error) =>
      match error {
        AliasMismatch | IncompleteObjectStream =>
          StreamScoped(@protocol.session_error_protocol_violation)
        UnexpectedMessage | ObjectIdNotIncreasing => LocalMisuse
        ObjectStreamsStillOpen => RequestRejected
      }
    Encoding(_) => EncodeFailure
    Decode(error) =>
      match error.cause() {
        InvalidAuthTokenStructure =>
          ConnectionClose(@protocol.session_error_key_value_formatting_error)
        UnexpectedMessageType(_)
        | MalformedOptions
        | OptionTypeOverflow
        | DuplicateOption(_)
        | DuplicateParameter(_)
        | InvalidOptionValue(_)
        | OptionsOutOfOrder
        | ParametersOutOfOrder
        | MessageTooLarge
        | MalformedControlMessage
        | UnsupportedControlMessage(_)
        | UnsupportedParameter(_)
        | InvalidParameterScope(_)
        | InvalidParameterValue(_)
        | InvalidRequestOkProperties
        | InvalidFetchRange
        | InvalidEndOfTrack
        | InvalidTrackProperties
        | InvalidGoAwayUri
        | InvalidTrackName
        | InvalidSubgroup
        | InvalidFetchObject
        | InvalidDatagram
        | NestedImmutableProperties
        | DuplicateImmutableProperties
        | MalformedPriorGroupIdGap
        | MalformedPriorObjectIdGap
        | InvalidTrackPropertyValue =>
          ConnectionClose(@protocol.session_error_protocol_violation)
      }
    HandshakeNotComplete => LocalMisuse
    InvalidRequestId | DuplicateRequestId =>
      ConnectionClose(@protocol.session_error_invalid_request_id)
    DuplicateStream => LocalMisuse
    DuplicatePeerStream =>
      ConnectionClose(@protocol.session_error_protocol_violation)
    UnknownStream
    | UnknownRequest
    | SubscriptionNotAccepted
    | InvalidFetchRange =>
      StreamScoped(@protocol.session_error_protocol_violation)
    SessionDraining => RequestRejected
    SessionClosed => LocalMisuse
    TrackNotPublished => RequestRejected
    AliasInUse => ConnectionClose(@protocol.session_error_duplicate_track_alias)
    RequestUpdatePending => RequestRejected
    PrefixOverlap => RequestRejected
    InvalidFilter => RequestRejected
    ReservedNamespace => RequestRejected
    UnknownMandatoryTrackProperty(_) => RequestRejected
    InvalidTrackProperties => RequestRejected
    InvalidGoAwayUri => LocalMisuse
    ClientGoAwayUriNonEmpty => LocalMisuse
    UnexpectedMessage => LocalMisuse
    UnexpectedPeerMessage =>
      StreamScoped(@protocol.session_error_protocol_violation)
    UnexpectedStream => LocalMisuse
    ObjectStreamNotReady => LocalMisuse
    DeliveryTimeoutUnsupported => LocalMisuse
    ClockNotInitialized => LocalMisuse
    GroupIdExhausted => LocalMisuse
    RequestIdExhausted => LocalMisuse
    ObjectStreamCountExhausted => LocalMisuse
    ObjectPayloadLengthMismatch => LocalMisuse
    BufferLimitExceeded =>
      StreamScoped(@protocol.session_error_protocol_violation)
    TooManyRequestUpdates =>
      ConnectionClose(@protocol.session_error_too_many_request_updates)
    AuthTokenCacheOverflow =>
      ConnectionClose(@protocol.session_error_auth_token_cache_overflow)
    DuplicateAuthTokenAlias =>
      ConnectionClose(@protocol.session_error_duplicate_auth_token_alias)
    MalformedAuthToken =>
      ConnectionClose(@protocol.session_error_malformed_auth_token)
    UnknownAuthTokenAlias =>
      ConnectionClose(@protocol.session_error_unknown_auth_token_alias)
    ExpiredAuthToken =>
      ConnectionClose(@protocol.session_error_expired_auth_token)
    AuthTokenAliasUnacknowledged => LocalMisuse
    OutboundDuplicateAuthTokenAlias => LocalMisuse
    OutboundUnknownAuthTokenAlias => LocalMisuse
    OutboundMalformedAuthToken => LocalMisuse
    DatagramSendUnavailable => LocalMisuse
    DatagramTooLarge(_, _) => LocalMisuse
  }
}
