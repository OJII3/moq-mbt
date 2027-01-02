///|
fn decode_err(cause : @protocol.CodecError) -> SessionError {
  Decode(@protocol.DecodeError::new(cause, ControlMessageField, 0))
}

///|
fn encode_err(cause : @protocol.CodecError) -> SessionError {
  Encoding(@protocol.EncodeError::new(cause))
}

///|
fn expect_category(
  error : SessionError,
  expected : SessionErrorCategory,
) -> Unit raise {
  assert_eq(error.category(), expected)
}

///|
fn expect_disposition(
  error : SessionError,
  expected : SessionErrorDisposition,
) -> Unit raise {
  assert_eq(error.disposition(), expected)
}

///|
test "session error category covers every variant" {
  expect_category(Handshake(InvalidServerPath), Handshake)
  expect_category(Track(AliasMismatch), Track)
  expect_category(encode_err(MalformedOptions), Encoding)
  expect_category(decode_err(MalformedOptions), Encoding)
  expect_category(HandshakeNotComplete, State)
  expect_category(SessionDraining, State)
  expect_category(SessionClosed, State)
  expect_category(RequestUpdatePending, State)
  expect_category(ClockNotInitialized, State)
  expect_category(DeliveryTimeoutUnsupported, State)
  expect_category(ObjectStreamNotReady, State)
  expect_category(UnexpectedMessage, State)
  expect_category(UnexpectedPeerMessage, State)
  expect_category(DuplicatePeerStream, State)
  expect_category(UnexpectedStream, State)
  expect_category(InvalidRequestId, Request)
  expect_category(DuplicateRequestId, Request)
  expect_category(DuplicateStream, Request)
  expect_category(UnknownStream, Request)
  expect_category(UnknownRequest, Request)
  expect_category(InvalidFetchRange, Request)
  expect_category(TrackNotPublished, Request)
  expect_category(AliasInUse, Request)
  expect_category(SubscriptionNotAccepted, Request)
  expect_category(PrefixOverlap, Request)
  expect_category(InvalidFilter, Request)
  expect_category(DuplicateAuthTokenAlias, Request)
  expect_category(MalformedAuthToken, Request)
  expect_category(UnknownAuthTokenAlias, Request)
  expect_category(ExpiredAuthToken, Request)
  expect_category(AuthTokenAliasUnacknowledged, State)
  expect_category(OutboundDuplicateAuthTokenAlias, State)
  expect_category(OutboundUnknownAuthTokenAlias, State)
  expect_category(OutboundMalformedAuthToken, State)
  expect_category(BufferLimitExceeded, Limit)
  expect_category(TooManyRequestUpdates, Limit)
  expect_category(AuthTokenCacheOverflow, Limit)
  expect_category(GroupIdExhausted, Limit)
  expect_category(ObjectPayloadLengthMismatch, Limit)
  expect_category(DatagramSendUnavailable, Limit)
  expect_category(DatagramTooLarge(1024, 512), Limit)
}

///|
test "connection-level errors carry the connection close code" {
  expect_disposition(Handshake(InvalidServerPath), ConnectionClose(0x8UL))
  expect_disposition(Handshake(InvalidServerAuthority), ConnectionClose(0x19UL))
  expect_disposition(Handshake(MalformedPath), ConnectionClose(0x9UL))
  expect_disposition(Handshake(MalformedAuthority), ConnectionClose(0x1aUL))
  expect_disposition(
    Handshake(InvalidAuthTokenStructure),
    ConnectionClose(0x6UL),
  )
  expect_disposition(Handshake(InvalidAuthTokenAlias), ConnectionClose(0x3UL))
  expect_disposition(InvalidRequestId, ConnectionClose(4UL))
  expect_disposition(DuplicateRequestId, ConnectionClose(4UL))
  expect_disposition(decode_err(MalformedOptions), ConnectionClose(3UL))
  expect_disposition(
    decode_err(UnsupportedControlMessage(0x7f)),
    ConnectionClose(3UL),
  )
  expect_disposition(
    decode_err(UnsupportedParameter(0x7f)),
    ConnectionClose(3UL),
  )
  expect_disposition(
    decode_err(InvalidParameterScope(0x7f)),
    ConnectionClose(3UL),
  )
  expect_disposition(AliasInUse, ConnectionClose(5UL))
  expect_disposition(DuplicatePeerStream, ConnectionClose(3UL))
  expect_disposition(TooManyRequestUpdates, ConnectionClose(0x1BUL))
  expect_disposition(
    decode_err(InvalidAuthTokenStructure),
    ConnectionClose(0x6UL),
  )
  expect_disposition(AuthTokenCacheOverflow, ConnectionClose(0x13UL))
  expect_disposition(DuplicateAuthTokenAlias, ConnectionClose(0x14UL))
  expect_disposition(MalformedAuthToken, ConnectionClose(0x16UL))
  expect_disposition(UnknownAuthTokenAlias, ConnectionClose(0x17UL))
  expect_disposition(ExpiredAuthToken, ConnectionClose(0x18UL))
}

///|
test "stream-scoped errors are handled on the failing stream" {
  expect_disposition(Track(AliasMismatch), StreamScoped(3UL))
  expect_disposition(Track(IncompleteObjectStream), StreamScoped(3UL))
  expect_disposition(UnexpectedPeerMessage, StreamScoped(3UL))
  expect_disposition(BufferLimitExceeded, StreamScoped(3UL))
  expect_disposition(UnknownRequest, StreamScoped(3UL))
  expect_disposition(UnknownStream, StreamScoped(3UL))
  expect_disposition(SubscriptionNotAccepted, StreamScoped(3UL))
  expect_disposition(InvalidFetchRange, StreamScoped(3UL))
}

///|
test "local errors reject the operation without a connection close" {
  expect_disposition(SessionClosed, LocalMisuse)
  expect_disposition(SessionDraining, RequestRejected)
  expect_disposition(HandshakeNotComplete, LocalMisuse)
  expect_disposition(UnexpectedMessage, LocalMisuse)
  expect_disposition(UnexpectedStream, LocalMisuse)
  expect_disposition(Track(UnexpectedMessage), LocalMisuse)
  expect_disposition(DuplicateStream, LocalMisuse)
  expect_disposition(RequestUpdatePending, RequestRejected)
  expect_disposition(InvalidFilter, RequestRejected)
  expect_disposition(TrackNotPublished, RequestRejected)
  expect_disposition(PrefixOverlap, RequestRejected)
  expect_disposition(ClockNotInitialized, LocalMisuse)
  expect_disposition(GroupIdExhausted, LocalMisuse)
  expect_disposition(ObjectStreamNotReady, LocalMisuse)
  expect_disposition(DeliveryTimeoutUnsupported, LocalMisuse)
  expect_disposition(Track(ObjectIdNotIncreasing), LocalMisuse)
  expect_disposition(Track(ObjectStreamsStillOpen), RequestRejected)
  expect_disposition(ObjectPayloadLengthMismatch, LocalMisuse)
  expect_disposition(AuthTokenAliasUnacknowledged, LocalMisuse)
  expect_disposition(OutboundDuplicateAuthTokenAlias, LocalMisuse)
  expect_disposition(OutboundUnknownAuthTokenAlias, LocalMisuse)
  expect_disposition(OutboundMalformedAuthToken, LocalMisuse)
  expect_disposition(DatagramSendUnavailable, LocalMisuse)
  expect_disposition(DatagramTooLarge(1024, 512), LocalMisuse)
  expect_disposition(encode_err(MalformedOptions), EncodeFailure)
}

///|
test "decode errors preserve the codec classification and offending type" {
  let unsupported_control : SessionError = decode_err(
    UnsupportedControlMessage(0x7f),
  )
  assert_eq(
    unsupported_control.message(),
    "Unsupported control message type 127 (field control message at offset 0)",
  )
  let unsupported_parameter : SessionError = decode_err(
    UnsupportedParameter(0x99),
  )
  assert_eq(
    unsupported_parameter.message(),
    "Unsupported message parameter type 153 (field control message at offset 0)",
  )
  let wrong_scope : SessionError = decode_err(InvalidParameterScope(0x2f))
  assert_eq(
    wrong_scope.message(),
    "Message parameter 47 is not allowed in this message (field control message at offset 0)",
  )
  let malformed : SessionError = decode_err(MalformedOptions)
  assert_eq(
    malformed.message(),
    "SETUP options are malformed (field control message at offset 0)",
  )
}

///|
test "encoding and setup errors include the underlying codec detail" {
  let encoding : SessionError = Encoding(
    @protocol.EncodeError::at(InvalidOptionValue(3UL), SetupOptionField, 5),
  )
  assert_eq(
    encoding.message(),
    "Cannot encode a protocol message: Invalid value for SETUP option 3 (field SETUP option at offset 5)",
  )
  let invalid_setup : SessionError = Handshake(
    InvalidSetup(@protocol.DecodeError::new(MalformedOptions, SetupField, 0)),
  )
  assert_eq(
    invalid_setup.message(),
    "SETUP is malformed or cannot be encoded: SETUP options are malformed (field SETUP at offset 0)",
  )
  assert_eq(encoding.to_string(), encoding.message())
}

///|
test "handshake errors expose user-facing messages and Show" {
  let invalid_setup = InvalidSetup(
    @protocol.DecodeError::new(MalformedOptions, SetupOptionField, 4),
  )
  assert_eq(
    invalid_setup.message(),
    "SETUP is malformed or cannot be encoded: SETUP options are malformed (field SETUP option at offset 4)",
  )
  assert_eq(invalid_setup.to_string(), invalid_setup.message())
  assert_eq(
    HandshakeError::InvalidServerPath.message(),
    "Server SETUP must not contain PATH",
  )
  assert_eq(
    HandshakeError::BufferLimitExceeded.to_string(),
    "Control stream receive buffer limit exceeded during SETUP",
  )
  assert_eq(
    SessionError::Handshake(InvalidServerPath).message(),
    HandshakeError::InvalidServerPath.message(),
  )
}

///|
test "session end and transport failure messages are user-facing" {
  assert_eq(TransportFailure::Closed.message(), "Transport is closed")
  assert_eq(
    TransportFailure::Backend(42L).message(),
    "Transport backend failed with code 42",
  )
  assert_eq(
    SessionEnd::Local(1UL, b"bye").message(),
    "Session closed locally (code 1): bye",
  )
  assert_eq(
    SessionEnd::Local(1UL, b"").message(),
    "Session closed locally (code 1)",
  )
  assert_eq(SessionEnd::Peer(7UL).message(), "Peer closed the session (code 7)")
  assert_eq(
    SessionEnd::Transport(Unavailable).message(),
    "Session ended by transport failure: Transport is unavailable",
  )
  assert_eq(
    SessionEnd::Peer(7UL).to_string(),
    "Peer closed the session (code 7)",
  )
}
