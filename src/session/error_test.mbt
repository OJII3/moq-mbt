///|
fn expect_category(
  error : @session.SessionError,
  expected : @session.SessionErrorCategory,
) -> Unit raise {
  assert_eq(error.category(), expected)
}

///|
fn expect_protocol_close_code(
  error : @session.SessionError,
  expected : UInt64?,
) -> Unit raise {
  assert_eq(error.protocol_close_code(), expected)
}

///|
test "session error category covers every variant" {
  expect_category(Handshake(InvalidServerPath), Handshake)
  expect_category(Track(AliasMismatch), Track)
  expect_category(Encoding(MalformedOptions), Encoding)
  expect_category(Decode(MalformedOptions), Encoding)
  expect_category(HandshakeNotComplete, State)
  expect_category(SessionDraining, State)
  expect_category(SessionClosed, State)
  expect_category(RequestUpdatePending, State)
  expect_category(ClockNotInitialized, State)
  expect_category(DeliveryTimeoutUnsupported, State)
  expect_category(ObjectStreamNotReady, State)
  expect_category(UnexpectedMessage, State)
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
  expect_category(BufferLimitExceeded, Limit)
  expect_category(ObjectPayloadLengthMismatch, Limit)
  expect_category(DatagramSendUnavailable, Limit)
  expect_category(DatagramTooLarge(1024, 512), Limit)
}

///|
test "session error protocol close codes map peer protocol violations" {
  expect_protocol_close_code(Handshake(InvalidServerPath), Some(0x8UL))
  expect_protocol_close_code(Handshake(InvalidServerAuthority), Some(0x19UL))
  expect_protocol_close_code(Handshake(MalformedPath), Some(0x9UL))
  expect_protocol_close_code(Handshake(MalformedAuthority), Some(0x1aUL))
  expect_protocol_close_code(InvalidRequestId, Some(4UL))
  expect_protocol_close_code(DuplicateRequestId, Some(4UL))
  expect_protocol_close_code(Decode(MalformedOptions), Some(3UL))
  expect_protocol_close_code(Decode(UnsupportedControlMessage(0x7f)), Some(3UL))
  expect_protocol_close_code(Decode(UnsupportedParameter(0x7f)), Some(3UL))
  expect_protocol_close_code(Decode(InvalidParameterScope(0x7f)), Some(3UL))
  expect_protocol_close_code(Track(AliasMismatch), Some(3UL))
  expect_protocol_close_code(Track(IncompleteObjectStream), Some(3UL))
  expect_protocol_close_code(Track(UnexpectedMessage), Some(3UL))
  expect_protocol_close_code(BufferLimitExceeded, Some(3UL))
  expect_protocol_close_code(AliasInUse, Some(3UL))
}

///|
test "local and stream-scoped session errors do not carry a close code" {
  expect_protocol_close_code(SessionClosed, None)
  expect_protocol_close_code(SessionDraining, None)
  expect_protocol_close_code(HandshakeNotComplete, None)
  expect_protocol_close_code(UnexpectedMessage, None)
  expect_protocol_close_code(UnknownRequest, None)
  expect_protocol_close_code(UnknownStream, None)
  expect_protocol_close_code(DuplicateStream, None)
  expect_protocol_close_code(SubscriptionNotAccepted, None)
  expect_protocol_close_code(RequestUpdatePending, None)
  expect_protocol_close_code(InvalidFilter, None)
  expect_protocol_close_code(InvalidFetchRange, None)
  expect_protocol_close_code(TrackNotPublished, None)
  expect_protocol_close_code(ClockNotInitialized, None)
  expect_protocol_close_code(ObjectStreamNotReady, None)
  expect_protocol_close_code(Track(ObjectIdNotIncreasing), None)
  expect_protocol_close_code(Track(ObjectStreamsStillOpen), None)
  expect_protocol_close_code(Encoding(MalformedOptions), None)
}

///|
test "decode errors preserve the codec classification and offending type" {
  let unsupported_control : @session.SessionError = Decode(
    UnsupportedControlMessage(0x7f),
  )
  assert_eq(
    unsupported_control.message(),
    "Unsupported control message type 127",
  )
  let unsupported_parameter : @session.SessionError = Decode(
    UnsupportedParameter(0x99),
  )
  assert_eq(
    unsupported_parameter.message(),
    "Unsupported message parameter type 153",
  )
  let wrong_scope : @session.SessionError = Decode(InvalidParameterScope(0x2f))
  assert_eq(
    wrong_scope.message(),
    "Message parameter 47 is not allowed in this message",
  )
  let malformed : @session.SessionError = Decode(MalformedOptions)
  assert_eq(malformed.message(), "Cannot decode a protocol message")
}
