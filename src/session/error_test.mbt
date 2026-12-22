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
  expect_category(Track(TrackMismatch), Track)
  expect_category(Encoding(MalformedOptions), Encoding)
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
test "session error protocol close codes map handshake, request id, and protocol errors" {
  expect_protocol_close_code(Handshake(InvalidServerPath), Some(0x8UL))
  expect_protocol_close_code(Handshake(InvalidServerAuthority), Some(0x19UL))
  expect_protocol_close_code(Handshake(MalformedPath), Some(0x9UL))
  expect_protocol_close_code(Handshake(MalformedAuthority), Some(0x1aUL))
  expect_protocol_close_code(InvalidRequestId, Some(4UL))
  expect_protocol_close_code(DuplicateRequestId, Some(4UL))
  expect_protocol_close_code(UnexpectedMessage, Some(3UL))
  expect_protocol_close_code(BufferLimitExceeded, Some(3UL))
}
