///|
fn domain_track() -> @protocol.TrackName {
  { namespace_fields: [b"demo"], name: b"video", }
}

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
fn expect_close_code(
  error : @session.SessionError,
  expected : UInt64?,
) -> Unit raise {
  assert_eq(error.close_code(), expected)
}

///|
test "notice domain classifies each domain and preserves payloads" {
  let track = domain_track()

  let control_notice : @session.SessionNotice = HandshakeComplete({
    options: [],
  })
  let control = control_notice.domain()
  assert_eq(control, Control(HandshakeCompleteNotice({ options: [], })))

  let publish_notice : @session.SessionNotice = LocalPublishAccepted(
    RequestId(1UL),
    track,
    TrackAlias(2UL),
  )
  let publish = publish_notice.domain()
  assert_eq(
    publish,
    Publish(LocalPublishAcceptedNotice(RequestId(1UL), track, TrackAlias(2UL))),
  )
  assert_eq(publish_notice.domain(), publish)

  let subscribe_notice : @session.SessionNotice = LocalSubscribeEstablished(
    RequestId(3UL),
    TrackAlias(4UL),
  )
  assert_eq(
    subscribe_notice.domain(),
    Subscribe(LocalSubscribeEstablishedNotice(RequestId(3UL), TrackAlias(4UL))),
  )

  let subscribe_tracks_notice : @session.SessionNotice = LocalSubscribeTracksEstablished(
    RequestId(5UL),
  )
  assert_eq(
    subscribe_tracks_notice.domain(),
    SubscribeTracks(LocalSubscribeTracksEstablishedNotice(RequestId(5UL))),
  )

  let fetch_notice : @session.SessionNotice = LocalFetchEndOfTrack(
    RequestId(6UL),
  )
  assert_eq(
    fetch_notice.domain(),
    Fetch(LocalFetchEndOfTrackNotice(RequestId(6UL))),
  )

  let namespace_notice : @session.SessionNotice = LocalNamespaceWithdrawn(
    RequestId(7UL),
    StreamId(8L),
  )
  assert_eq(
    namespace_notice.domain(),
    Namespace(LocalNamespaceWithdrawnNotice(RequestId(7UL), StreamId(8L))),
  )

  let track_status_notice : @session.SessionNotice = PeerTrackStatusAccepted(
    @session.InboundRequest::new(RequestId(9UL), StreamId(10L)),
  )
  assert_eq(
    track_status_notice.domain(),
    TrackStatus(
      PeerTrackStatusAcceptedNotice(
        @session.InboundRequest::new(RequestId(9UL), StreamId(10L)),
      ),
    ),
  )

  let subgroup_notice : @session.SessionNotice = ObjectReceived(
    RequestId(11UL),
    track,
    {
      track_alias: 2UL,
      group_id: 3UL,
      subgroup_id_mode: Zero,
      publisher_priority: None,
      end_of_group: true,
      first_object: true,
      has_properties: false,
    },
    [{ object_id: 4UL, status: Normal, properties: b"", payload: b"object", }],
  )
  assert_eq(
    subgroup_notice.domain(),
    Object(
      ObjectReceivedNotice(
        RequestId(11UL),
        track,
        {
          track_alias: 2UL,
          group_id: 3UL,
          subgroup_id_mode: Zero,
          publisher_priority: None,
          end_of_group: true,
          first_object: true,
          has_properties: false,
        },
        [
          {
            object_id: 4UL,
            status: Normal,
            properties: b"",
            payload: b"object",
          },
        ],
      ),
    ),
  )

  let datagram_notice : @session.SessionNotice = ObjectDatagramReceived(
    RequestId(12UL),
    track,
    {
      track_alias: 2UL,
      group_id: 3UL,
      object_id: 4UL,
      publisher_priority: None,
      end_of_group: true,
      properties: b"",
      status: Normal,
      payload: b"datagram",
    },
  )
  assert_eq(
    datagram_notice.domain(),
    Datagram(
      ObjectDatagramReceivedNotice(RequestId(12UL), track, {
        track_alias: 2UL,
        group_id: 3UL,
        object_id: 4UL,
        publisher_priority: None,
        end_of_group: true,
        properties: b"",
        status: Normal,
        payload: b"datagram",
      }),
    ),
  )

  let stream_notice : @session.SessionNotice = StreamDropped(
    StreamId(13L),
    ActiveStreamLimit,
  )
  let stream = stream_notice.domain()
  assert_eq(
    stream,
    Stream(StreamDroppedNotice(StreamId(13L), ActiveStreamLimit)),
  )

  let lifecycle_notice : @session.SessionNotice = SessionEnded(
    Local(0UL, b"done"),
  )
  let lifecycle = lifecycle_notice.domain()
  assert_eq(lifecycle, Lifecycle(SessionEndedNotice(Local(0UL, b"done"))))

  assert_true(control != publish)
  assert_true(stream != lifecycle)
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
  expect_protocol_close_code(InvalidRequestId, Some(4UL))
  expect_protocol_close_code(DuplicateRequestId, Some(4UL))
  expect_protocol_close_code(UnexpectedMessage, Some(3UL))
  expect_protocol_close_code(BufferLimitExceeded, Some(3UL))

  expect_close_code(Handshake(InvalidServerPath), Some(0x8UL))
  expect_close_code(UnexpectedMessage, None)
  expect_close_code(InvalidRequestId, None)
}
