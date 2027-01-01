///|
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum ControlNotice {
  HandshakeCompleteNotice(@protocol.Setup)
  ControlMessageReceivedNotice(@protocol.ControlMessage)
  ControlGoAwayReceivedNotice(Bytes, UInt64)
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum PublishNotice {
  LocalPublishAcceptedNotice(RequestId, @protocol.TrackName, TrackAlias)
  LocalPublishRejectedNotice(RequestId, @protocol.RequestErrorMessage)
  LocalPublishSkippedReceivedNotice(RequestId, @protocol.TrackName)
  PeerPublicationRequestedNotice(
    InboundRequest,
    @protocol.TrackName,
    Array[@protocol.MessageParameter],
    Bytes,
  )
  PeerPublicationAcceptedNotice(InboundRequest)
  PeerPublicationRejectedNotice(InboundRequest, @protocol.RequestErrorMessage)
  PeerPublicationEndedNotice(InboundRequest)
  PublishDoneNotice(RequestId, @protocol.PublishDoneMessage)
  PublishStateNotifyReceivedNotice(
    RequestId,
    @protocol.PublishStateNotifyMessage,
  )
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum SubscribeNotice {
  LocalSubscribeEstablishedNotice(RequestId, TrackAlias)
  LocalSubscribeRejectedNotice(RequestId, @protocol.RequestErrorMessage)
  PeerSubscriptionRequestedNotice(
    InboundRequest,
    @protocol.TrackName,
    Array[@protocol.MessageParameter],
  )
  PeerSubscriptionAcceptedNotice(InboundRequest, TrackAlias)
  PeerSubscriptionRejectedNotice(InboundRequest)
  PeerSubscriptionUpdateRequestedNotice(
    InboundRequestUpdate,
    Array[@protocol.MessageParameter],
    Array[@protocol.MessageParameter],
  )
  PeerSubscriptionUpdateAcceptedNotice(
    InboundRequestUpdate,
    Array[@protocol.MessageParameter],
  )
  PeerSubscriptionUpdateRejectedNotice(
    InboundRequestUpdate,
    @protocol.RequestErrorMessage,
  )
  LocalSubscriptionUpdateAcceptedNotice(
    RequestId,
    RequestId,
    @protocol.RequestOkMessage,
  )
  LocalSubscriptionUpdateRejectedNotice(
    RequestId,
    RequestId,
    @protocol.RequestErrorMessage,
  )
  LocalSubscriptionEndedNotice(RequestId, StreamId, @protocol.TrackName)
  PeerSubscriptionEndedNotice(InboundRequest, @protocol.TrackName)
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum SubscribeTracksNotice {
  PeerSubscribeTracksRequestedNotice(
    InboundRequest,
    @protocol.TrackNamespace,
    Array[@protocol.MessageParameter],
  )
  PeerSubscribeTracksAcceptedNotice(InboundRequest)
  PeerSubscribeTracksRejectedNotice(
    InboundRequest,
    @protocol.RequestErrorMessage,
  )
  PeerSubscribeTracksEndedNotice(InboundRequest)
  LocalSubscribeTracksEstablishedNotice(RequestId)
  LocalSubscribeTracksRejectedNotice(RequestId, @protocol.RequestErrorMessage)
  PeerSubscribeTracksUpdateRequestedNotice(
    InboundRequestUpdate,
    @protocol.TrackNamespace,
    Array[@protocol.MessageParameter],
  )
  LocalSubscribeTracksUpdateAcceptedNotice(
    RequestId,
    RequestId,
    @protocol.RequestOkMessage,
  )
  PeerSubscribeTracksUpdateAcceptedNotice(
    InboundRequestUpdate,
    @protocol.RequestOkMessage,
  )
  LocalSubscribeTracksUpdateRejectedNotice(
    RequestId,
    RequestId,
    @protocol.RequestErrorMessage,
  )
  PeerSubscribeTracksUpdateRejectedNotice(
    InboundRequestUpdate,
    @protocol.RequestErrorMessage,
  )
}

///|
/// Bounds of a peer-initiated FETCH.
///
/// `Resolved` carries the `[start, end)` bounds fixed when the FETCH arrived.
/// `Unresolved` means the session has no local publisher for the track, so the
/// application resolves a relative `LOCATION_FILTER` from its own state.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum PeerFetchBounds {
  Resolved(@protocol.FetchLocation, @protocol.FetchLocation)
  Unresolved
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum FetchNotice {
  PeerFetchRequestedNotice(
    InboundRequest,
    @protocol.TrackName,
    PeerFetchBounds,
    Array[@protocol.MessageParameter],
  )
  LocalFetchAcceptedNotice(RequestId, StreamId)
  PeerFetchAcceptedNotice(InboundRequest)
  LocalFetchResponseAcceptedNotice(
    RequestId,
    StreamId,
    @protocol.FetchOkMessage,
  )
  PeerFetchRejectedNotice(InboundRequest, @protocol.RequestErrorMessage)
  FetchObjectReceivedNotice(RequestId, @protocol.FetchObject)
  FetchRangeEndedNotice(RequestId, @protocol.FetchRangeEnd)
  LocalFetchEndOfTrackNotice(RequestId)
  LocalFetchFinishedNotice(RequestId)
  PeerFetchFinishedNotice(RequestId)
  LocalFetchFailedNotice(RequestId, @protocol.RequestErrorMessage)
  LocalFetchCancelledNotice(RequestId, UInt64)
  LocalFetchResetNotice(RequestId, StreamId, UInt64)
  PeerFetchResetNotice(RequestId, StreamId, UInt64)
  PeerFetchCancelledNotice(InboundRequest, UInt64)
  PeerFetchUpdateRequestedNotice(
    InboundRequestUpdate,
    Array[@protocol.MessageParameter],
  )
  LocalFetchUpdateAcceptedNotice(
    RequestId,
    RequestId,
    @protocol.RequestOkMessage,
  )
  LocalFetchUpdateRejectedNotice(
    RequestId,
    RequestId,
    @protocol.RequestErrorMessage,
  )
  PeerFetchUpdateRejectedNotice(
    InboundRequestUpdate,
    @protocol.RequestErrorMessage,
  )
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum NamespaceNotice {
  PeerNamespacePublicationRequestedNotice(
    InboundRequest,
    @protocol.TrackNamespace,
    Array[@protocol.MessageParameter],
  )
  LocalNamespacePublicationAcceptedNotice(RequestId, StreamId)
  PeerNamespacePublicationAcceptedNotice(InboundRequest)
  LocalNamespacePublicationRejectedNotice(
    RequestId,
    StreamId,
    @protocol.RequestErrorMessage,
  )
  PeerNamespacePublicationRejectedNotice(
    InboundRequest,
    @protocol.RequestErrorMessage,
  )
  PeerNamespaceUpdateRequestedNotice(
    InboundRequestUpdate,
    Array[@protocol.MessageParameter],
  )
  LocalNamespaceUpdateAcceptedNotice(
    RequestId,
    RequestId,
    @protocol.RequestOkMessage,
  )
  PeerNamespaceUpdateAcceptedNotice(
    InboundRequestUpdate,
    @protocol.RequestOkMessage,
  )
  LocalNamespaceUpdateRejectedNotice(
    RequestId,
    RequestId,
    @protocol.RequestErrorMessage,
  )
  PeerNamespaceUpdateRejectedNotice(
    InboundRequestUpdate,
    @protocol.RequestErrorMessage,
  )
  LocalNamespaceWithdrawnNotice(RequestId, StreamId)
  LocalNamespaceAcceptanceRevokedNotice(RequestId, StreamId)
  PeerNamespaceWithdrawnNotice(InboundRequest)
  PeerNamespaceAcceptanceRevokedNotice(InboundRequest)
  PeerNamespaceSubscriptionRequestedNotice(
    InboundRequest,
    @protocol.TrackNamespace,
    Array[@protocol.MessageParameter],
  )
  LocalNamespaceSubscriptionEstablishedNotice(RequestId, StreamId)
  PeerNamespaceSubscriptionAcceptedNotice(InboundRequest)
  LocalNamespaceSubscriptionRejectedNotice(
    RequestId,
    StreamId,
    @protocol.RequestErrorMessage,
  )
  PeerNamespaceSubscriptionRejectedNotice(
    InboundRequest,
    @protocol.RequestErrorMessage,
  )
  LocalNamespaceDiscoveredNotice(RequestId, @protocol.TrackNamespace)
  PeerNamespaceDiscoveredNotice(InboundRequest, @protocol.TrackNamespace)
  LocalNamespaceNoLongerAvailableNotice(RequestId, @protocol.TrackNamespace)
  PeerNamespaceNoLongerAvailableNotice(InboundRequest, @protocol.TrackNamespace)
  LocalNamespaceSubscriptionEndedNotice(RequestId, StreamId)
  PeerNamespaceSubscriptionEndedNotice(InboundRequest)
  PeerNamespaceSubscriptionUpdateRequestedNotice(
    InboundRequestUpdate,
    @protocol.TrackNamespace,
    Array[@protocol.MessageParameter],
  )
  LocalNamespaceSubscriptionUpdateAcceptedNotice(
    RequestId,
    RequestId,
    @protocol.RequestOkMessage,
  )
  PeerNamespaceSubscriptionUpdateAcceptedNotice(
    InboundRequestUpdate,
    @protocol.RequestOkMessage,
  )
  LocalNamespaceSubscriptionUpdateRejectedNotice(
    RequestId,
    RequestId,
    @protocol.RequestErrorMessage,
  )
  PeerNamespaceSubscriptionUpdateRejectedNotice(
    InboundRequestUpdate,
    @protocol.RequestErrorMessage,
  )
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum TrackStatusNotice {
  PeerTrackStatusRequestedNotice(
    InboundRequest,
    @protocol.TrackName,
    Array[@protocol.MessageParameter],
  )
  PeerTrackStatusAcceptedNotice(InboundRequest)
  PeerTrackStatusRejectedNotice(InboundRequest, @protocol.RequestErrorMessage)
  LocalTrackStatusReceivedNotice(RequestId, @protocol.RequestOkMessage)
  LocalTrackStatusRejectedNotice(RequestId, @protocol.RequestErrorMessage)
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum ObjectNotice {
  ObjectReceivedNotice(
    RequestId,
    StreamId,
    @protocol.TrackName,
    @protocol.SubgroupHeader,
    Array[@protocol.SubgroupFrame],
  )
  ObjectStreamFinishedNotice(RequestId, StreamId)
  ObjectStreamResetNotice(RequestId, StreamId)
  GroupFinishedNotice(RequestId, UInt64)
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum DatagramNotice {
  ObjectDatagramReceivedNotice(
    RequestId,
    @protocol.TrackName,
    @protocol.ObjectDatagram,
  )
  DatagramQueuedNotice(DatagramToken)
  DatagramLocalWriteFailedNotice(DatagramToken, TransportFailure)
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum StreamNotice {
  StreamDroppedNotice(StreamId, StreamDropReason)
  ObjectStreamSendFinishedNotice(StreamId)
  StreamSendFinishedNotice(StreamId, SendCompletion)
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum LifecycleNotice {
  RequestGoAwayReceivedNotice(RequestId, StreamId, Bytes, UInt64)
  SessionEndedNotice(SessionEnd)
}

///|
/// How an Object was delivered: on a Subgroup stream or as an Object Datagram.
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum ObjectDeliveryMode {
  Subgroup
  Datagram
}

///|
/// Why a Track was judged malformed (Draft 22 §10.7-§10.9, §12.1).
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum MalformedTrackReason {
  /// An Object in this Subgroup used a different Publisher Priority.
  SubgroupPriorityMismatch(UInt64, UInt64)
  /// An Object ID exceeded the final Object of its Subgroup.
  ObjectIdPastSubgroupFinal(UInt64, UInt64, UInt64)
  /// A Subgroup was received on multiple streams with different finals.
  SubgroupFinalMismatch(UInt64, UInt64, UInt64, UInt64)
  /// An Object ID exceeded the final Object of its Group.
  ObjectIdPastGroupFinal(UInt64, UInt64)
  /// An Object was past the final Object of the Track.
  ObjectIdPastTrackFinal(UInt64, UInt64)
  /// The same Object was received with a different Subgroup ID, Priority,
  /// payload, or immutable data.
  DuplicateObjectDiffers(UInt64, UInt64)
  /// An Object was received with a different Delivery Mode than before.
  DeliveryModeChanged(UInt64, UInt64, ObjectDeliveryMode, ObjectDeliveryMode)
  /// Object Properties were malformed.
  InvalidObjectProperties
  /// Track Properties were malformed.
  InvalidTrackProperties
  /// Immutable Properties were nested, duplicated, or unparseable.
  InvalidImmutableProperties
  /// Prior Group ID Gap violated Draft 22 §10.8.
  InvalidPriorGroupIdGap
  /// Prior Object ID Gap violated Draft 22 §10.9.
  InvalidPriorObjectIdGap
}

///|
/// Per-track notices. A malformed Track cancels only the affected
/// subscription(s) and fetch(es) on this session; the session stays active
/// (Draft 22 §12.1).
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum TrackNotice {
  MalformedSubscriptionTrackNotice(
    RequestId,
    @protocol.TrackName,
    MalformedTrackReason,
  )
  MalformedFetchTrackNotice(
    RequestId,
    @protocol.TrackName,
    MalformedTrackReason,
  )
}

///|
/// `Local` notices report outcomes or progress for a request this session
/// started or sent; `Peer` notices report requests or updates initiated by the
/// peer. `PeerFetchResetNotice` is the exception: its `StreamId` is the reset
/// outgoing fetch data stream rather than the request stream, and its
/// `RequestId` identifies the owning fetch (including a fill fetch for a peer
/// SUBSCRIBE).
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum SessionNotice {
  Control(ControlNotice)
  Publish(PublishNotice)
  Subscribe(SubscribeNotice)
  SubscribeTracks(SubscribeTracksNotice)
  Fetch(FetchNotice)
  Namespace(NamespaceNotice)
  TrackStatus(TrackStatusNotice)
  Object(ObjectNotice)
  Datagram(DatagramNotice)
  Stream(StreamNotice)
  Lifecycle(LifecycleNotice)
  Track(TrackNotice)
}
