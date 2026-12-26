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
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum FetchNotice {
  PeerFetchRequestedNotice(
    InboundRequest,
    @protocol.TrackName,
    @protocol.FetchLocation,
    @protocol.FetchLocation,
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
/// A protocol event the session reports to the application.
///
/// Request lifecycle notices carry an explicit direction prefix: `Local`
/// notices report outcomes or progress for a request this session started or
/// sent, while `Peer` notices report requests or updates initiated by the peer.
/// Peer request lifecycle notices carry opaque `InboundRequest` /
/// `InboundRequestUpdate` tokens; pass them back to the matching accept/reject
/// API instead of reconstructing raw IDs. `PeerFetchReset` is the exception:
/// it reports a reset of an outgoing fetch data stream, so its `StreamId` is
/// the data stream rather than the request stream and its `RequestId`
/// identifies the owning fetch (including a fill fetch for a peer
/// SUBSCRIBE). Data, object, stream, handshake, and control notices keep their
/// direction-neutral names.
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
}
