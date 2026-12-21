///|
/// Notices emitted on the control stream and during the SETUP handshake.
#derive(Debug, Eq)
pub(all) enum ControlNotice {
  HandshakeCompleteNotice(@protocol.Setup)
  ControlMessageReceivedNotice(@protocol.ControlMessage)
  ControlGoAwayReceivedNotice(Bytes, UInt64)
}

///|
/// Notices for PUBLISH and publication state.
#derive(Debug, Eq)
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
  PublishDoneNotice(RequestId, @protocol.PublishDoneMessage)
  PublishStateNotifyReceivedNotice(
    RequestId,
    @protocol.PublishStateNotifyMessage,
  )
}

///|
/// Notices for SUBSCRIBE requests and updates.
#derive(Debug, Eq)
pub(all) enum SubscribeNotice {
  LocalSubscribeEstablishedNotice(RequestId, TrackAlias)
  LocalSubscribeRejectedNotice(RequestId, @protocol.RequestErrorMessage)
  PeerSubscriptionRequestedNotice(InboundRequest, @protocol.TrackName)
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
/// Notices for SUBSCRIBE_TRACKS requests and updates.
#derive(Debug, Eq)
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
/// Notices for FETCH requests, responses, data, and updates.
#derive(Debug, Eq)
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
/// Notices for namespace publication, namespace subscription, and their
/// updates.
#derive(Debug, Eq)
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
/// Notices for TRACK_STATUS requests and responses.
#derive(Debug, Eq)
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
/// Notices for received objects and object group progress.
#derive(Debug, Eq)
pub(all) enum ObjectNotice {
  ObjectReceivedNotice(
    RequestId,
    @protocol.TrackName,
    @protocol.SubgroupHeader,
    Array[@protocol.SubgroupFrame],
  )
  ObjectStreamResetNotice(RequestId, StreamId)
  GroupFinishedNotice(RequestId, UInt64)
}

///|
/// Notices for object datagrams and datagram send outcomes.
#derive(Debug, Eq)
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
/// Notices for transport stream lifecycle and send completion.
#derive(Debug, Eq)
pub(all) enum StreamNotice {
  StreamDroppedNotice(StreamId, StreamDropReason)
  ObjectStreamSendFinishedNotice(StreamId)
  StreamSendFinishedNotice(StreamId, SendCompletion)
}

///|
/// Notices for session-level lifecycle events.
#derive(Debug, Eq)
pub(all) enum LifecycleNotice {
  RequestGoAwayReceivedNotice(RequestId, StreamId, Bytes, UInt64)
  SessionEndedNotice(SessionEnd)
}

///|
/// Typed domain view of `SessionNotice`.
///
/// Applications can call `SessionNotice::domain` to classify a notice, then
/// match only the smaller sub-enum they care about. `SessionNotice` remains the
/// flat wire-compatible enum for existing code.
#derive(Debug, Eq)
pub(all) enum SessionNoticeDomain {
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

///|
/// Classify a session notice into its domain.
pub fn SessionNotice::domain(self : SessionNotice) -> SessionNoticeDomain {
  match self {
    HandshakeComplete(v0) => Control(HandshakeCompleteNotice(v0))
    ControlMessageReceived(v0) => Control(ControlMessageReceivedNotice(v0))
    ControlGoAwayReceived(v0, v1) =>
      Control(ControlGoAwayReceivedNotice(v0, v1))
    LocalPublishAccepted(v0, v1, v2) =>
      Publish(LocalPublishAcceptedNotice(v0, v1, v2))
    LocalPublishRejected(v0, v1) => Publish(LocalPublishRejectedNotice(v0, v1))
    LocalPublishSkippedReceived(v0, v1) =>
      Publish(LocalPublishSkippedReceivedNotice(v0, v1))
    PeerPublicationRequested(v0, v1, v2, v3) =>
      Publish(PeerPublicationRequestedNotice(v0, v1, v2, v3))
    PeerPublicationAccepted(v0) => Publish(PeerPublicationAcceptedNotice(v0))
    PeerPublicationRejected(v0, v1) =>
      Publish(PeerPublicationRejectedNotice(v0, v1))
    PublishDone(v0, v1) => Publish(PublishDoneNotice(v0, v1))
    PublishStateNotifyReceived(v0, v1) =>
      Publish(PublishStateNotifyReceivedNotice(v0, v1))
    LocalSubscribeEstablished(v0, v1) =>
      Subscribe(LocalSubscribeEstablishedNotice(v0, v1))
    LocalSubscribeRejected(v0, v1) =>
      Subscribe(LocalSubscribeRejectedNotice(v0, v1))
    PeerSubscriptionRequested(v0, v1) =>
      Subscribe(PeerSubscriptionRequestedNotice(v0, v1))
    PeerSubscriptionAccepted(v0, v1) =>
      Subscribe(PeerSubscriptionAcceptedNotice(v0, v1))
    PeerSubscriptionRejected(v0) =>
      Subscribe(PeerSubscriptionRejectedNotice(v0))
    PeerSubscriptionUpdateRequested(v0, v1, v2) =>
      Subscribe(PeerSubscriptionUpdateRequestedNotice(v0, v1, v2))
    PeerSubscriptionUpdateAccepted(v0, v1) =>
      Subscribe(PeerSubscriptionUpdateAcceptedNotice(v0, v1))
    PeerSubscriptionUpdateRejected(v0, v1) =>
      Subscribe(PeerSubscriptionUpdateRejectedNotice(v0, v1))
    LocalSubscriptionUpdateAccepted(v0, v1, v2) =>
      Subscribe(LocalSubscriptionUpdateAcceptedNotice(v0, v1, v2))
    LocalSubscriptionUpdateRejected(v0, v1, v2) =>
      Subscribe(LocalSubscriptionUpdateRejectedNotice(v0, v1, v2))
    LocalSubscriptionEnded(v0, v1, v2) =>
      Subscribe(LocalSubscriptionEndedNotice(v0, v1, v2))
    PeerSubscriptionEnded(v0, v1) =>
      Subscribe(PeerSubscriptionEndedNotice(v0, v1))
    PeerSubscribeTracksRequested(v0, v1, v2) =>
      SubscribeTracks(PeerSubscribeTracksRequestedNotice(v0, v1, v2))
    PeerSubscribeTracksAccepted(v0) =>
      SubscribeTracks(PeerSubscribeTracksAcceptedNotice(v0))
    PeerSubscribeTracksRejected(v0, v1) =>
      SubscribeTracks(PeerSubscribeTracksRejectedNotice(v0, v1))
    LocalSubscribeTracksEstablished(v0) =>
      SubscribeTracks(LocalSubscribeTracksEstablishedNotice(v0))
    LocalSubscribeTracksRejected(v0, v1) =>
      SubscribeTracks(LocalSubscribeTracksRejectedNotice(v0, v1))
    PeerSubscribeTracksUpdateRequested(v0, v1) =>
      SubscribeTracks(PeerSubscribeTracksUpdateRequestedNotice(v0, v1))
    LocalSubscribeTracksUpdateAccepted(v0, v1, v2) =>
      SubscribeTracks(LocalSubscribeTracksUpdateAcceptedNotice(v0, v1, v2))
    PeerSubscribeTracksUpdateAccepted(v0, v1) =>
      SubscribeTracks(PeerSubscribeTracksUpdateAcceptedNotice(v0, v1))
    LocalSubscribeTracksUpdateRejected(v0, v1, v2) =>
      SubscribeTracks(LocalSubscribeTracksUpdateRejectedNotice(v0, v1, v2))
    PeerSubscribeTracksUpdateRejected(v0, v1) =>
      SubscribeTracks(PeerSubscribeTracksUpdateRejectedNotice(v0, v1))
    PeerFetchRequested(v0, v1, v2, v3, v4) =>
      Fetch(PeerFetchRequestedNotice(v0, v1, v2, v3, v4))
    LocalFetchAccepted(v0, v1) => Fetch(LocalFetchAcceptedNotice(v0, v1))
    PeerFetchAccepted(v0) => Fetch(PeerFetchAcceptedNotice(v0))
    LocalFetchResponseAccepted(v0, v1, v2) =>
      Fetch(LocalFetchResponseAcceptedNotice(v0, v1, v2))
    PeerFetchRejected(v0, v1) => Fetch(PeerFetchRejectedNotice(v0, v1))
    FetchObjectReceived(v0, v1) => Fetch(FetchObjectReceivedNotice(v0, v1))
    FetchRangeEnded(v0, v1) => Fetch(FetchRangeEndedNotice(v0, v1))
    LocalFetchEndOfTrack(v0) => Fetch(LocalFetchEndOfTrackNotice(v0))
    LocalFetchFinished(v0) => Fetch(LocalFetchFinishedNotice(v0))
    LocalFetchFailed(v0, v1) => Fetch(LocalFetchFailedNotice(v0, v1))
    LocalFetchCancelled(v0, v1) => Fetch(LocalFetchCancelledNotice(v0, v1))
    LocalFetchReset(v0, v1, v2) => Fetch(LocalFetchResetNotice(v0, v1, v2))
    PeerFetchReset(v0, v1, v2) => Fetch(PeerFetchResetNotice(v0, v1, v2))
    PeerFetchCancelled(v0, v1) => Fetch(PeerFetchCancelledNotice(v0, v1))
    PeerFetchUpdateRequested(v0, v1) =>
      Fetch(PeerFetchUpdateRequestedNotice(v0, v1))
    LocalFetchUpdateAccepted(v0, v1, v2) =>
      Fetch(LocalFetchUpdateAcceptedNotice(v0, v1, v2))
    LocalFetchUpdateRejected(v0, v1, v2) =>
      Fetch(LocalFetchUpdateRejectedNotice(v0, v1, v2))
    PeerFetchUpdateRejected(v0, v1) =>
      Fetch(PeerFetchUpdateRejectedNotice(v0, v1))
    PeerNamespacePublicationRequested(v0, v1, v2) =>
      Namespace(PeerNamespacePublicationRequestedNotice(v0, v1, v2))
    LocalNamespacePublicationAccepted(v0, v1) =>
      Namespace(LocalNamespacePublicationAcceptedNotice(v0, v1))
    PeerNamespacePublicationAccepted(v0) =>
      Namespace(PeerNamespacePublicationAcceptedNotice(v0))
    LocalNamespacePublicationRejected(v0, v1, v2) =>
      Namespace(LocalNamespacePublicationRejectedNotice(v0, v1, v2))
    PeerNamespacePublicationRejected(v0, v1) =>
      Namespace(PeerNamespacePublicationRejectedNotice(v0, v1))
    PeerNamespaceUpdateRequested(v0, v1) =>
      Namespace(PeerNamespaceUpdateRequestedNotice(v0, v1))
    LocalNamespaceUpdateAccepted(v0, v1, v2) =>
      Namespace(LocalNamespaceUpdateAcceptedNotice(v0, v1, v2))
    PeerNamespaceUpdateAccepted(v0, v1) =>
      Namespace(PeerNamespaceUpdateAcceptedNotice(v0, v1))
    LocalNamespaceUpdateRejected(v0, v1, v2) =>
      Namespace(LocalNamespaceUpdateRejectedNotice(v0, v1, v2))
    PeerNamespaceUpdateRejected(v0, v1) =>
      Namespace(PeerNamespaceUpdateRejectedNotice(v0, v1))
    LocalNamespaceWithdrawn(v0, v1) =>
      Namespace(LocalNamespaceWithdrawnNotice(v0, v1))
    LocalNamespaceAcceptanceRevoked(v0, v1) =>
      Namespace(LocalNamespaceAcceptanceRevokedNotice(v0, v1))
    PeerNamespaceWithdrawn(v0) => Namespace(PeerNamespaceWithdrawnNotice(v0))
    PeerNamespaceAcceptanceRevoked(v0) =>
      Namespace(PeerNamespaceAcceptanceRevokedNotice(v0))
    PeerNamespaceSubscriptionRequested(v0, v1) =>
      Namespace(PeerNamespaceSubscriptionRequestedNotice(v0, v1))
    LocalNamespaceSubscriptionEstablished(v0, v1) =>
      Namespace(LocalNamespaceSubscriptionEstablishedNotice(v0, v1))
    PeerNamespaceSubscriptionAccepted(v0) =>
      Namespace(PeerNamespaceSubscriptionAcceptedNotice(v0))
    LocalNamespaceSubscriptionRejected(v0, v1, v2) =>
      Namespace(LocalNamespaceSubscriptionRejectedNotice(v0, v1, v2))
    PeerNamespaceSubscriptionRejected(v0, v1) =>
      Namespace(PeerNamespaceSubscriptionRejectedNotice(v0, v1))
    LocalNamespaceDiscovered(v0, v1) =>
      Namespace(LocalNamespaceDiscoveredNotice(v0, v1))
    PeerNamespaceDiscovered(v0, v1) =>
      Namespace(PeerNamespaceDiscoveredNotice(v0, v1))
    LocalNamespaceNoLongerAvailable(v0, v1) =>
      Namespace(LocalNamespaceNoLongerAvailableNotice(v0, v1))
    PeerNamespaceNoLongerAvailable(v0, v1) =>
      Namespace(PeerNamespaceNoLongerAvailableNotice(v0, v1))
    LocalNamespaceSubscriptionEnded(v0, v1) =>
      Namespace(LocalNamespaceSubscriptionEndedNotice(v0, v1))
    PeerNamespaceSubscriptionEnded(v0) =>
      Namespace(PeerNamespaceSubscriptionEndedNotice(v0))
    PeerNamespaceSubscriptionUpdateRequested(v0, v1) =>
      Namespace(PeerNamespaceSubscriptionUpdateRequestedNotice(v0, v1))
    LocalNamespaceSubscriptionUpdateAccepted(v0, v1, v2) =>
      Namespace(LocalNamespaceSubscriptionUpdateAcceptedNotice(v0, v1, v2))
    PeerNamespaceSubscriptionUpdateAccepted(v0, v1) =>
      Namespace(PeerNamespaceSubscriptionUpdateAcceptedNotice(v0, v1))
    LocalNamespaceSubscriptionUpdateRejected(v0, v1, v2) =>
      Namespace(LocalNamespaceSubscriptionUpdateRejectedNotice(v0, v1, v2))
    PeerNamespaceSubscriptionUpdateRejected(v0, v1) =>
      Namespace(PeerNamespaceSubscriptionUpdateRejectedNotice(v0, v1))
    PeerTrackStatusRequested(v0, v1, v2) =>
      TrackStatus(PeerTrackStatusRequestedNotice(v0, v1, v2))
    PeerTrackStatusAccepted(v0) =>
      TrackStatus(PeerTrackStatusAcceptedNotice(v0))
    PeerTrackStatusRejected(v0, v1) =>
      TrackStatus(PeerTrackStatusRejectedNotice(v0, v1))
    LocalTrackStatusReceived(v0, v1) =>
      TrackStatus(LocalTrackStatusReceivedNotice(v0, v1))
    LocalTrackStatusRejected(v0, v1) =>
      TrackStatus(LocalTrackStatusRejectedNotice(v0, v1))
    ObjectReceived(v0, v1, v2, v3) =>
      Object(ObjectReceivedNotice(v0, v1, v2, v3))
    ObjectStreamReset(v0, v1) => Object(ObjectStreamResetNotice(v0, v1))
    GroupFinished(v0, v1) => Object(GroupFinishedNotice(v0, v1))
    ObjectDatagramReceived(v0, v1, v2) =>
      Datagram(ObjectDatagramReceivedNotice(v0, v1, v2))
    DatagramQueued(v0) => Datagram(DatagramQueuedNotice(v0))
    DatagramLocalWriteFailed(v0, v1) =>
      Datagram(DatagramLocalWriteFailedNotice(v0, v1))
    StreamDropped(v0, v1) => Stream(StreamDroppedNotice(v0, v1))
    ObjectStreamSendFinished(v0) => Stream(ObjectStreamSendFinishedNotice(v0))
    StreamSendFinished(v0, v1) => Stream(StreamSendFinishedNotice(v0, v1))
    RequestGoAwayReceived(v0, v1, v2, v3) =>
      Lifecycle(RequestGoAwayReceivedNotice(v0, v1, v2, v3))
    SessionEnded(v0) => Lifecycle(SessionEndedNotice(v0))
  }
}
