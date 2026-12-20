///|
/// Identifies a request. Request IDs, Stream IDs, and Track Aliases are
/// separate namespaces even when their numeric values happen to coincide.
#derive(Debug, Eq, Hash)
pub(all) struct RequestId(UInt64)

///|
/// Return the numeric request ID used on the wire.
pub fn RequestId::to_uint64(self : RequestId) -> UInt64 {
  self.0
}

///|
/// Identifies a transport stream owned by the session.
#derive(Debug, Eq, Hash)
pub(all) struct StreamId(Int64)

///|
/// Return the transport stream identifier.
pub fn StreamId::to_int64(self : StreamId) -> Int64 {
  self.0
}

///|
/// Identifies a track within a session's Track Alias namespace.
#derive(Debug, Eq, Hash)
pub(all) struct TrackAlias(UInt64)

///|
/// Session-local token for an outgoing Object stream that is pending open or
/// already opened. It is distinct from the transport `StreamId`.
#derive(Debug, Eq, Hash)
pub(all) struct ObjectStreamToken(UInt64)

///|
/// Return the numeric object-stream token.
pub fn ObjectStreamToken::to_uint64(self : ObjectStreamToken) -> UInt64 {
  self.0
}

///|
/// Token returned by an Object Datagram send. Notices and completion events
/// referring to that send carry the same token.
#derive(Debug, Eq, Hash)
pub(all) struct DatagramToken(UInt64)

///|
/// Return the numeric datagram token.
pub fn DatagramToken::to_uint64(self : DatagramToken) -> UInt64 {
  self.0
}

///|
/// Opaque token identifying a peer-initiated request by its Request ID and
/// request stream. Pass the token from a `Peer...Requested` notice back to the
/// matching accept or reject method; its fields stay private so callers use
/// `request_id()` and `stream()` to inspect them.
#derive(Debug, Eq, Hash)
pub struct InboundRequest {
  request_id : RequestId
  stream : StreamId
}

///|
/// Construct a token for a peer-initiated request.
pub fn InboundRequest::new(
  request_id : RequestId,
  stream : StreamId,
) -> InboundRequest {
  { request_id, stream, }
}

///|
/// The Request ID carried by the peer request.
pub fn InboundRequest::request_id(self : InboundRequest) -> RequestId {
  self.request_id
}

///|
/// The request stream carrying the peer request.
pub fn InboundRequest::stream(self : InboundRequest) -> StreamId {
  self.stream
}

///|
/// Opaque token identifying a peer-initiated REQUEST_UPDATE by its request,
/// update Request ID, and request stream.
#derive(Debug, Eq, Hash)
pub struct InboundRequestUpdate {
  request_id : RequestId
  update_id : RequestId
  stream : StreamId
}

///|
/// Construct a token for a peer-initiated request update.
pub fn InboundRequestUpdate::new(
  request_id : RequestId,
  update_id : RequestId,
  stream : StreamId,
) -> InboundRequestUpdate {
  { request_id, update_id, stream, }
}

///|
/// The Request ID of the updated request.
pub fn InboundRequestUpdate::request_id(
  self : InboundRequestUpdate,
) -> RequestId {
  self.request_id
}

///|
/// The Request ID of the update itself.
pub fn InboundRequestUpdate::update_id(
  self : InboundRequestUpdate,
) -> RequestId {
  self.update_id
}

///|
/// The request stream carrying the update.
pub fn InboundRequestUpdate::stream(self : InboundRequestUpdate) -> StreamId {
  self.stream
}

///|
/// Return the alias value used by track data streams.
pub fn TrackAlias::to_uint64(self : TrackAlias) -> UInt64 {
  self.0
}

///|
/// Whether a local stream is unidirectional or bidirectional.
#derive(Debug, Eq)
pub(all) enum StreamDirection {
  Unidirectional
  Bidirectional
}

///|
/// Why the session opened a local stream.
#derive(Debug, Eq)
pub(all) enum StreamPurpose {
  Control
  /// A request stream. `Object` carries the session-local object-stream token.
  Request(RequestId)
  Object(ObjectStreamToken)
  FetchData(RequestId)
}

///|
/// Why the transport discarded a stream without a peer reset. The session
/// releases only that stream's state; a control stream still ends the session.
#derive(Debug, Eq)
pub(all) enum StreamDropReason {
  EventQueueCount
  EventQueueBytes
  ActiveStreamLimit
}

///|
/// The lifecycle state of a session.
#derive(Debug, Eq)
pub(all) enum SessionState {
  Active
  Draining
  Closed
}

///|
/// Why a transport operation failed or could not continue. `Backend` carries
/// a real backend-specific numeric status, such as a MsQuic status code.
#derive(Debug, Eq)
pub(all) enum TransportFailure {
  Closed
  Unavailable
  QueueOverflow
  Internal
  Backend(Int64)
}

///|
/// How a session ended.
#derive(Debug, Eq)
pub(all) enum SessionEnd {
  Local(UInt64, Bytes)
  Peer(UInt64)
  Transport(TransportFailure)
}

///|
/// How a local stream send ended.
#derive(Debug, Eq)
pub(all) enum SendCompletion {
  Sent
  Reset
}

///|
/// Identity of a timed queued action whose deadline passed while it was waiting
/// for transport acceptance. The driver reports this neutral identity without
/// deciding protocol-level cancellation or cleanup behavior.
#derive(Debug, Eq)
pub(all) enum TimedActionId {
  StreamSend(StreamId)
  DatagramSend(DatagramToken)
}

///|
/// `SendCompleted` means the backend's send operation has completed. The
/// completion point is backend-specific: Web Streams can report local write
/// and FIN completion, while a QUIC backend may report a stronger signal.
/// The common session contract does not promise peer receipt or QUIC ACK.
/// `Clock` values are monotonic milliseconds. Raw Sans-I/O sessions without an
/// installed clock source require a fresh Clock event before timed publisher
/// operations; `SessionDriver` supplies it from its shared monotonic clock.
/// `StreamDataCommitted` is a transport acknowledgement covering all stream
/// data and FIN; local write completion alone must not produce this event.
#derive(Debug, Eq)
pub(all) enum SessionEvent {
  InboundStreamStarted(StreamId, StreamDirection)
  StreamData(StreamId, Bytes)
  DatagramReceived(Bytes)
  DatagramSendCapabilityChanged(enabled~ : Bool, max_length~ : Int32)
  StreamOpened(StreamPurpose, StreamId)
  InboundStreamFinished(StreamId)
  StreamReset(StreamId, UInt64)
  SendStopped(StreamId, UInt64)
  SendCompleted(StreamId, SendCompletion)
  StreamDataCommitted(StreamId)
  DatagramSendComplete(DatagramToken)
  DatagramSendFailed(DatagramToken, TransportFailure)
  ActionDeadlineExpired(TimedActionId)
  Clock(UInt64)
  PeerClosed(UInt64)
  /// The adapter stopped reading this stream because a local limit was
  /// exceeded. Unlike `TransportFailed`, this does not end the session.
  StreamDropped(StreamId, StreamDropReason)
  TransportFailed(TransportFailure)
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
pub(all) enum SessionNotice {
  HandshakeComplete(@protocol.Setup)
  ControlMessageReceived(@protocol.ControlMessage)
  LocalPublishAccepted(RequestId, @protocol.TrackName, TrackAlias)
  LocalPublishRejected(RequestId, @protocol.RequestErrorMessage)
  LocalSubscribeEstablished(RequestId, TrackAlias)
  LocalSubscribeRejected(RequestId, @protocol.RequestErrorMessage)
  PeerSubscriptionRequested(InboundRequest, @protocol.TrackName)
  PeerFetchRequested(
    InboundRequest,
    @protocol.TrackName,
    @protocol.FetchLocation,
    @protocol.FetchLocation,
    Array[@protocol.MessageParameter],
  )
  LocalFetchAccepted(RequestId, StreamId)
  PeerFetchAccepted(InboundRequest)
  LocalFetchResponseAccepted(RequestId, StreamId, @protocol.FetchOkMessage)
  PeerFetchRejected(InboundRequest, @protocol.RequestErrorMessage)
  FetchObjectReceived(RequestId, @protocol.FetchObject)
  FetchRangeEnded(RequestId, @protocol.FetchRangeEnd)
  LocalFetchEndOfTrack(RequestId)
  LocalFetchFinished(RequestId)
  LocalFetchFailed(RequestId, @protocol.RequestErrorMessage)
  LocalFetchCancelled(RequestId, UInt64)
  LocalFetchReset(RequestId, StreamId, UInt64)
  PeerFetchReset(RequestId, StreamId, UInt64)
  PeerFetchCancelled(InboundRequest, UInt64)
  PeerSubscriptionUpdateRequested(
    InboundRequestUpdate,
    Array[@protocol.MessageParameter],
    Array[@protocol.MessageParameter],
  )
  PeerSubscriptionUpdateAccepted(
    InboundRequestUpdate,
    Array[@protocol.MessageParameter],
  )
  PeerSubscriptionUpdateRejected(
    InboundRequestUpdate,
    @protocol.RequestErrorMessage,
  )
  PeerFetchUpdateRequested(
    InboundRequestUpdate,
    Array[@protocol.MessageParameter],
  )
  LocalFetchUpdateAccepted(RequestId, RequestId, @protocol.RequestOkMessage)
  LocalFetchUpdateRejected(RequestId, RequestId, @protocol.RequestErrorMessage)
  PeerFetchUpdateRejected(InboundRequestUpdate, @protocol.RequestErrorMessage)
  PeerNamespacePublicationRequested(
    InboundRequest,
    @protocol.TrackNamespace,
    Array[@protocol.MessageParameter],
  )
  LocalNamespacePublicationAccepted(RequestId, StreamId)
  PeerNamespacePublicationAccepted(InboundRequest)
  LocalNamespacePublicationRejected(
    RequestId,
    StreamId,
    @protocol.RequestErrorMessage,
  )
  PeerNamespacePublicationRejected(
    InboundRequest,
    @protocol.RequestErrorMessage,
  )
  PeerNamespaceUpdateRequested(
    InboundRequestUpdate,
    Array[@protocol.MessageParameter],
  )
  LocalNamespaceUpdateAccepted(RequestId, RequestId, @protocol.RequestOkMessage)
  PeerNamespaceUpdateAccepted(InboundRequestUpdate, @protocol.RequestOkMessage)
  LocalNamespaceUpdateRejected(
    RequestId,
    RequestId,
    @protocol.RequestErrorMessage,
  )
  PeerNamespaceUpdateRejected(
    InboundRequestUpdate,
    @protocol.RequestErrorMessage,
  )
  LocalNamespaceWithdrawn(RequestId, StreamId)
  LocalNamespaceAcceptanceRevoked(RequestId, StreamId)
  PeerNamespaceWithdrawn(InboundRequest)
  PeerNamespaceAcceptanceRevoked(InboundRequest)
  PeerNamespaceSubscriptionRequested(InboundRequest, @protocol.TrackNamespace)
  LocalNamespaceSubscriptionEstablished(RequestId, StreamId)
  PeerNamespaceSubscriptionAccepted(InboundRequest)
  LocalNamespaceSubscriptionRejected(
    RequestId,
    StreamId,
    @protocol.RequestErrorMessage,
  )
  PeerNamespaceSubscriptionRejected(
    InboundRequest,
    @protocol.RequestErrorMessage,
  )
  LocalNamespaceDiscovered(RequestId, @protocol.TrackNamespace)
  PeerNamespaceDiscovered(InboundRequest, @protocol.TrackNamespace)
  LocalNamespaceNoLongerAvailable(RequestId, @protocol.TrackNamespace)
  PeerNamespaceNoLongerAvailable(InboundRequest, @protocol.TrackNamespace)
  LocalNamespaceSubscriptionEnded(RequestId, StreamId)
  PeerNamespaceSubscriptionEnded(InboundRequest)
  PeerNamespaceSubscriptionUpdateRequested(
    InboundRequestUpdate,
    @protocol.TrackNamespace,
  )
  LocalNamespaceSubscriptionUpdateAccepted(
    RequestId,
    RequestId,
    @protocol.RequestOkMessage,
  )
  PeerNamespaceSubscriptionUpdateAccepted(
    InboundRequestUpdate,
    @protocol.RequestOkMessage,
  )
  LocalNamespaceSubscriptionUpdateRejected(
    RequestId,
    RequestId,
    @protocol.RequestErrorMessage,
  )
  PeerNamespaceSubscriptionUpdateRejected(
    InboundRequestUpdate,
    @protocol.RequestErrorMessage,
  )
  PeerTrackStatusRequested(
    InboundRequest,
    @protocol.TrackName,
    Array[@protocol.MessageParameter],
  )
  PeerTrackStatusAccepted(InboundRequest)
  PeerTrackStatusRejected(InboundRequest, @protocol.RequestErrorMessage)
  LocalTrackStatusReceived(RequestId, @protocol.RequestOkMessage)
  LocalTrackStatusRejected(RequestId, @protocol.RequestErrorMessage)
  PeerSubscribeTracksRequested(
    InboundRequest,
    @protocol.TrackNamespace,
    Array[@protocol.MessageParameter],
  )
  PeerSubscribeTracksAccepted(InboundRequest)
  PeerSubscribeTracksRejected(InboundRequest, @protocol.RequestErrorMessage)
  LocalSubscribeTracksEstablished(RequestId)
  LocalSubscribeTracksRejected(RequestId, @protocol.RequestErrorMessage)
  PeerSubscribeTracksUpdateRequested(
    InboundRequestUpdate,
    @protocol.TrackNamespace,
  )
  LocalSubscribeTracksUpdateAccepted(
    RequestId,
    RequestId,
    @protocol.RequestOkMessage,
  )
  PeerSubscribeTracksUpdateAccepted(
    InboundRequestUpdate,
    @protocol.RequestOkMessage,
  )
  LocalSubscribeTracksUpdateRejected(
    RequestId,
    RequestId,
    @protocol.RequestErrorMessage,
  )
  PeerSubscribeTracksUpdateRejected(
    InboundRequestUpdate,
    @protocol.RequestErrorMessage,
  )
  LocalPublishSkippedReceived(RequestId, @protocol.TrackName)
  PeerPublicationRequested(
    InboundRequest,
    @protocol.TrackName,
    Array[@protocol.MessageParameter],
    Bytes,
  )
  PeerPublicationAccepted(InboundRequest)
  PeerPublicationRejected(InboundRequest, @protocol.RequestErrorMessage)
  PeerSubscriptionAccepted(InboundRequest, TrackAlias)
  PeerSubscriptionRejected(InboundRequest)
  LocalSubscriptionUpdateAccepted(
    RequestId,
    RequestId,
    @protocol.RequestOkMessage,
  )
  LocalSubscriptionUpdateRejected(
    RequestId,
    RequestId,
    @protocol.RequestErrorMessage,
  )
  LocalSubscriptionEnded(RequestId, StreamId, @protocol.TrackName)
  PeerSubscriptionEnded(InboundRequest, @protocol.TrackName)
  ObjectReceived(
    RequestId,
    @protocol.TrackName,
    @protocol.SubgroupHeader,
    Array[@protocol.SubgroupFrame],
  )
  ObjectDatagramReceived(
    RequestId,
    @protocol.TrackName,
    @protocol.ObjectDatagram,
  )
  ObjectStreamReset(RequestId, StreamId)
  StreamDropped(StreamId, StreamDropReason)
  ObjectStreamSendFinished(StreamId)
  GroupFinished(RequestId, UInt64)
  PublishDone(RequestId, @protocol.PublishDoneMessage)
  StreamSendFinished(StreamId, SendCompletion)
  DatagramQueued(DatagramToken)
  DatagramLocalWriteFailed(DatagramToken, TransportFailure)
  ControlGoAwayReceived(Bytes, UInt64)
  PublishStateNotifyReceived(RequestId, @protocol.PublishStateNotifyMessage)
  RequestGoAwayReceived(RequestId, StreamId, Bytes, UInt64)
  SessionEnded(SessionEnd)
}

///|
/// A transport operation the session asks the adapter to perform.
#derive(Debug, Eq)
pub(all) enum SessionAction {
  OpenStream(StreamDirection, StreamPurpose)
  SendChunk(StreamId, Bytes)
  SendObjectChunk(StreamId, Bytes, UInt64)
  SendFin(StreamId, Bytes)
  SendDatagram(DatagramToken, Bytes)
  SendObjectDatagram(DatagramToken, Bytes, UInt64)
  AbortSend(StreamId, UInt64)
  StopReceiving(StreamId, UInt64)
  CloseConnection(UInt64, Bytes)
}

///|
/// An error returned by session operations.
#derive(Debug, Eq)
pub(all) enum SessionError {
  Handshake(HandshakeError)
  Track(TrackSessionError)
  Encoding(@protocol.CodecError)
  HandshakeNotComplete
  InvalidRequestId
  DuplicateRequestId
  DuplicateStream
  UnknownStream
  UnknownRequest
  InvalidFetchRange
  SessionDraining
  SessionClosed
  TrackNotPublished
  AliasInUse
  SubscriptionNotAccepted
  RequestUpdatePending
  PrefixOverlap
  InvalidFilter
  UnexpectedMessage
  ObjectStreamNotReady
  DeliveryTimeoutUnsupported
  ClockNotInitialized
  ObjectPayloadLengthMismatch
  BufferLimitExceeded
  DatagramSendUnavailable
  DatagramTooLarge(Int32, Int32)
}

///|
priv enum InboundStreamKind {
  Control
  Request
  Subgroup
  FetchData
  Padding
  Discarded
}

///|
/// Role-neutral Draft 22 Sans-I/O protocol session. It owns requests, subscriptions, Object
/// streams, and track aliases; transport references remain opaque.
///
/// Public operations return only transport actions. Application notices are
/// queued separately and must be drained with `take_notices` after operations
/// that can emit them. `SessionDriver` drains the queue automatically.
struct Session {
  handshake : ClientHandshake
  mut started : Bool
  mut ready : Bool
  mut state : SessionState
  mut desired_subscriptions : Array[DesiredSubscription]
  mut outbound_control_stream : StreamId?
  mut next_request_id : UInt64
  mut next_object_token : UInt64
  mut next_datagram_token : UInt64
  mut next_track_alias : UInt64
  mut peer_control_stream : StreamId?
  control_buffer : ByteQueue
  mut control_goaway_sent : Bool
  mut control_goaway_received : Bool
  mut peer_goaway_boundary : UInt64?
  mut control_goaway_deadline : UInt64?
  mut now_ms : UInt64
  mut clock_initialized : Bool
  mut clock_source : (() -> UInt64)?
  local_max_filter_ranges : UInt64
  mut peer_max_filter_ranges : UInt64
  request_goaway_streams : Map[StreamId, Bool]
  request_goaway_deadlines : Map[StreamId, UInt64]
  pending_sends : Map[StreamId, UInt64]
  pending_datagram_sends : Map[DatagramToken, Bool]
  mut datagram_send_enabled : Bool
  mut max_datagram_length : Int32
  inbound_stream_kinds : Map[StreamId, InboundStreamKind]
  inbound_unclassified_buffers : Map[StreamId, ByteQueue]
  requests : Map[RequestId, ClientRequest]
  fetches : Map[RequestId, ClientFetch]
  inbound_fetch_streams : Map[StreamId, InboundFetchDataStream]
  inbound_fetch_request_ids : Map[RequestId, StreamId]
  outgoing_fetch_streams : Map[StreamId, OutgoingFetchDataStream]
  request_stream_routes : Map[StreamId, RequestStreamOwner]
  inbound_buffers : Map[StreamId, ByteQueue]
  inbound_subscriptions : Map[StreamId, InboundSubscription]
  peer_request_ids : Map[RequestId, StreamId]
  namespace_requests : Map[RequestId, NamespaceRequest]
  namespace_subscriptions : Map[RequestId, NamespaceSubscription]
  track_status_requests : Map[RequestId, TrackStatusRequest]
  inbound_track_status : Map[StreamId, InboundTrackStatus]
  subscribe_tracks_requests : Map[RequestId, SubscribeTracksRequest]
  inbound_subscribe_tracks : Map[StreamId, InboundSubscribeTracks]
  inbound_namespace_subscriptions : Map[StreamId, InboundNamespaceSubscription]
  application_namespaces : Array[@protocol.TrackNamespace]
  largest_published_locations : Map[RequestId, (UInt64, UInt64)]
  aliases : Map[TrackAlias, RequestId]
  incoming_object_streams : Map[StreamId, IncomingObjectStream]
  published_subscriptions : Map[StreamId, PublishedSubscription]
  ignored_object_streams : Map[StreamId, IgnoredObjectStream]
  pending_object_streams : Map[ObjectStreamToken, PendingObjectStream]
  outgoing_object_streams : Map[StreamId, OutgoingObjectStream]
  group_streams : Map[ObjectStreamToken, StreamId]
  config : SessionConfig
  closed_request_stream_routes : Array[StreamId]
  mut stream_committed_supported : Bool
  mut abort_after_fin_supported : Bool
  mut notices : Array[SessionNotice]
}

///|
/// Create a session that restores these desired track subscriptions after
/// SETUP completes. Each restored request receives a fresh request ID.
/// Pass an empty list or omit the argument to start without restored
/// subscriptions. `config` centralizes buffer limits and closed request-stream
/// route tombstone retention; omit it for `SessionConfig::default()`.
pub fn Session::new(
  version : Version,
  setup : @protocol.Setup,
  desired_subscriptions~ : Array[DesiredSubscription] = [],
  config~ : SessionConfig = SessionConfig::default(),
) -> Result[Session, @protocol.CodecError] {
  match ClientHandshake::new(version, setup) {
    Err(error) => Err(error)
    Ok(handshake) =>
      Ok({
        handshake,
        config,
        closed_request_stream_routes: [],
        stream_committed_supported: false,
        abort_after_fin_supported: false,
        notices: [],
        started: false,
        ready: false,
        state: Active,
        desired_subscriptions: copy_desired_subscriptions(desired_subscriptions),
        outbound_control_stream: None,
        next_request_id: 0UL,
        next_object_token: 0UL,
        next_datagram_token: 0UL,
        next_track_alias: 1UL,
        peer_control_stream: None,
        control_buffer: ByteQueue::new(),
        control_goaway_sent: false,
        control_goaway_received: false,
        peer_goaway_boundary: None,
        control_goaway_deadline: None,
        now_ms: 0UL,
        clock_initialized: false,
        clock_source: None,
        local_max_filter_ranges: setup_max_filter_ranges(setup),
        peer_max_filter_ranges: 0UL,
        request_goaway_streams: {},
        request_goaway_deadlines: {},
        pending_sends: {},
        pending_datagram_sends: {},
        datagram_send_enabled: false,
        max_datagram_length: 0,
        inbound_stream_kinds: {},
        inbound_unclassified_buffers: {},
        requests: {},
        fetches: {},
        inbound_fetch_streams: {},
        inbound_fetch_request_ids: {},
        outgoing_fetch_streams: {},
        request_stream_routes: {},
        inbound_buffers: {},
        inbound_subscriptions: {},
        peer_request_ids: {},
        namespace_requests: {},
        namespace_subscriptions: {},
        track_status_requests: {},
        inbound_track_status: {},
        subscribe_tracks_requests: {},
        inbound_subscribe_tracks: {},
        inbound_namespace_subscriptions: {},
        application_namespaces: [],
        largest_published_locations: {},
        aliases: {},
        incoming_object_streams: {},
        published_subscriptions: {},
        ignored_object_streams: {},
        pending_object_streams: {},
        outgoing_object_streams: {},
        group_streams: {},
      })
  }
}

///|
/// Ask the adapter to open the local unidirectional control stream. Notices
/// emitted by session operations are drained separately with `take_notices`.
pub fn Session::start(
  self : Session,
) -> Result[Array[SessionAction], SessionError] {
  if self.state == Closed {
    return Err(SessionClosed)
  }
  if self.started {
    return Err(UnexpectedMessage)
  }
  self.started = true
  Ok([OpenStream(Unidirectional, Control)])
}

///|
/// Apply one transport event to the session and return the transport actions
/// it produces. Notices emitted while handling the event are queued; call
/// `take_notices` to retrieve them (or use `SessionDriver`, which drains them
/// automatically). Protocol violations are converted into terminal actions
/// and notices rather than returned as errors.
pub fn Session::receive(
  self : Session,
  event : SessionEvent,
) -> Result[Array[SessionAction], SessionError] {
  if self.state == Closed {
    return Ok([])
  }
  let notice_start = self.notices.length()
  let result = match event {
    InboundStreamStarted(stream, direction) =>
      if self.inbound_stream_kinds.get(stream) is Some(_) ||
        self.inbound_unclassified_buffers.get(stream) is Some(_) ||
        self.inbound_buffers.get(stream) is Some(_) ||
        self.inbound_fetch_streams.get(stream) is Some(_) ||
        self.request_stream_exists(stream) ||
        self.incoming_object_streams.get(stream) is Some(_) {
        Err(DuplicateStream)
      } else {
        match direction {
          Bidirectional => {
            self.inbound_stream_kinds[stream] = Request
            self.inbound_buffers[stream] = ByteQueue::new()
          }
          Unidirectional =>
            self.inbound_unclassified_buffers[stream] = ByteQueue::new()
        }
        Ok([])
      }
    StreamData(stream, bytes) => self.receive_stream_data(stream, bytes)
    DatagramReceived(bytes) => self.receive_object_datagram(bytes)
    DatagramSendCapabilityChanged(enabled~, max_length~) => {
      self.datagram_send_enabled = enabled
      self.max_datagram_length = max_length
      Ok([])
    }
    StreamOpened(purpose, stream) => self.stream_opened(purpose, stream)
    InboundStreamFinished(stream) => self.stream_finished(stream)
    StreamReset(stream, code) => self.stream_reset(stream, code)
    SendStopped(stream, code) => self.receive_send_stopped(stream, code)
    SendCompleted(stream, completion) => {
      self.note_send_complete(stream)
      self.send_complete(stream, completion)
    }
    StreamDataCommitted(stream) => self.object_stream_committed(stream)
    DatagramSendComplete(token) => {
      self.pending_datagram_sends.remove(token)
      Ok([])
    }
    DatagramSendFailed(token, status) => {
      self.pending_datagram_sends.remove(token)
      self.emit_notice(DatagramLocalWriteFailed(token, status))
      Ok([])
    }
    ActionDeadlineExpired(StreamSend(stream)) =>
      self.receive_send_stopped(stream, delivery_timeout_error_code)
    ActionDeadlineExpired(DatagramSend(token)) => {
      self.pending_datagram_sends.remove(token)
      Ok([])
    }
    Clock(now_ms) => Ok(self.clock(now_ms))
    PeerClosed(code) => Ok(self.end_session(Peer(code), None, b""))
    StreamDropped(stream, reason) => self.stream_dropped(stream, reason)
    TransportFailed(status) =>
      Ok(self.end_session(Transport(status), None, b""))
  }
  match result {
    Ok(actions) => Ok(self.finish_actions(actions))
    Err(error) => {
      self.rollback_notices(notice_start)
      match self.protocol_error_actions(event, error) {
        Some(actions) => Ok(self.finish_actions(actions))
        None => Err(error)
      }
    }
  }
}

///|
/// Apply a local stream send stop. A peer STOP_SENDING and a delivery-timeout
/// expiry share this stream-scoped transition; the session owns the timeout
/// error code and resulting actions and notices.
fn Session::receive_send_stopped(
  self : Session,
  stream : StreamId,
  code : UInt64,
) -> Result[Array[SessionAction], SessionError] {
  if self.outbound_control_stream == Some(stream) {
    Err(Handshake(self.handshake.control_closed()))
  } else {
    match self.outgoing_fetch_streams.get(stream) {
      Some(outgoing) => {
        let request_id = outgoing.request_id
        let fetch = self.fetches.get(request_id).unwrap()
        Ok(
          self.terminate_fetch(
            fetch,
            [AbortSend(stream, code)],
            Some(
              // `stream` is the outgoing fetch data stream. It belongs to an
              // inbound peer FETCH or a peer SUBSCRIBE fill fetch, so this
              // notice intentionally carries the fetch RequestId and data
              // StreamId rather than an InboundRequest token.
              PeerFetchReset(request_id, stream, code),
            ),
            RemoveFetchData,
          ),
        )
      }
      None =>
        match self.outgoing_object_streams.get(stream) {
          Some(outgoing) => {
            let subscription_stream = outgoing.subscription_stream
            self.close_outgoing_object_stream(stream)
            self.emit_notice(StreamSendFinished(stream, Reset))
            Ok(
              [AbortSend(stream, code)] +
              self.finish_failed_subscription(subscription_stream),
            )
          }
          None => Ok(self.end_request_stream(stream, PeerStop(code)))
        }
    }
  }
}

///|
/// Convert peer protocol violations into session actions. Errors from local
/// API methods remain errors; adapters only execute the actions returned here.
fn Session::protocol_error_actions(
  self : Session,
  event : SessionEvent,
  error : SessionError,
) -> Array[SessionAction]? {
  let code = match error {
    InvalidRequestId | DuplicateRequestId => close_invalid_request_id
    Handshake(handshake_error) => handshake_error.close_code()
    _ => close_protocol_violation
  }
  match error {
    InvalidRequestId | DuplicateRequestId | AliasInUse =>
      return Some(self.end_session(Local(code, b""), Some(code), b""))
    _ => ()
  }
  match event {
    StreamData(stream, _)
    | InboundStreamFinished(stream)
    | StreamReset(stream, _)
    | SendStopped(stream, _)
    | ActionDeadlineExpired(StreamSend(stream))
    | StreamDropped(stream, _) => {
      let kind = self.inbound_stream_kinds.get(stream)
      if self.peer_control_stream == Some(stream) || kind is Some(Control) {
        return Some(self.end_session(Local(code, b""), Some(code), b""))
      }
      match self.request_stream_routes.get(stream) {
        Some(NamespaceSubscriptionResponse(_)) =>
          return Some(self.end_session(Local(code, b""), Some(code), b""))
        Some(InboundNamespaceSubscription(_)) =>
          return Some(self.end_session(Local(code, b""), Some(code), b""))
        Some(NamespacePublicationResponse(request_id)) =>
          if self.namespace_requests.get(request_id).unwrap().locally_initiated {
            return Some(self.end_session(Local(code, b""), Some(code), b""))
          }
        _ => ()
      }
      if self.request_stream_requires_cancel(stream) {
        return Some(self.end_request_stream(stream, Cancel(code)))
      }
      if kind is Some(Request) {
        self.inbound_buffers.remove(stream)
        return Some([AbortSend(stream, code), StopReceiving(stream, code)])
      }
      if kind is Some(Subgroup) {
        let actions : Array[SessionAction] = []
        if self.incoming_object_streams.get(stream) is Some(state) {
          if state.request_id is Some(request_id) {
            self.note_request_object_stream_closed(request_id)
            if self.take_ready_publish_done(request_id) is Some(done) {
              self.emit_notice(PublishDone(request_id, done))
            }
          }
          self.incoming_object_streams.remove(stream)
        }
        // Retain a tombstone until FIN/reset so already queued data is ignored.
        self.inbound_stream_kinds[stream] = Discarded
        actions.push(StopReceiving(stream, code))
        return Some(actions)
      }
      Some(self.end_session(Local(code, b""), Some(code), b""))
    }
    DatagramReceived(_) =>
      Some(self.end_session(Local(code, b""), Some(code), b""))
    InboundStreamStarted(_, _) =>
      Some(self.end_session(Local(code, b""), Some(code), b""))
    _ => None
  }
}

///|
/// Request a transport-level connection close.
pub fn Session::close(
  self : Session,
  code : UInt64,
  reason : Bytes,
) -> Array[SessionAction] {
  self.end_session(Local(code, reason), Some(code), reason)
}

///|
/// Drain notices emitted since the last call. Raw Sans-I/O users must call
/// this after operations that can emit notices (including transport events,
/// public request APIs, and close/session-end transitions); `SessionDriver`
/// drains them automatically at its boundaries. Notices are not part of
/// `SessionAction` batches and are never subject to driver admission or retry.
pub fn Session::take_notices(self : Session) -> Array[SessionNotice] {
  let notices = self.notices
  self.notices = []
  notices
}

///|
fn Session::emit_notice(self : Session, notice : SessionNotice) -> Unit {
  self.notices.push(notice)
}

///|
fn Session::rollback_notices(self : Session, start : Int32) -> Unit {
  if self.notices.length() > start {
    self.notices = self.notices[0:start].to_owned()
  }
}

///|
fn Session::receive_control(
  self : Session,
  stream : StreamId,
  bytes : Bytes,
) -> Result[Array[SessionAction], SessionError] {
  if !self.ready {
    match self.handshake.receive(stream, bytes) {
      Err(error) => Err(Handshake(error))
      Ok(Pending) => Ok([])
      Ok(Ready(setup, trailing)) => {
        self.peer_control_stream = Some(stream)
        self.peer_max_filter_ranges = setup_max_filter_ranges(setup)
        self.ready = true
        self.emit_notice(HandshakeComplete(setup))
        let mut actions : Array[SessionAction] = []
        if !trailing.is_empty() {
          match self.decode_control_messages(trailing) {
            Ok(more) => actions = actions + more
            Err(error) => return Err(error)
          }
        }
        if self.state == Active {
          match self.resubscribe_desired() {
            Ok(restored) => actions = actions + restored
            Err(error) => return Err(error)
          }
        }
        Ok(actions)
      }
    }
  } else {
    if self.peer_control_stream != Some(stream) {
      return Err(Handshake(DuplicateControlStream))
    }
    if buffer_limit_exceeded(
        self.control_buffer.length(),
        bytes.length(),
        self.config.control_stream_buffer_limit,
      ) {
      return Err(BufferLimitExceeded)
    }
    self.control_buffer.append(bytes)
    self.decode_control_messages(b"")
  }
}

///|
fn Session::decode_control_messages(
  self : Session,
  first : Bytes,
) -> Result[Array[SessionAction], SessionError] {
  if buffer_limit_exceeded(
      self.control_buffer.length(),
      first.length(),
      self.config.control_stream_buffer_limit,
    ) {
    return Err(BufferLimitExceeded)
  }
  self.control_buffer.append(first)
  let actions : Array[SessionAction] = []
  while !self.control_buffer.is_empty() {
    match decode_next_control_frame(self.control_buffer, ControlStream) {
      Incomplete => return Ok(actions)
      Invalid(_) => return Err(UnexpectedMessage)
      Complete(message, _) => {
        match message {
          GoAway(goaway) => {
            self.emit_notice(ControlMessageReceived(message))
            actions.append(self.receive_control_goaway(goaway))
          }
          _ => self.emit_notice(ControlMessageReceived(message))
        }
        if self.state == Closed {
          self.control_buffer.clear()
          return Ok(actions)
        }
      }
    }
  }
  Ok(actions)
}

///|
pub extend StreamDirection with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend StreamDirection with Eq::{equal, not_equal}

///|
pub extend StreamPurpose with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend StreamPurpose with Eq::{equal, not_equal}

///|
pub extend SendCompletion with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend SendCompletion with Eq::{equal, not_equal}

///|
pub extend TimedActionId with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend TimedActionId with Eq::{equal, not_equal}

///|
pub extend TransportFailure with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend TransportFailure with Eq::{equal, not_equal}

///|
pub extend StreamDropReason with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend StreamDropReason with Eq::{equal, not_equal}

///|
pub extend SessionEvent with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend SessionEvent with Eq::{equal, not_equal}

///|
pub extend SessionNotice with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend SessionNotice with Eq::{equal, not_equal}

///|
pub extend SessionAction with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend SessionAction with Eq::{equal, not_equal}

///|
pub extend SessionError with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend SessionError with Eq::{equal, not_equal}

///|
pub extend RequestId with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend RequestId with Eq::{equal, not_equal}

///|
pub extend RequestId with Hash::{hash, hash_combine}

///|
pub extend StreamId with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend StreamId with Eq::{equal, not_equal}

///|
pub extend StreamId with Hash::{hash, hash_combine}

///|
pub extend TrackAlias with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend TrackAlias with Eq::{equal, not_equal}

///|
pub extend TrackAlias with Hash::{hash, hash_combine}

///|
pub extend ObjectStreamToken with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend ObjectStreamToken with Eq::{equal, not_equal}

///|
pub extend ObjectStreamToken with Hash::{hash, hash_combine}

///|
pub extend DatagramToken with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend DatagramToken with Eq::{equal, not_equal}

///|
pub extend DatagramToken with Hash::{hash, hash_combine}

///|
pub impl Show for ObjectStreamToken with fn output(self, logger) {
  logger.write_string(self.to_uint64().to_string())
}

///|
pub impl Show for DatagramToken with fn output(self, logger) {
  logger.write_string(self.to_uint64().to_string())
}

///|
pub extend ObjectStreamToken with Show::{to_string, output}

///|
pub extend DatagramToken with Show::{to_string, output}

///|
pub impl Show for RequestId with fn output(self, logger) {
  logger.write_string(self.to_uint64().to_string())
}

///|
pub impl Show for StreamId with fn output(self, logger) {
  logger.write_string(self.to_int64().to_string())
}

///|
pub impl Show for TrackAlias with fn output(self, logger) {
  logger.write_string(self.to_uint64().to_string())
}

///|
pub extend RequestId with Show::{to_string, output}

///|
pub extend StreamId with Show::{to_string, output}

///|
pub extend TrackAlias with Show::{to_string, output}

///|
fn Session::has_inbound_buffer(self : Session, stream : StreamId) -> Bool {
  match self.inbound_buffers.get(stream) {
    Some(buffer) => !buffer.is_empty()
    None => false
  }
}
