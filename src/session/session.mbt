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
/// Transport role fixed for the session: selects Request ID parity (client
/// even, server odd) and SETUP direction.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum SessionRole {
  Client
  Server
}

///|
pub extend SessionRole with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend SessionRole with Eq::{equal, not_equal}

///|
priv enum SessionHandshake {
  ClientSide(ClientHandshake)
  ServerSide(ServerHandshake)
}

///|
fn SessionHandshake::outbound_setup(self : SessionHandshake) -> Bytes {
  match self {
    ClientSide(handshake) => handshake.outbound_setup()
    ServerSide(handshake) => handshake.outbound_setup()
  }
}

///|
fn SessionHandshake::receive(
  self : SessionHandshake,
  stream : StreamId,
  bytes : Bytes,
) -> Result[HandshakeProgress, HandshakeError] {
  match self {
    ClientSide(handshake) => handshake.receive(stream, bytes)
    ServerSide(handshake) => handshake.receive(stream, bytes)
  }
}

///|
fn SessionHandshake::control_closed(self : SessionHandshake) -> HandshakeError {
  match self {
    ClientSide(handshake) => handshake.control_closed()
    ServerSide(handshake) => handshake.control_closed()
  }
}

///|
fn SessionHandshake::clear_buffer(self : SessionHandshake) -> Unit {
  match self {
    ClientSide(handshake) => handshake.clear_buffer()
    ServerSide(handshake) => handshake.clear_buffer()
  }
}

///|
fn SessionHandshake::buffered_bytes(self : SessionHandshake) -> Int32 {
  match self {
    ClientSide(handshake) => handshake.buffered_bytes()
    ServerSide(handshake) => handshake.buffered_bytes()
  }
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
#non_exhaustive
pub(all) enum StreamDirection {
  Unidirectional
  Bidirectional
}

///|
/// Why the session opened a local stream.
#derive(Debug, Eq)
#non_exhaustive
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
#non_exhaustive
pub(all) enum StreamDropReason {
  EventQueueCount
  EventQueueBytes
  ActiveStreamLimit
}

///|
/// The lifecycle state of a session.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum SessionState {
  Active
  Draining
  Closed
}

///|
/// Why a transport operation failed or could not continue. `Backend` carries
/// a real backend-specific numeric status, such as a MsQuic status code.
#derive(Debug, Eq)
#non_exhaustive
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
#non_exhaustive
pub(all) enum SessionEnd {
  Local(UInt64, Bytes)
  Peer(UInt64)
  Transport(TransportFailure)
}

///|
/// How a local stream send ended.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum SendCompletion {
  Sent
  Reset
}

///|
/// Identity of a timed queued action whose deadline passed while it was waiting
/// for transport acceptance. The driver reports this neutral identity without
/// deciding protocol-level cancellation or cleanup behavior.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum TimedActionId {
  StreamSend(StreamId)
  DatagramSend(DatagramToken)
}

///|
/// `SendCompleted` means the backend's send operation has completed. The
/// completion point is backend-specific: Web Streams can report local write
/// and FIN completion, while a QUIC backend may report a stronger signal.
/// The common session contract does not promise peer receipt or QUIC ACK.
/// `Clock` values are monotonic milliseconds. Raw Sans-I/O sessions require a
/// fresh Clock event before timed publisher operations; `SessionDriver`
/// supplies it from its shared monotonic clock.
/// `StreamDataCommitted` is a transport acknowledgement covering all stream
/// data and FIN; local write completion alone must not produce this event.
#derive(Debug, Eq)
#non_exhaustive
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
/// A transport operation the session asks the adapter to perform.
#derive(Debug, Eq)
#non_exhaustive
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
#non_exhaustive
pub(all) enum SessionError {
  Handshake(HandshakeError)
  Track(TrackSessionError)
  Encoding(@protocol.CodecError)
  Decode(@protocol.CodecError)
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
  role : SessionRole
  handshake : SessionHandshake
  mut started : Bool
  mut ready : Bool
  mut state : SessionState
  mut desired_subscriptions : Array[DesiredSubscription]
  mut next_request_id : UInt64
  mut now_ms : UInt64
  mut clock_initialized : Bool
  local_max_filter_ranges : UInt64
  mut peer_max_filter_ranges : UInt64
  pending_sends : Map[StreamId, UInt64]
  pending_datagram_sends : Map[DatagramToken, Bool]
  mut datagram_send_enabled : Bool
  mut max_datagram_length : Int32
  inbound_stream_kinds : Map[StreamId, InboundStreamKind]
  inbound_unclassified_buffers : Map[StreamId, ByteQueue]
  /// Request streams whose buffered frames were rejected because a timed
  /// GOAWAY needs an initialized session clock. A later `Clock` event resumes
  /// them without requiring the caller to resend the event.
  clock_blocked_streams : Map[StreamId, Bool]
  config : SessionConfig
  mut stream_committed_supported : Bool
  mut abort_after_fin_supported : Bool
  mut notices : Array[SessionNotice]
  completed_requests : Array[CompletedRequestKey]
  mut retention_dirty : Bool
  control : ControlState
  request_routing : RequestRoutingState
  track_requests : TrackRequestsState
  fetch : FetchState
  namespaces : NamespaceState
  subscription_tracks : SubscriptionTracksState
  track_status : TrackStatusState
  object_streams : ObjectStreamsState
}

///|
/// Create a session in `role` that restores these desired track subscriptions
/// after SETUP completes. Each restored request receives a fresh request ID.
/// Pass an empty list or omit the argument to start without restored
/// subscriptions. `config` centralizes buffer limits and closed request-stream
/// route tombstone retention; omit it for `SessionConfig::default()`.
pub fn Session::new(
  role : SessionRole,
  version : Version,
  setup : @protocol.Setup,
  desired_subscriptions~ : Array[DesiredSubscription] = [],
  config~ : SessionConfig = SessionConfig::default(),
) -> Result[Session, SessionError] {
  let handshake = match role {
    Client =>
      match
        ClientHandshake::new(
          version,
          setup,
          buffer_limit=config.control_stream_buffer_limit,
        ) {
        Err(error) => return Err(Handshake(error))
        Ok(handshake) => ClientSide(handshake)
      }
    Server =>
      match
        ServerHandshake::new(
          version,
          setup,
          buffer_limit=config.control_stream_buffer_limit,
        ) {
        Err(error) => return Err(Handshake(error))
        Ok(handshake) => ServerSide(handshake)
      }
  }
  Ok({
    role,
    handshake,
    config,
    stream_committed_supported: false,
    abort_after_fin_supported: false,
    notices: [],
    completed_requests: [],
    retention_dirty: false,
    started: false,
    ready: false,
    state: Active,
    desired_subscriptions: copy_desired_subscriptions(desired_subscriptions),
    next_request_id: match role {
      Client => 0UL
      Server => 1UL
    },
    now_ms: 0UL,
    clock_initialized: false,
    local_max_filter_ranges: setup_max_filter_ranges(setup),
    peer_max_filter_ranges: 0UL,
    pending_sends: {},
    pending_datagram_sends: {},
    datagram_send_enabled: false,
    max_datagram_length: 0,
    inbound_stream_kinds: {},
    inbound_unclassified_buffers: {},
    clock_blocked_streams: {},
    control: ControlState::new(),
    request_routing: RequestRoutingState::new(),
    track_requests: TrackRequestsState::new(),
    fetch: FetchState::new(),
    namespaces: NamespaceState::new(),
    subscription_tracks: SubscriptionTracksState::new(),
    track_status: TrackStatusState::new(),
    object_streams: ObjectStreamsState::new(),
  })
}

///|
fn Session::local_request_id_parity(self : Session) -> UInt64 {
  match self.role {
    Client => 0UL
    Server => 1UL
  }
}

///|
fn Session::peer_request_id_parity(self : Session) -> UInt64 {
  match self.role {
    Client => 1UL
    Server => 0UL
  }
}

///|
fn Session::local_request_id_valid(self : Session, request_id : UInt64) -> Bool {
  (request_id & 1UL) == self.local_request_id_parity()
}

///|
fn Session::peer_request_id_valid(self : Session, request_id : UInt64) -> Bool {
  (request_id & 1UL) == self.peer_request_id_parity()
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
/// it produces. The returned array contains actions only; notices emitted
/// while handling the event stay in the session's notice queue. A raw
/// Sans-I/O caller must call `take_notices` after `receive` to collect them
/// (or use `receive_with_notices`, which additionally returns exactly the
/// notices emitted by this call without draining earlier queued ones).
/// `SessionDriver` and the browser/native facades drain session notices
/// automatically at their boundaries, so driver-owned sessions must not be
/// drained manually. Protocol violations are converted into terminal actions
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
        self.request_routing.inbound_buffers.get(stream) is Some(_) ||
        self.fetch.inbound_fetch_streams.get(stream) is Some(_) ||
        self.request_stream_exists(stream) ||
        self.object_streams.incoming_object_streams.get(stream) is Some(_) {
        Err(DuplicateStream)
      } else {
        match direction {
          Bidirectional => {
            self.inbound_stream_kinds[stream] = Request
            self.request_routing.inbound_buffers[stream] = ByteQueue::new()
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
    StreamOpened(purpose, stream) => {
      self.retention_dirty = true
      self.stream_opened(purpose, stream)
    }
    InboundStreamFinished(stream) => {
      self.retention_dirty = true
      self.stream_finished(stream)
    }
    StreamReset(stream, code) => {
      self.retention_dirty = true
      self.stream_reset(stream, code)
    }
    SendStopped(stream, code) => {
      self.retention_dirty = true
      self.receive_send_stopped(stream, code)
    }
    SendCompleted(stream, completion) => {
      self.retention_dirty = true
      self.note_send_complete(stream)
      self.send_complete(stream, completion)
    }
    StreamDataCommitted(stream) => {
      self.retention_dirty = true
      self.object_stream_committed(stream)
    }
    DatagramSendComplete(token) => {
      self.pending_datagram_sends.remove(token)
      Ok([])
    }
    DatagramSendFailed(token, status) => {
      self.pending_datagram_sends.remove(token)
      self.emit_notice(Datagram(DatagramLocalWriteFailedNotice(token, status)))
      Ok([])
    }
    ActionDeadlineExpired(StreamSend(stream)) => {
      self.retention_dirty = true
      self.receive_send_stopped(stream, delivery_timeout_error_code)
    }
    ActionDeadlineExpired(DatagramSend(token)) => {
      self.pending_datagram_sends.remove(token)
      Ok([])
    }
    Clock(now_ms) => self.receive_clock(now_ms)
    PeerClosed(code) => Ok(self.end_session(Peer(code), None, b""))
    StreamDropped(stream, reason) => {
      self.retention_dirty = true
      self.stream_dropped(stream, reason)
    }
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
/// Apply one transport event and return both the transport actions and exactly
/// the notices emitted by this call. Pre-existing queued notices stay in the
/// session queue for `take_notices`; this is not a drain API. On error no
/// notices from this call are retained and the session keeps `receive`'s
/// rollback semantics. `SessionDriver` drains notices automatically and does
/// not need this method.
pub fn Session::receive_with_notices(
  self : Session,
  event : SessionEvent,
) -> Result[(Array[SessionAction], Array[SessionNotice]), SessionError] {
  let notice_start = self.notices.length()
  match self.receive(event) {
    Ok(actions) => {
      if self.notices.length() == notice_start {
        return Ok((actions, []))
      }
      let emitted = self.notices[notice_start:].to_owned()
      if notice_start == 0 {
        self.notices = []
      } else {
        self.notices = self.notices[0:notice_start].to_owned()
      }
      Ok((actions, emitted))
    }
    Err(error) => {
      self.rollback_notices(notice_start)
      Err(error)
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
  if self.control.outbound_control_stream == Some(stream) {
    Err(Handshake(self.handshake.control_closed()))
  } else {
    match self.fetch.outgoing_fetch_streams.get(stream) {
      Some(outgoing) => {
        let request_id = outgoing.request_id
        let fetch = match self.fetch.fetches.get(request_id) {
          Some(value) => value
          None => {
            self.fetch.outgoing_fetch_streams.remove(stream)
            return Ok([AbortSend(stream, code)])
          }
        }
        Ok(
          self.terminate_fetch(
            fetch,
            [AbortSend(stream, code)],
            Some(
              // `stream` is the outgoing fetch data stream. It belongs to an
              // inbound peer FETCH or a peer SUBSCRIBE fill fetch, so this
              // notice intentionally carries the fetch RequestId and data
              // StreamId rather than an InboundRequest token.
              Fetch(PeerFetchResetNotice(request_id, stream, code)),
            ),
            RemoveFetchData,
          ),
        )
      }
      None =>
        match self.object_streams.outgoing_object_streams.get(stream) {
          Some(outgoing) => {
            let subscription_stream = outgoing.subscription_stream
            self.close_outgoing_object_stream(stream)
            self.emit_notice(Stream(StreamSendFinishedNotice(stream, Reset)))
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
  // A missing clock is a local contract violation, not a peer protocol
  // violation: leave the session open so the caller can supply `Clock` and
  // continue with the buffered frame.
  match error {
    ClockNotInitialized => return None
    _ => ()
  }
  let code = error.protocol_close_code().unwrap_or(close_protocol_violation)
  // Codec decode failures are connection-level protocol violations
  // (Draft 22 §9 / §9.20): unknown control messages and unknown or
  // out-of-scope parameters must close the session regardless of which
  // request stream carried them.
  match error {
    Decode(_) =>
      return Some(self.end_session(Local(code, b""), Some(code), b""))
    _ => ()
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
      if self.control.peer_control_stream == Some(stream) ||
        kind is Some(Control) {
        return Some(self.end_session(Local(code, b""), Some(code), b""))
      }
      match self.request_stream_error_disposition(stream) {
        CloseSession =>
          return Some(self.end_session(Local(code, b""), Some(code), b""))
        CancelRequest =>
          return Some(self.end_request_stream(stream, Cancel(code)))
        StopStreamOnly => ()
      }
      if kind is Some(Request) {
        self.request_routing.inbound_buffers.remove(stream)
        return Some([AbortSend(stream, code), StopReceiving(stream, code)])
      }
      if kind is Some(Subgroup) {
        let actions : Array[SessionAction] = []
        if self.object_streams.incoming_object_streams.get(stream)
          is Some(state) {
          if state.request_id is Some(request_id) {
            self.note_request_object_stream_closed(request_id)
            if self.take_ready_publish_done(request_id) is Some(done) {
              self.emit_notice(Publish(PublishDoneNotice(request_id, done)))
            }
          }
          self.object_streams.incoming_object_streams.remove(stream)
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
/// Drain notices emitted since the last call. A raw Sans-I/O caller owns the
/// session directly and must call this after every operation that can emit
/// notices: transport events through `receive`, public request APIs, and
/// close/session-end transitions. `receive` returns actions only, and
/// `receive_with_notices` returns just that call's notices without draining
/// earlier queued ones, so neither replaces `take_notices`. When the session is
/// owned by a `SessionDriver` (including `SessionOperations` and the browser
/// and native facades), the driver drains notices automatically at its
/// boundaries and callers must not also drain the session. Notices are not
/// part of `SessionAction` batches and are never subject to driver admission
/// or retry.
pub fn Session::take_notices(self : Session) -> Array[SessionNotice] {
  let notices = self.notices
  self.notices = []
  notices
}

///|
/// Number of notices currently waiting in the session queue. Drivers use this
/// to detect that bounded draining left notices behind.
pub fn Session::pending_notice_count(self : Session) -> Int32 {
  self.notices.length()
}

///|
/// Remove and return the longest prefix of queued notices for which `fits`
/// returns true, leaving the remaining notices queued in order. The predicate
/// is called once per notice from oldest to newest and stops at the first
/// notice it rejects, so a driver can move only the notices that fit its own
/// bounded queue without losing or reordering the rest.
pub fn Session::take_notices_while(
  self : Session,
  fits : (SessionNotice) -> Bool,
) -> Array[SessionNotice] {
  let mut count = 0
  while count < self.notices.length() && fits(self.notices[count]) {
    count += 1
  }
  if count == 0 {
    return []
  }
  let taken = self.notices[0:count].to_owned()
  if count == self.notices.length() {
    self.notices = []
  } else {
    self.notices = self.notices[count:].to_owned()
  }
  taken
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
    match self.ensure_session_buffer_budget(bytes.length()) {
      Ok(_) => ()
      Err(error) => return Err(error)
    }
    match self.handshake.receive(stream, bytes) {
      Err(error) =>
        match error {
          BufferLimitExceeded => Err(BufferLimitExceeded)
          _ => Err(Handshake(error))
        }
      Ok(Pending) => Ok([])
      Ok(Ready(setup, trailing)) => {
        self.control.peer_control_stream = Some(stream)
        self.peer_max_filter_ranges = setup_max_filter_ranges(setup)
        self.ready = true
        self.emit_notice(Control(HandshakeCompleteNotice(setup)))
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
    if self.control.peer_control_stream != Some(stream) {
      return Err(Handshake(DuplicateControlStream))
    }
    if buffer_limit_exceeded(
        self.control.control_buffer.length(),
        bytes.length(),
        self.config.control_stream_buffer_limit,
      ) {
      return Err(BufferLimitExceeded)
    }
    match self.ensure_session_buffer_budget(bytes.length()) {
      Ok(_) => ()
      Err(error) => return Err(error)
    }
    self.control.control_buffer.append(bytes)
    self.decode_control_messages(b"")
  }
}

///|
fn Session::decode_control_messages(
  self : Session,
  first : Bytes,
) -> Result[Array[SessionAction], SessionError] {
  if buffer_limit_exceeded(
      self.control.control_buffer.length(),
      first.length(),
      self.config.control_stream_buffer_limit,
    ) {
    return Err(BufferLimitExceeded)
  }
  match self.ensure_session_buffer_budget(first.length()) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  self.control.control_buffer.append(first)
  let actions : Array[SessionAction] = []
  while !self.control.control_buffer.is_empty() {
    match
      decode_next_control_frame(self.control.control_buffer, ControlStream) {
      Incomplete => return Ok(actions)
      Invalid(error) => return Err(Decode(error))
      Complete(message, _) => {
        match message {
          GoAway(goaway) => {
            self.emit_notice(Control(ControlMessageReceivedNotice(message)))
            actions.append(self.receive_control_goaway(goaway))
          }
          _ => self.emit_notice(Control(ControlMessageReceivedNotice(message)))
        }
        if self.state == Closed {
          self.control.control_buffer.clear()
          return Ok(actions)
        }
      }
    }
  }
  Ok(actions)
}

///|
/// Decode the next request-stream control frame after checking preconditions
/// that must hold before the frame is consumed. A timed GOAWAY needs an
/// initialized session clock to compute its deadline; without one the frame
/// stays buffered and the caller receives `ClockNotInitialized`.
fn Session::decode_next_session_frame(
  self : Session,
  buffer : ByteQueue,
  context : @protocol.ControlStreamContext,
) -> Result[@protocol.DecodeResult[@protocol.ControlMessage], SessionError] {
  match peek_next_control_frame(buffer, context) {
    Complete(message, consumed) =>
      match message {
        GoAway(goaway) if goaway.timeout_ms > 0UL && !self.clock_initialized =>
          Err(ClockNotInitialized)
        _ => {
          buffer.consume(consumed)
          Ok(Complete(message, consumed))
        }
      }
    Invalid(error) => Ok(Invalid(error))
    Incomplete => Ok(Incomplete)
  }
}

///|
/// Reject a request-stream event before processing any of its frames when its
/// buffer contains a timed GOAWAY and the session clock is uninitialized. This
/// keeps the whole event atomic: no earlier frame's state, actions, or notices
/// are committed and lost when the clock error is returned. The frame bytes
/// stay buffered for a later `Clock` event to resume.
fn Session::ensure_clock_for_buffered_frames(
  self : Session,
  stream : StreamId,
  buffer : ByteQueue,
) -> Result[Unit, SessionError] {
  if !self.clock_initialized && buffer_has_timed_goaway(buffer) {
    self.clock_blocked_streams[stream] = true
    Err(ClockNotInitialized)
  } else {
    Ok(())
  }
}

///|
/// Whether a request stream that was blocked on an uninitialized clock still
/// holds buffered bytes to decode.
fn Session::clock_blocked_buffer_pending(
  self : Session,
  stream : StreamId,
) -> Bool {
  match self.request_routing.inbound_buffers.get(stream) {
    Some(buffer) if !buffer.is_empty() => return true
    _ => ()
  }
  match self.request_routing.request_stream_routes.get(stream) {
    Some(TrackResponse(request_id) | PublicationResponse(request_id)) =>
      match self.track_requests.requests.get(request_id) {
        Some(request) => !request.response_buffer.is_empty()
        None => false
      }
    Some(NamespaceSubscriptionResponse(request_id)) =>
      match self.namespaces.namespace_subscriptions.get(request_id) {
        Some(request) => !request.response_buffer.is_empty()
        None => false
      }
    Some(NamespacePublicationResponse(request_id)) =>
      match self.namespaces.namespace_requests.get(request_id) {
        Some(request) => !request.response_buffer.is_empty()
        None => false
      }
    Some(FetchResponse(request_id)) =>
      match self.fetch.fetches.get(request_id) {
        Some(fetch) => !fetch.response_buffer.is_empty()
        None => false
      }
    Some(TrackStatusResponse(request_id)) =>
      match self.track_status.track_status_requests.get(request_id) {
        Some(request) => !request.response_buffer.is_empty()
        None => false
      }
    Some(SubscribeTracksResponse(request_id)) =>
      match self.subscription_tracks.subscribe_tracks_requests.get(request_id) {
        Some(request) => !request.response_buffer.is_empty()
        None => false
      }
    Some(_) | None => false
  }
}

///|
/// Apply a `Clock` event and resume any request streams whose frames were
/// rejected only because the clock was uninitialized. The buffered frames are
/// decoded through the normal stream path, so each resumed frame gets the same
/// validation and protocol-error handling as a normal `StreamData` event.
fn Session::receive_clock(
  self : Session,
  now_ms : UInt64,
) -> Result[Array[SessionAction], SessionError] {
  let actions = self.clock(now_ms)
  let blocked : Array[StreamId] = []
  for (stream, _) in self.clock_blocked_streams {
    blocked.push(stream)
  }
  for stream in blocked {
    self.clock_blocked_streams.remove(stream)
    if self.state == Closed || !self.clock_blocked_buffer_pending(stream) {
      continue
    }
    let notice_start = self.notices.length()
    match self.receive_stream_data(stream, b"") {
      Ok(more) => actions.append(more)
      Err(error) => {
        self.rollback_notices(notice_start)
        match self.protocol_error_actions(StreamData(stream, b""), error) {
          Some(handled) => {
            actions.append(handled)
            if self.state == Closed {
              break
            }
          }
          None => return Err(error)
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
  match self.request_routing.inbound_buffers.get(stream) {
    Some(buffer) => !buffer.is_empty()
    None => false
  }
}
