///|
/// Request IDs, Stream IDs, and Track Aliases are separate namespaces even when
/// their numeric values happen to coincide.
#derive(Debug, Eq, Hash)
pub(all) struct RequestId(UInt64)

///|
#warnings("-missing_doc")
pub fn RequestId::to_uint64(self : RequestId) -> UInt64 {
  self.0
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq, Hash)
pub(all) struct StreamId(Int64)

///|
#warnings("-missing_doc")
pub fn StreamId::to_int64(self : StreamId) -> Int64 {
  self.0
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq, Hash)
pub(all) struct TrackAlias(UInt64)

///|
/// Session-local token for an outgoing Object stream that is pending open or
/// already opened. It is distinct from the transport `StreamId`.
#derive(Debug, Eq, Hash)
pub(all) struct ObjectStreamToken(UInt64)

///|
#warnings("-missing_doc")
pub fn ObjectStreamToken::to_uint64(self : ObjectStreamToken) -> UInt64 {
  self.0
}

///|
/// Token returned by an Object Datagram send. Notices and completion events
/// referring to that send carry the same token.
#derive(Debug, Eq, Hash)
pub(all) struct DatagramToken(UInt64)

///|
#warnings("-missing_doc")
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
fn SessionHandshake::role(self : SessionHandshake) -> SessionRole {
  match self {
    ClientSide(_) => Client
    ServerSide(_) => Server
  }
}

///|
/// Opaque token identifying a peer-initiated request by its Request ID and
/// request stream. Pass it back to the matching accept or reject method.
#derive(Debug, Eq, Hash)
pub struct InboundRequest {
  request_id : RequestId
  stream : StreamId
}

///|
#warnings("-missing_doc")
pub fn InboundRequest::new(
  request_id : RequestId,
  stream : StreamId,
) -> InboundRequest {
  { request_id, stream, }
}

///|
#warnings("-missing_doc")
pub fn InboundRequest::request_id(self : InboundRequest) -> RequestId {
  self.request_id
}

///|
#warnings("-missing_doc")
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
#warnings("-missing_doc")
pub fn InboundRequestUpdate::new(
  request_id : RequestId,
  update_id : RequestId,
  stream : StreamId,
) -> InboundRequestUpdate {
  { request_id, update_id, stream, }
}

///|
#warnings("-missing_doc")
pub fn InboundRequestUpdate::request_id(
  self : InboundRequestUpdate,
) -> RequestId {
  self.request_id
}

///|
#warnings("-missing_doc")
pub fn InboundRequestUpdate::update_id(
  self : InboundRequestUpdate,
) -> RequestId {
  self.update_id
}

///|
#warnings("-missing_doc")
pub fn InboundRequestUpdate::stream(self : InboundRequestUpdate) -> StreamId {
  self.stream
}

///|
#warnings("-missing_doc")
pub fn TrackAlias::to_uint64(self : TrackAlias) -> UInt64 {
  self.0
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum StreamDirection {
  Unidirectional
  Bidirectional
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum StreamPurpose {
  Control
  Request(RequestId)
  Object(ObjectStreamToken)
  FetchData(RequestId)
}

///|
/// The session releases only the dropped stream's state; a control stream still
/// ends the session.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum StreamDropReason {
  EventQueueCount
  EventQueueBytes
  ActiveStreamLimit
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum SessionState {
  Active
  Draining
  Closed
}

///|
/// `Backend` carries a real backend-specific numeric status, such as a MsQuic
/// status code.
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
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum SessionEnd {
  Local(UInt64, Bytes)
  Peer(UInt64)
  Transport(TransportFailure)
}

///|
#warnings("-missing_doc")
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
#warnings("-missing_doc")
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
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum SessionError {
  Handshake(HandshakeError)
  Track(TrackSessionError)
  Encoding(@protocol.EncodeError)
  Decode(@protocol.DecodeError)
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
  UnexpectedPeerMessage
  DuplicatePeerStream
  UnexpectedStream
  ObjectStreamNotReady
  DeliveryTimeoutUnsupported
  ClockNotInitialized
  GroupIdExhausted
  ObjectPayloadLengthMismatch
  BufferLimitExceeded
  TooManyRequestUpdates
  AuthTokenCacheOverflow
  DuplicateAuthTokenAlias
  MalformedAuthToken
  UnknownAuthTokenAlias
  ExpiredAuthToken
  AuthTokenAliasUnacknowledged
  OutboundDuplicateAuthTokenAlias
  OutboundUnknownAuthTokenAlias
  OutboundMalformedAuthToken
  DatagramSendUnavailable
  DatagramTooLarge(Int32, Int32)
  /// Draft 22 §2.4.3/§6.5: the request names a reserved `.` or `.session`
  /// Track Namespace. Local requests reject it before sending.
  ReservedNamespace
  /// Draft 22 §3.7: Track Properties contain a Mandatory Track Property kind
  /// (0x4000-0x7FFF) that this implementation does not support.
  UnknownMandatoryTrackProperty(UInt64)
  /// Track Properties are malformed or contain an invalid value (for example
  /// DEFAULT_PUBLISHER_GROUP_ORDER outside 1-2).
  InvalidTrackProperties
  /// Draft 22 §9.2: the New Session URI in a locally sent GOAWAY exceeds the
  /// 8,192-byte limit.
  InvalidGoAwayUri
  /// Draft 22 §9.2: a client must send a zero-length New Session URI in any
  /// GOAWAY.
  ClientGoAwayUriNonEmpty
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
priv enum SessionLifecycle {
  Handshaking
  Ready
  DrainingPhase
  ClosedPhase
}

///|
fn SessionLifecycle::handshake_complete(self : SessionLifecycle) -> Bool {
  match self {
    Ready | DrainingPhase => true
    Handshaking | ClosedPhase => false
  }
}

///|
fn SessionLifecycle::is_draining(self : SessionLifecycle) -> Bool {
  match self {
    DrainingPhase => true
    Handshaking | Ready | ClosedPhase => false
  }
}

///|
fn SessionLifecycle::is_closed(self : SessionLifecycle) -> Bool {
  match self {
    ClosedPhase => true
    Handshaking | Ready | DrainingPhase => false
  }
}

///|
priv struct SessionCapabilities {
  mut datagram_send_enabled : Bool
  mut max_datagram_length : Int32
  mut stream_committed_supported : Bool
  mut abort_after_fin_supported : Bool
}

///|
fn SessionCapabilities::new() -> SessionCapabilities {
  {
    datagram_send_enabled: false,
    max_datagram_length: 0,
    stream_committed_supported: false,
    abort_after_fin_supported: false,
  }
}

///|
fn SessionCapabilities::reset(self : SessionCapabilities) -> Unit {
  self.datagram_send_enabled = false
  self.max_datagram_length = 0
  self.stream_committed_supported = false
  self.abort_after_fin_supported = false
}

///|
priv struct SessionClock {
  mut now_ms : UInt64
  mut initialized : Bool
}

///|
fn SessionClock::new() -> SessionClock {
  { now_ms: 0UL, initialized: false, }
}

///|
fn SessionClock::reset(self : SessionClock) -> Unit {
  self.now_ms = 0UL
  self.initialized = false
}

///|
#warnings("-missing_doc")
struct Session {
  handshake : SessionHandshake
  mut lifecycle : SessionLifecycle
  mut desired_subscriptions : Array[DesiredSubscription]
  mut next_request_id : UInt64
  clock : SessionClock
  local_max_filter_ranges : UInt64
  mut peer_max_filter_ranges : UInt64
  local_max_request_updates : UInt64
  mut peer_max_request_updates : UInt64
  mut peer_max_auth_token_cache_size : UInt64
  auth_token_cache : AuthTokenCache
  pending_sends : Map[StreamId, UInt64]
  pending_datagram_sends : Map[DatagramToken, Bool]
  capabilities : SessionCapabilities
  buffer_counter : BufferCounter
  clock_blocked_streams : Map[StreamId, Bool]
  config : SessionConfig
  notices : NoticeLog
  completed_requests : Array[RequestKey]
  control : ControlState
  router : StreamRouter
  requests : RequestTable
  objects : ObjectStreamRegistry
  track_validations : Map[String, TrackValidationState]
  mut track_validation_entries : UInt64
  mut track_validation_order : Array[(String, TrackValidationEntry)]
}

///|
/// Restores `desired_subscriptions` after SETUP completes; each restored
/// request receives a fresh Request ID. Desired subscriptions are keyed by
/// track: duplicate entries for the same track collapse, with the later
/// `parameters` replacing the earlier ones. The supplied parameters are stored
/// as given and normalized (Authorization Tokens resolved, FILL_PARAMETERS
/// preserved) when the subscription is restored.
pub fn Session::new(
  role : SessionRole,
  version : @protocol.Version,
  setup : @protocol.Setup,
  desired_subscriptions~ : Array[DesiredSubscription] = [],
  config~ : SessionConfig = SessionConfig::default(),
) -> Result[Session, SessionError] {
  let effective_setup = with_max_request_updates(
    setup,
    config.max_request_updates,
  )
  let handshake = match role {
    Client =>
      match
        ClientHandshake::new(
          version,
          effective_setup,
          buffer_limit=config.control_stream_buffer_limit,
        ) {
        Err(error) => return Err(Handshake(error))
        Ok(handshake) => ClientSide(handshake)
      }
    Server =>
      match
        ServerHandshake::new(
          version,
          effective_setup,
          buffer_limit=config.control_stream_buffer_limit,
        ) {
        Err(error) => return Err(Handshake(error))
        Ok(handshake) => ServerSide(handshake)
      }
  }
  let buffer_counter = BufferCounter::new()
  let auth_token_cache = match
    AuthTokenCache::from_local_setup(role, effective_setup) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  Ok({
    handshake,
    config,
    capabilities: SessionCapabilities::new(),
    notices: NoticeLog::new(),
    completed_requests: [],
    lifecycle: Handshaking,
    desired_subscriptions: copy_desired_subscriptions(desired_subscriptions),
    next_request_id: match role {
      Client => 0UL
      Server => 1UL
    },
    clock: SessionClock::new(),
    local_max_filter_ranges: setup_max_filter_ranges(effective_setup),
    peer_max_filter_ranges: 0UL,
    local_max_request_updates: setup_max_request_updates(effective_setup),
    peer_max_request_updates: 0UL,
    peer_max_auth_token_cache_size: 0UL,
    auth_token_cache,
    pending_sends: {},
    pending_datagram_sends: {},
    buffer_counter,
    clock_blocked_streams: {},
    control: ControlState::new(),
    router: StreamRouter::new(),
    requests: RequestTable::new(),
    objects: ObjectStreamRegistry::new(),
    track_validations: {},
    track_validation_entries: 0UL,
    track_validation_order: [],
  })
}

///|
fn Session::local_request_id_parity(self : Session) -> UInt64 {
  match self.handshake.role() {
    Client => 0UL
    Server => 1UL
  }
}

///|
fn Session::peer_request_id_parity(self : Session) -> UInt64 {
  match self.handshake.role() {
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
/// @effects-api
fn Session::start(self : Session) -> Result[Array[SessionAction], SessionError] {
  if self.lifecycle.is_closed() {
    return Err(SessionClosed)
  }
  if self.control.start_requested() {
    return Err(UnexpectedMessage)
  }
  self.control.mark_start_requested()
  Ok([OpenStream(Unidirectional, Control)])
}

///|
/// Action-only form of `receive_effects`. The returned array contains actions
/// only; notices emitted while handling the event stay in the staging buffer.
/// `receive_effects` is the public entry point that returns both together.
///
/// `receive` returns `Err` exactly when `error.disposition()` is `LocalMisuse`,
/// `RequestRejected`, or `EncodeFailure`. Errors with `ConnectionClose` or
/// `StreamScoped` dispositions are resolved by the session into terminal or
/// stream-scoped actions and notices and are not returned. A timed GOAWAY with
/// an uninitialized clock returns `ClockNotInitialized` and keeps the buffered
/// frame for a later `Clock` event.
/// @effects-api
fn Session::receive(
  self : Session,
  event : SessionEvent,
) -> Result[Array[SessionAction], SessionError] {
  if self.lifecycle.is_closed() {
    return Ok([])
  }
  let notice_start = self.notices.length()
  let result = match event {
    InboundStreamStarted(stream, direction) =>
      if self.router.stream_kind(stream) is Some(_) ||
        self.router.has_unclassified_buffer(stream) ||
        self.router.inbound_buffer(stream) is Some(_) ||
        self.requests.inbound_fetch_stream(stream) is Some(_) ||
        self.request_stream_exists(stream) ||
        self.objects.incoming(stream) is Some(_) {
        Err(DuplicatePeerStream)
      } else {
        match direction {
          Bidirectional => {
            self.router.set_stream_kind(stream, Request)
            self.router.set_inbound_buffer(
              stream,
              ByteQueue::tracked(self.buffer_counter),
            )
          }
          Unidirectional =>
            self.router.set_unclassified_buffer(
              stream,
              ByteQueue::tracked(self.buffer_counter),
            )
        }
        Ok([])
      }
    StreamData(stream, bytes) => self.receive_stream_data(stream, bytes)
    DatagramReceived(bytes) => self.receive_object_datagram(bytes)
    DatagramSendCapabilityChanged(enabled~, max_length~) => {
      self.capabilities.datagram_send_enabled = enabled
      self.capabilities.max_datagram_length = max_length
      Ok([])
    }
    StreamOpened(purpose, stream) => self.stream_opened(purpose, stream)
    InboundStreamFinished(stream) => self.stream_finished(stream)
    StreamReset(stream, code) => self.stream_reset(stream, code)
    SendStopped(stream, code) => self.apply_local_send_stopped(stream, code)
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
      self.emit_notice(Datagram(DatagramLocalWriteFailedNotice(token, status)))
      Ok([])
    }
    ActionDeadlineExpired(StreamSend(stream)) =>
      self.apply_local_send_stopped(stream, delivery_timeout_error_code)
    ActionDeadlineExpired(DatagramSend(token)) => {
      self.pending_datagram_sends.remove(token)
      Ok([])
    }
    Clock(now_ms) => self.receive_clock(now_ms)
    PeerClosed(code) => Ok(self.end_session(Peer(code), None, b""))
    StreamDropped(stream, reason) => self.stream_dropped(stream, reason)
    TransportFailed(status) =>
      Ok(self.end_session(Transport(status), None, b""))
  }
  match result {
    Ok(actions) => Ok(self.finish_actions(actions))
    Err(error) => {
      self.rollback_notices(notice_start)
      match self.resolve_error_actions(event, error) {
        Some(actions) => Ok(self.finish_actions(actions))
        None => Err(error)
      }
    }
  }
}

///|
fn Session::apply_local_send_stopped(
  self : Session,
  stream : StreamId,
  code : UInt64,
) -> Result[Array[SessionAction], SessionError] {
  if self.control.is_outbound_stream(stream) {
    Err(Handshake(self.handshake.control_closed()))
  } else {
    match self.requests.outgoing_fetch_stream(stream) {
      Some(outgoing) => {
        let request_id = outgoing.request_id
        let fetch = match self.requests.fetch_record(request_id) {
          Some(value) => value
          None => {
            self.requests.fetch.outgoing_fetch_streams.remove(stream)
            return Ok([AbortSend(stream, code)])
          }
        }
        Ok(
          self.terminate_fetch(
            fetch,
            [AbortSend(stream, code)],
            Some(Fetch(PeerFetchResetNotice(request_id, stream, code))),
            RemoveFetchData,
          ),
        )
      }
      None =>
        match self.objects.outgoing(stream) {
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
fn event_stream(event : SessionEvent) -> StreamId? {
  match event {
    InboundStreamStarted(stream, _)
    | StreamData(stream, _)
    | StreamOpened(_, stream)
    | InboundStreamFinished(stream)
    | StreamReset(stream, _)
    | SendStopped(stream, _)
    | SendCompleted(stream, _)
    | StreamDataCommitted(stream)
    | StreamDropped(stream, _) => Some(stream)
    ActionDeadlineExpired(StreamSend(stream)) => Some(stream)
    _ => None
  }
}

///|
fn Session::resolve_error_actions(
  self : Session,
  event : SessionEvent,
  error : SessionError,
) -> Array[SessionAction]? {
  match error.disposition() {
    ConnectionClose(code) =>
      Some(self.end_session(Local(code, b""), Some(code), b""))
    StreamScoped(code) =>
      match event_stream(event) {
        Some(stream) => Some(self.handle_stream_error(stream, code))
        None => Some(self.end_session(Local(code, b""), Some(code), b""))
      }
    LocalMisuse | RequestRejected | EncodeFailure => None
  }
}

///|
fn Session::handle_stream_error(
  self : Session,
  stream : StreamId,
  code : UInt64,
) -> Array[SessionAction] {
  let kind = self.router.stream_kind(stream)
  if self.control.is_peer_stream(stream) || kind is Some(Control) {
    return self.end_session(Local(code, b""), Some(code), b"")
  }
  match self.request_stream_error_disposition(stream) {
    CloseSession => return self.end_session(Local(code, b""), Some(code), b"")
    CancelRequest => return self.end_request_stream(stream, Cancel(code))
    StopStreamOnly => ()
  }
  if kind is Some(Request) {
    self.release_inbound_buffer(stream)
    return [AbortSend(stream, code), StopReceiving(stream, code)]
  }
  if kind is Some(Subgroup) {
    let actions : Array[SessionAction] = []
    if self.objects.incoming(stream) is Some(state) {
      match state.route {
        Some(route) => {
          let request_id = route.request_id
          self.note_request_object_stream_closed(request_id)
          let (done, stop_actions) = self.take_ready_publish_done(request_id)
          actions.append(stop_actions)
          match done {
            Some(done) =>
              self.emit_notice(Publish(PublishDoneNotice(request_id, done)))
            None => ()
          }
        }
        None => ()
      }
      self.release_incoming_object_stream(stream)
    }
    self.router.set_stream_kind(stream, Discarded)
    actions.push(StopReceiving(stream, code))
    return actions
  }
  self.end_session(Local(code, b""), Some(code), b"")
}

///|
/// @effects-api
fn Session::close(
  self : Session,
  code : UInt64,
  reason : Bytes,
) -> Array[SessionAction] {
  self.end_session(Local(code, reason), Some(code), reason)
}

///|
fn Session::emit_notice(self : Session, notice : SessionNotice) -> Unit {
  self.notices.push(notice)
}

///|
fn Session::rollback_notices(self : Session, start : Int32) -> Unit {
  self.notices.rollback(start)
}

///|
fn Session::receive_control(
  self : Session,
  stream : StreamId,
  bytes : Bytes,
) -> Result[Array[SessionAction], SessionError] {
  if !self.lifecycle.handshake_complete() {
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
        self.control.bind_peer_stream(stream)
        self.peer_max_filter_ranges = setup_max_filter_ranges(setup)
        self.peer_max_request_updates = setup_max_request_updates(setup)
        self.peer_max_auth_token_cache_size = @protocol.setup_max_auth_token_cache_size(
          setup,
        )
        let peer_tokens = match @protocol.setup_auth_tokens(setup) {
          Ok(value) => value
          Err(_) => return Err(Handshake(InvalidAuthTokenStructure))
        }
        match self.apply_peer_setup_auth_tokens(peer_tokens) {
          Ok(_) => ()
          Err(error) => return Err(error)
        }
        self.purge_local_setup_auth_aliases()
        match self.lifecycle {
          Handshaking => self.lifecycle = Ready
          _ => ()
        }
        self.emit_notice(Control(HandshakeCompleteNotice(setup)))
        let mut actions : Array[SessionAction] = []
        if !trailing.is_empty() {
          match self.decode_control_messages(trailing) {
            Ok(more) => actions = actions + more
            Err(error) => return Err(error)
          }
        }
        if !self.lifecycle.is_draining() {
          match self.resubscribe_desired() {
            Ok(restored) => actions = actions + restored
            Err(error) => return Err(error)
          }
        }
        Ok(actions)
      }
    }
  } else {
    if !self.control.is_peer_stream(stream) {
      return Err(Handshake(DuplicateControlStream))
    }
    if buffer_limit_exceeded(
        self.control.buffer_length(),
        bytes.length(),
        self.config.control_stream_buffer_limit,
      ) {
      return Err(BufferLimitExceeded)
    }
    match self.ensure_session_buffer_budget(bytes.length()) {
      Ok(_) => ()
      Err(error) => return Err(error)
    }
    self.control.buffer_append(bytes)
    self.decode_control_messages(b"")
  }
}

///|
fn Session::decode_control_messages(
  self : Session,
  first : Bytes,
) -> Result[Array[SessionAction], SessionError] {
  if buffer_limit_exceeded(
      self.control.buffer_length(),
      first.length(),
      self.config.control_stream_buffer_limit,
    ) {
    return Err(BufferLimitExceeded)
  }
  match self.ensure_session_buffer_budget(first.length()) {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  self.control.buffer_append(first)
  let actions : Array[SessionAction] = []
  while !self.control.buffer_is_empty() {
    match decode_next_control_frame(self.control.buffer(), ControlStream) {
      Incomplete(_) => return Ok(actions)
      Invalid(error) => return Err(Decode(error))
      Complete(message, _) => {
        match message {
          GoAway(goaway) => {
            self.emit_notice(Control(ControlMessageReceivedNotice(message)))
            actions.append(self.receive_control_goaway(goaway))
          }
          _ => self.emit_notice(Control(ControlMessageReceivedNotice(message)))
        }
        if self.lifecycle.is_closed() {
          self.control.buffer_clear()
          return Ok(actions)
        }
      }
    }
  }
  Ok(actions)
}

///|
fn Session::decode_next_session_frame(
  self : Session,
  buffer : ByteQueue,
  context : @protocol.ControlStreamContext,
) -> Result[@protocol.DecodeResult[@protocol.ControlMessage], SessionError] {
  match peek_next_control_frame(buffer, context) {
    Complete(message, consumed) =>
      match message {
        GoAway(goaway) if goaway.timeout_ms > 0UL && !self.clock.initialized =>
          Err(ClockNotInitialized)
        _ => {
          buffer.consume(consumed)
          Ok(Complete(message, consumed))
        }
      }
    Invalid(error) => Ok(Invalid(error))
    Incomplete(needed) => Ok(Incomplete(needed))
  }
}

///|
fn Session::ensure_clock_for_buffered_frames(
  self : Session,
  stream : StreamId,
  buffer : ByteQueue,
) -> Result[Unit, SessionError] {
  if !self.clock.initialized && buffer_has_timed_goaway(buffer) {
    self.clock_blocked_streams[stream] = true
    Err(ClockNotInitialized)
  } else {
    Ok(())
  }
}

///|
fn Session::clock_blocked_buffer_pending(
  self : Session,
  stream : StreamId,
) -> Bool {
  match self.router.inbound_buffer(stream) {
    Some(buffer) if !buffer.is_empty() => return true
    _ => ()
  }
  match self.router.owner(stream) {
    Some(owner) if owner.is_local_response() =>
      match self.request_core(owner.key(stream)) {
        Some(core) => !core.response_buffer.is_empty()
        None => false
      }
    Some(_) | None => false
  }
}

///|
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
    if self.lifecycle.is_closed() || !self.clock_blocked_buffer_pending(stream) {
      continue
    }
    let notice_start = self.notices.length()
    match self.receive_stream_data(stream, b"") {
      Ok(more) => actions.append(more)
      Err(error) => {
        self.rollback_notices(notice_start)
        match self.resolve_error_actions(StreamData(stream, b""), error) {
          Some(handled) => {
            actions.append(handled)
            if self.lifecycle.is_closed() {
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
  self.router.has_inbound_buffer(stream)
}
