///|
#warnings("-missing_doc")
pub(open) trait NativeConnectionOps: ConnectionOps {
  /// Block for the next transport event, or return `Timeout`.
  fn next_event(Self, Int32) -> Event raise TransportError
  /// The MoQ version offered before negotiation.
  fn offered_version(Self) -> @protocol.Version
  /// The ALPN selected by TLS, or `None` before the handshake completes.
  fn negotiated_alpn(Self) -> Bytes? raise TransportError
  /// The MoQ version selected by negotiation, or `None` before negotiation
  /// completes or when the negotiated protocol is unsupported. Raw QUIC derives
  /// it from the TLS ALPN; WebTransport derives it from `WT-Protocol`.
  fn negotiated_version(Self) -> @protocol.Version? raise TransportError
  fn datagram_send_capability(Self) -> DatagramSendCapability raise TransportError
  /// Close the connection, waiting at most two transport close timeouts
  /// (normal shutdown, then forced shutdown). `clock` supplies the monotonic
  /// time used to measure those timeouts.
  fn close_connection_now(Self, Int64, () -> UInt64) -> Unit
}

///|
pub impl NativeConnectionOps for Connection with fn next_event(self, timeout_ms) {
  self.next_event(timeout_ms)
}

///|
pub impl NativeConnectionOps for Connection with fn offered_version(self) {
  self.offered_version()
}

///|
pub impl NativeConnectionOps for Connection with fn negotiated_alpn(self) {
  self.negotiated_alpn()
}

///|
pub impl NativeConnectionOps for Connection with fn negotiated_version(self) {
  self.negotiated_version()
}

///|
pub impl NativeConnectionOps for Connection with fn datagram_send_capability(
  self,
) {
  self.datagram_send_capability()
}

///|
pub impl NativeConnectionOps for Connection with fn close_connection_now(
  self,
  code,
  clock,
) {
  self.close(error_code=code, clock~)
}

///|
/// Why `NativeClient::connect` or `NativeClient::from_connection` could not
/// produce a ready native client, or why pumping it failed.
#derive(Debug)
#non_exhaustive
pub(all) enum NativeClientError {
  /// The QUIC connection failed while connecting or pumping events.
  Connection(TransportError)
  /// The QUIC connection could not be initialized before the handshake.
  ConnectSetup(TransportError)
  /// The QUIC transport failed with this MsQuic status.
  TransportClosed(Int32)
  /// The TLS handshake selected an ALPN this build does not implement.
  UnsupportedAlpn(String)
  /// The local SETUP options were rejected by the session.
  InvalidSetup(@session.SessionError)
  /// Starting the server-side session operations failed.
  Start(@driver.SessionOperationError)
  /// The driver entered its terminal failure state.
  DriverFailed(@driver.SessionDriverFailureReason)
  /// The session ended before the operation completed.
  SessionEnded(@session.SessionEnd)
  /// The peer closed the connection.
  PeerClosed(Int64)
  /// No QUIC connection was established before the connect deadline.
  ConnectTimeout
  /// No MoQ SETUP arrived before the setup deadline.
  SetupTimeout
  /// No handshake or notice arrived before the timeout.
  Timeout
}

///|
pub extend NativeClientError with @moonbitlang/core/debug.Debug::{to_repr}

///|
#warnings("-missing_doc")
pub fn NativeClientError::message(self : NativeClientError) -> String {
  match self {
    Connection(error) => "QUIC connection failed: \{error.message()}"
    ConnectSetup(error) =>
      "could not initialize the QUIC connection: \{error.message()}"
    TransportClosed(status) => "QUIC transport failed (status \{status})"
    UnsupportedAlpn(alpn) =>
      "transport negotiated an unsupported MoQ ALPN: \{alpn}"
    InvalidSetup(error) => "invalid client setup: \{error.message()}"
    Start(error) => "could not start the session: \{error.message()}"
    DriverFailed(reason) => "session driver failed: \{reason.message()}"
    SessionEnded(end) => end.message()
    PeerClosed(code) => "connection closed by the peer (code \{code})"
    ConnectTimeout => "timed out connecting the QUIC transport"
    SetupTimeout => "timed out waiting for the MoQ SETUP handshake"
    Timeout => "timed out waiting for the MoQ SETUP handshake"
  }
}

///|
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum NativeClientWait[T] {
  /// The requested notice or opened stream is available.
  Value(T)
  /// The requested timeout expired, or input backpressure prevented progress
  /// until the caller drains notices and retries.
  Timeout
  /// The session ended and no further item will be produced.
  Ended
}

///|
struct NativeClient[C] {
  connection : C
  driver : QuicSessionDriver[C]
  version : @protocol.Version
  offered_version : @protocol.Version
  negotiated_alpn : Bytes?
  notices : @deque.Deque[@session.SessionNotice]
  opened : @deque.Deque[(@session.StreamPurpose, @session.StreamId)]
  stream_purposes : Map[@session.StreamId, @session.StreamPurpose]
  stream_purpose_order : @deque.Deque[@session.StreamId]
  clock : () -> UInt64
  mut close_code : Int64?
  mut session_end : @session.SessionEnd?
}

///|
let native_client_handshake_slice_ms : Int32 = 100

///|
let native_client_poll_sleep_ms : Int32 = 1

///|
/// Bounded FIFO history for `stream_purpose`: 1024 entries covers the default
/// active-stream window (64 per direction) with ample room for recently
/// finished streams while keeping per-client memory bounded on long-lived
/// sessions. Older stream IDs are evicted and return `None`.
let native_client_stream_purpose_limit : Int32 = 1024

///|
/// Begin a non-blocking close for a failed or cancelled async handshake. The
/// connection is abandoned after at most two forced close polls so a stalled
/// shutdown cannot hold the cooperative scheduler.
fn[C : NativeConnectionOps] native_client_abandon_connection(
  connection : C,
  clock : () -> UInt64,
) -> Unit {
  ConnectionOps::close_connection(connection, 0)
  ignore(ConnectionOps::poll_close_connection(connection, clock(), 0UL))
  ignore(ConnectionOps::poll_close_connection(connection, clock(), 0UL))
}

///|
/// Process one connect-phase transport event. Returns the ready client once
/// `Connected` has been observed and the session has been started, `None` for
/// events that do not finish the connect phase, and an error for terminal
/// events. The connection itself is left open; callers own cleanup on error.
fn[C : NativeConnectionOps] native_client_connect_event(
  connection : C,
  event : Event,
  setup : @protocol.Setup,
  session_config : @session.SessionConfig,
  driver_config : @driver.SessionDriverConfig,
  clock : () -> UInt64,
) -> Result[NativeClient[C]?, NativeClientError] {
  match event {
    Connected => {
      let negotiated_version : @protocol.Version? = connection.negotiated_version() catch {
        error => return Err(Connection(error))
      }
      let version = match negotiated_version {
        Some(value) => value
        None => {
          let negotiated : Bytes? = connection.negotiated_alpn() catch {
            error => return Err(Connection(error))
          }
          return match negotiated {
            Some(alpn) => Err(UnsupportedAlpn(@utf8.decode_lossy(alpn)))
            None =>
              Err(
                Connection(
                  TransportError("transport did not report a negotiated ALPN"),
                ),
              )
          }
        }
      }
      let offered_version = connection.offered_version()
      let negotiated_alpn : Bytes? = connection.negotiated_alpn() catch {
        _ => None
      }
      let session = match
        @session.Session::new(Client, version, setup, config=session_config) {
        Ok(value) => value
        Err(error) => return Err(InvalidSetup(error))
      }
      let driver = QuicSessionDriver::new(
        connection,
        session,
        driver_config~,
        clock~,
      )
      let capability = connection.datagram_send_capability() catch {
        error => return Err(Connection(error))
      }
      ignore(
        driver.handle_transport_event(DatagramSendCapabilityChanged(capability)),
      )
      let operations = driver.operations()
      match operations.start() {
        Ok(_) => ()
        Err(error) => return Err(Start(error))
      }
      let client = NativeClient::{
        connection,
        driver,
        version,
        offered_version,
        negotiated_alpn,
        notices: @deque.from_array([]),
        opened: @deque.from_array([]),
        stream_purposes: Map([]),
        stream_purpose_order: @deque.from_array([]),
        clock,
        close_code: None,
        session_end: None,
      }
      client.drain_driver()
      Ok(Some(client))
    }
    PeerClosed(code) => Err(PeerClosed(code))
    TransportClosed(status) => Err(TransportClosed(status))
    TransportFailed(error) => Err(Connection(error))
    AllocationFailed =>
      Err(Connection(TransportError("transport allocation failed")))
    _ => Ok(None)
  }
}

///|
/// Feed one notice observed while waiting for the peer SETUP. Returns `true`
/// once the handshake is complete and `false` when the notice was queued as
/// early output.
fn native_client_setup_notice(
  notice : @session.SessionNotice,
  early : Array[@session.SessionNotice],
) -> Result[Bool, NativeClientError] {
  match notice {
    Control(HandshakeCompleteNotice(_)) => Ok(true)
    Lifecycle(SessionEndedNotice(end)) => Err(SessionEnded(end))
    _ => {
      early.push(notice)
      Ok(false)
    }
  }
}

///|
/// Restore notices received before SETUP ahead of any later notices, keeping
/// their original order.
fn[C] NativeClient::restore_early_notices(
  self : NativeClient[C],
  early : Array[@session.SessionNotice],
) -> Unit {
  for index in 0..<early.length() {
    self.notices.push_front(early[early.length() - 1 - index])
  }
}

///|
/// Connect to a native MoQ endpoint, negotiate the version from the ALPN, and
/// wait until the peer's SETUP has been received. `setup` is the local client
/// SETUP.
///
/// `trust` selects how the server certificate is verified. `version` is the
/// MoQ version offered in TLS ALPN and passed to `Connection::connect_with_trust`.
/// `connect_timeout_ms` bounds the QUIC connect phase in milliseconds and
/// defaults to `transport_config.handshake_timeout_ms`.
/// When `setup_timeout_ms` is `None`, it bounds the whole synchronous handshake
/// as a single deadline shared by connect and SETUP. When `setup_timeout_ms`
/// is `Some(value)`, `connect_timeout_ms` bounds only the QUIC connect phase
/// and the MoQ SETUP phase starts a fresh `value`-millisecond deadline after
/// QUIC connects, so the SETUP deadline can exceed the connect deadline. A
/// zero timeout expires immediately. This synchronous API reports timeouts as
/// `Timeout`; use `connect_async` for separate `ConnectTimeout` /
/// `SetupTimeout` reporting.
pub fn NativeClient::connect(
  host : String,
  port : Int32,
  setup : @protocol.Setup,
  trust~ : Trust = System,
  version~ : @protocol.Version = Draft22,
  transport_config~ : TransportConfig = TransportConfig::default(),
  session_config~ : @session.SessionConfig = @session.SessionConfig::default(),
  driver_config~ : @driver.SessionDriverConfig = @driver.SessionDriverConfig::default(),
  connect_timeout_ms~ : UInt64? = None,
  setup_timeout_ms~ : UInt64? = None,
  clock~ : () -> UInt64 = fn() { monotonic_now_ms() },
) -> Result[NativeClient[Connection], NativeClientError] {
  let connection = Connection::connect_with_trust(
    host,
    port,
    trust~,
    config=transport_config,
    version~,
  ) catch {
    error => return Err(ConnectSetup(error))
  }
  let connect_timeout = match connect_timeout_ms {
    Some(value) => value
    None => transport_config.handshake_timeout_ms.to_uint64()
  }
  NativeClient::from_connection(
    connection,
    setup,
    session_config~,
    driver_config~,
    connect_timeout_ms=Some(connect_timeout),
    setup_timeout_ms~,
    clock~,
  )
}

///|
/// Build a facade around an already-created connection. The connection must
/// not have been accepted or connected into a session yet. The facade waits
/// for the TLS handshake, selects the session version from the negotiated
/// ALPN, starts the session, and waits for the peer SETUP.
///
/// `connect_timeout_ms` bounds the QUIC connect phase in milliseconds and
/// defaults to `TransportConfig::default().handshake_timeout_ms`.
/// `setup_timeout_ms` is `None` by default, which keeps the legacy single
/// deadline for connect and SETUP; `Some(value)` bounds only the MoQ SETUP
/// phase after QUIC connects. A zero timeout expires immediately. This
/// synchronous API reports timeouts as `Timeout`; use
/// `from_connection_async` for separate `ConnectTimeout` / `SetupTimeout`.
pub fn[C : NativeConnectionOps] NativeClient::from_connection(
  connection : C,
  setup : @protocol.Setup,
  session_config~ : @session.SessionConfig = @session.SessionConfig::default(),
  driver_config~ : @driver.SessionDriverConfig = @driver.SessionDriverConfig::default(),
  connect_timeout_ms~ : UInt64? = None,
  setup_timeout_ms~ : UInt64? = None,
  clock~ : () -> UInt64 = fn() { monotonic_now_ms() },
) -> Result[NativeClient[C], NativeClientError] {
  let connect_timeout = match connect_timeout_ms {
    Some(value) => value
    None => TransportConfig::default().handshake_timeout_ms.to_uint64()
  }
  let connect_deadline = clock() + connect_timeout
  let mut client : NativeClient[C]? = None
  while client is None {
    if clock() >= connect_deadline {
      connection.close_connection_now(0, clock)
      return Err(Timeout)
    }
    let event = connection.next_event(native_client_handshake_slice_ms) catch {
      error => {
        connection.close_connection_now(0, clock)
        return Err(Connection(error))
      }
    }
    match
      native_client_connect_event(
        connection, event, setup, session_config, driver_config, clock,
      ) {
      Ok(Some(value)) => client = Some(value)
      Ok(None) => ()
      Err(error) => {
        connection.close_connection_now(0, clock)
        return Err(error)
      }
    }
  }
  let client = client.unwrap()
  let setup_deadline = match setup_timeout_ms {
    Some(value) => clock() + value
    None => connect_deadline
  }
  let early : Array[@session.SessionNotice] = []
  let mut handshake_complete = false
  while !handshake_complete {
    let now = clock()
    if now >= setup_deadline {
      client.close()
      return Err(Timeout)
    }
    let remaining = setup_deadline - now
    let wait : Int32 = if remaining >
      native_client_handshake_slice_ms.to_uint64() {
      native_client_handshake_slice_ms
    } else {
      remaining.to_int()
    }
    match client.next_notice(timeout_ms=wait) {
      Ok(Value(notice)) =>
        match native_client_setup_notice(notice, early) {
          Ok(true) => handshake_complete = true
          Ok(false) => ()
          Err(error) => {
            client.close()
            return Err(error)
          }
        }
      Ok(Timeout) => ()
      Ok(Ended) => {
        client.close()
        let code = match client.close_code {
          Some(value) => value
          None => 0L
        }
        return Err(PeerClosed(code))
      }
      Err(error) => {
        client.close()
        return Err(error)
      }
    }
  }
  client.restore_early_notices(early)
  Ok(client)
}

///|
/// Connect to a native MoQ endpoint without blocking the cooperative scheduler
/// and wait until the peer's SETUP has been received. This is the cancellable
/// counterpart of `connect`: polling uses non-blocking transport reads and
/// `@async.sleep`, and cancellation closes the connection before returning.
///
/// `connect_timeout_ms` bounds the QUIC connect phase in milliseconds and
/// defaults to `transport_config.handshake_timeout_ms`. `setup_timeout_ms`
/// bounds the MoQ SETUP phase after QUIC connects and defaults to the
/// effective connect timeout (the resolved `connect_timeout_ms`), so setting
/// only `connect_timeout_ms` also bounds SETUP. Both are measured on `clock`;
/// zero expires immediately. The returned client uses `clock` (default
/// `monotonic_now_ms`) as its session clock.
pub async fn NativeClient::connect_async(
  host : String,
  port : Int32,
  setup : @protocol.Setup,
  trust~ : Trust = System,
  version~ : @protocol.Version = Draft22,
  transport_config~ : TransportConfig = TransportConfig::default(),
  session_config~ : @session.SessionConfig = @session.SessionConfig::default(),
  driver_config~ : @driver.SessionDriverConfig = @driver.SessionDriverConfig::default(),
  connect_timeout_ms~ : UInt64? = None,
  setup_timeout_ms~ : UInt64? = None,
  clock~ : () -> UInt64 = fn() { monotonic_now_ms() },
) -> Result[NativeClient[Connection], NativeClientError] {
  let connection = Connection::connect_with_trust(
    host,
    port,
    trust~,
    config=transport_config,
    version~,
  ) catch {
    error => return Err(ConnectSetup(error))
  }
  let connect_timeout = match connect_timeout_ms {
    Some(value) => value
    None => transport_config.handshake_timeout_ms.to_uint64()
  }
  let setup_timeout = match setup_timeout_ms {
    Some(value) => value
    None => connect_timeout
  }
  NativeClient::from_connection_async(
    connection,
    setup,
    session_config~,
    driver_config~,
    connect_timeout_ms=Some(connect_timeout),
    setup_timeout_ms=Some(setup_timeout),
    clock~,
  )
}

///|
/// Drive the QUIC connect and MoQ SETUP handshake over any
/// `NativeConnectionOps` connection without blocking the cooperative
/// scheduler. `connect_timeout_ms` bounds the QUIC connect phase in
/// milliseconds and `setup_timeout_ms` bounds the MoQ SETUP phase after QUIC
/// connects; each defaults to
/// `TransportConfig::default().handshake_timeout_ms`. Both are measured on
/// `clock` and zero expires immediately. Cancellation and every error path
/// close the connection before returning.
pub async fn[C : NativeConnectionOps] NativeClient::from_connection_async(
  connection : C,
  setup : @protocol.Setup,
  session_config~ : @session.SessionConfig = @session.SessionConfig::default(),
  driver_config~ : @driver.SessionDriverConfig = @driver.SessionDriverConfig::default(),
  connect_timeout_ms~ : UInt64? = None,
  setup_timeout_ms~ : UInt64? = None,
  clock~ : () -> UInt64 = fn() { monotonic_now_ms() },
) -> Result[NativeClient[C], NativeClientError] {
  let connect_timeout = match connect_timeout_ms {
    Some(value) => value
    None => TransportConfig::default().handshake_timeout_ms.to_uint64()
  }
  let setup_timeout = match setup_timeout_ms {
    Some(value) => value
    None => TransportConfig::default().handshake_timeout_ms.to_uint64()
  }
  let mut handoff = false
  defer (if !handoff { native_client_abandon_connection(connection, clock) })
  let connect_deadline = clock() + connect_timeout
  let mut client : NativeClient[C]? = None
  while client is None {
    let event = connection.next_event(0) catch {
      error => return Err(Connection(error))
    }
    match event {
      Timeout =>
        if clock() >= connect_deadline {
          return Err(ConnectTimeout)
        } else {
          @async.sleep(native_client_poll_sleep_ms)
        }
      _ =>
        match
          native_client_connect_event(
            connection, event, setup, session_config, driver_config, clock,
          ) {
          Ok(Some(value)) => client = Some(value)
          Ok(None) =>
            if clock() >= connect_deadline {
              return Err(ConnectTimeout)
            }
          Err(error) => return Err(error)
        }
    }
  }
  let client = client.unwrap()
  let setup_deadline = clock() + setup_timeout
  let early : Array[@session.SessionNotice] = []
  let mut handshake_complete = false
  while !handshake_complete {
    match client.next_notice(timeout_ms=0) {
      Ok(Value(notice)) =>
        match native_client_setup_notice(notice, early) {
          Ok(true) => handshake_complete = true
          Ok(false) => if clock() >= setup_deadline { return Err(SetupTimeout) }
          Err(error) => return Err(error)
        }
      Ok(Timeout) =>
        if clock() >= setup_deadline {
          return Err(SetupTimeout)
        } else {
          @async.sleep(native_client_poll_sleep_ms)
        }
      Ok(Ended) => {
        let code = match client.close_code {
          Some(value) => value
          None => 0L
        }
        return Err(PeerClosed(code))
      }
      Err(error) => return Err(error)
    }
  }
  client.restore_early_notices(early)
  handoff = true
  Ok(client)
}

///|
/// The MoQ version selected for this session from the transport negotiation.
pub fn[C] NativeClient::version(self : NativeClient[C]) -> @protocol.Version {
  self.version
}

///|
/// The MoQ version selected for this session from the transport negotiation.
/// Equivalent to `version`; matches the browser facade accessor name.
pub fn[C] NativeClient::negotiated_version(
  self : NativeClient[C],
) -> @protocol.Version {
  self.version
}

///|
/// The MoQ version this client offered to the transport.
pub fn[C] NativeClient::offered_version(
  self : NativeClient[C],
) -> @protocol.Version {
  self.offered_version
}

///|
/// The ALPN selected by TLS at connect time, or `None` when the transport did
/// not report one.
pub fn[C] NativeClient::negotiated_alpn(self : NativeClient[C]) -> Bytes? {
  self.negotiated_alpn
}

///|
/// The last `SessionEndedNotice` observed by this client, if any. Useful for
/// classifying whether a session end is terminal; retained after the notice is
/// drained from `next_notice` / `take_notices`.
pub fn[C] NativeClient::session_end(
  self : NativeClient[C],
) -> @session.SessionEnd? {
  self.session_end
}

///|
/// The purpose of a stream opened by this client's session, or `None` when the
/// stream is unknown or has been evicted from the bounded history. The history
/// retains the most recent 1024 opened streams (FIFO) as a bounded best-effort
/// lookup: a long-lived session with more streams returns `None` for older
/// IDs, so callers that must classify arbitrarily old streams should record
/// the mapping when the opened stream or notice is observed. Streams are
/// recorded when opened streams are drained from the driver, before terminal
/// stream notices are consumed, so a notice's stream can still be looked up
/// after cleanup.
pub fn[C] NativeClient::stream_purpose(
  self : NativeClient[C],
  stream : @session.StreamId,
) -> @session.StreamPurpose? {
  self.stream_purposes.get(stream)
}

///|
/// The session operations handle for this client. Operations are rejected
/// once the session closes or the driver fails.
pub fn[C : NativeConnectionOps] NativeClient::operations(
  self : NativeClient[C],
) -> @driver.SessionOperations {
  self.driver.operations()
}

///|
/// Earliest driver deadline in the shared monotonic clock, if any.
pub fn[C] NativeClient::next_deadline_ms(self : NativeClient[C]) -> UInt64? {
  self.driver.next_deadline_ms()
}

///|
/// Advance the shared clock and pump deadline-driven session work. New
/// notices and opened streams are queued for `next_notice` /
/// `next_opened_stream`.
pub fn[C : NativeConnectionOps] NativeClient::tick(
  self : NativeClient[C],
) -> Unit {
  self.driver.tick()
  self.drain_driver()
}

///|
/// Whether the driver is holding session output that does not fit its bounded
/// queues. Stop producing new session operations until it clears; blocking
/// `next_notice` / `next_opened_stream` calls drain it. Transport events are
/// still read while only output is staged.
pub fn[C] NativeClient::backpressured(self : NativeClient[C]) -> Bool {
  self.driver.backpressured()
}

///|
/// Whether the driver needs the caller to drain session notices before it can
/// consume more transport events. Only this condition stops event delivery;
/// output-side backpressure alone does not.
pub fn[C] NativeClient::input_backpressured(self : NativeClient[C]) -> Bool {
  self.driver.input_backpressured()
}

///|
/// Whether the session reached a terminal state or the driver failed. Output
/// already queued may still be drained after this returns true.
pub fn[C] NativeClient::is_closed(self : NativeClient[C]) -> Bool {
  self.driver.is_closed()
}

///|
/// Close the underlying connection immediately (blocking until transport
/// shutdown), using `error_code` as the close code sent to the peer. This does
/// not itself close the MoQ session or emit `SessionEnded`; use `close_async`
/// for a bounded graceful shutdown that does not block the cooperative
/// scheduler.
pub fn[C : NativeConnectionOps] NativeClient::close(
  self : NativeClient[C],
  error_code~ : Int64 = 0,
) -> Unit {
  self.driver.pump.begin_close(error_code~)
  self.connection.close_connection_now(error_code, self.clock)
}

///|
/// Close the connection without blocking the cooperative scheduler.
/// `timeout_ms` is the graceful-shutdown budget in milliseconds, measured on
/// `clock` (default `monotonic_now_ms`). The graceful poll timeout is
/// `max(1, timeout_ms / 2)` so a stalled shutdown fits within the budget; after
/// the deadline, or immediately when `timeout_ms` is zero, forced shutdown is
/// polled with `timeout_ms = 0` at most twice. This function is `nocancel` so
/// shutdown cannot be interrupted midway and leave the connection unreleased.
pub async fn[C : NativeConnectionOps] NativeClient::close_async(
  self : NativeClient[C],
  error_code~ : Int64 = 0,
  timeout_ms~ : UInt64 = 0,
  clock~ : () -> UInt64 = fn() { monotonic_now_ms() },
) -> Unit nocancel {
  self.driver.pump.begin_close(error_code~)
  let deadline = clock() + timeout_ms
  let grace_ms : UInt64 = if timeout_ms == 0UL {
    0UL
  } else {
    let half = timeout_ms / 2UL
    if half < 1UL {
      1UL
    } else {
      half
    }
  }
  if grace_ms > 0UL {
    let mut released = self.driver.pump.poll_close(clock(), grace_ms)
    while !released && clock() < deadline {
      @async.protect_from_cancel(async fn() {
        @async.sleep(native_client_poll_sleep_ms)
      })
      released = self.driver.pump.poll_close(clock(), grace_ms)
    }
    if released {
      return
    }
  }
  let mut attempts = 0
  while attempts < 2 {
    if self.driver.pump.poll_close(clock(), 0UL) {
      break
    }
    attempts += 1
  }
}

///|
/// Drain notices that are already available without waiting for transport
/// events.
pub fn[C : NativeConnectionOps] NativeClient::take_notices(
  self : NativeClient[C],
) -> Array[@session.SessionNotice] {
  self.drain_driver()
  let notices = self.notices.to_array()
  self.notices.clear()
  notices
}

///|
/// Drain opened streams that are already available without waiting for
/// transport events.
pub fn[C : NativeConnectionOps] NativeClient::take_opened_streams(
  self : NativeClient[C],
) -> Array[(@session.StreamPurpose, @session.StreamId)] {
  self.drain_driver()
  let opened = self.opened.to_array()
  self.opened.clear()
  opened
}

///|
/// Wait for the next session notice, pumping transport events and resolving
/// driver backpressure internally. `timeout_ms < 0` waits until an item
/// arrives or the session ends; `Timeout` means the deadline expired or input
/// backpressure prevented progress until the caller drains notices and
/// retries; `Ended` means the session ended.
/// While the driver needs notices drained the facade drains them and pumps but
/// does not read another transport event; with a non-negative timeout it
/// returns `Timeout` when no queued notice is available so the caller can
/// drain or call `tick` and retry. Output-side backpressure (staged actions)
/// does not stop event reading, so completion events can release in-flight
/// sends.
pub fn[C : NativeConnectionOps] NativeClient::next_notice(
  self : NativeClient[C],
  timeout_ms~ : Int32 = -1,
) -> Result[NativeClientWait[@session.SessionNotice], NativeClientError] {
  self.wait_for(timeout_ms, fn() { self.notices.pop_front() })
}

///|
/// Wait for the next stream opened by a session action; timeout and
/// backpressure semantics match `next_notice`.
pub fn[C : NativeConnectionOps] NativeClient::next_opened_stream(
  self : NativeClient[C],
  timeout_ms~ : Int32 = -1,
) -> Result[
  NativeClientWait[(@session.StreamPurpose, @session.StreamId)],
  NativeClientError,
] {
  self.wait_for(timeout_ms, fn() { self.opened.pop_front() })
}

///|
fn[C : NativeConnectionOps, T] NativeClient::wait_for(
  self : NativeClient[C],
  timeout_ms : Int32,
  pop : () -> T?,
) -> Result[NativeClientWait[T], NativeClientError] {
  let deadline : UInt64? = if timeout_ms < 0 {
    None
  } else {
    Some((self.clock)() + timeout_ms.to_uint64())
  }
  while true {
    self.drain_driver()
    match pop() {
      Some(value) => return Ok(Value(value))
      None => ()
    }
    if self.driver.failed() {
      return Err(DriverFailed(self.driver.failure().unwrap()))
    }
    if self.driver.is_closed() {
      return Ok(Ended)
    }
    let wait : Int32 = match deadline {
      None => -1
      Some(end) => {
        let now = (self.clock)()
        if now >= end {
          0
        } else {
          let remaining = end - now
          if remaining > 2147483647UL {
            2147483647
          } else {
            remaining.to_int()
          }
        }
      }
    }
    match self.pump_once(wait) {
      Ok(Progressed) => ()
      Ok(TimedOut | StillInputBackpressured) => return Ok(Timeout)
      Err(error) => return Err(error)
    }
  } nobreak {
    Err(Connection(TransportError("native client polling loop exited")))
  }
}

///|
fn[C : ConnectionOps] NativeClient::drain_driver(
  self : NativeClient[C],
) -> Unit {
  for opened in self.driver.take_opened_streams() {
    self.record_opened(opened.0, opened.1)
  }
  for notice in self.driver.take_notices() {
    self.record_notice(notice)
  }
}

///|
fn[C] NativeClient::record_opened(
  self : NativeClient[C],
  purpose : @session.StreamPurpose,
  stream : @session.StreamId,
) -> Unit {
  if !self.stream_purposes.contains(stream) {
    while self.stream_purpose_order.length() >=
          native_client_stream_purpose_limit {
      let oldest = self.stream_purpose_order.pop_front().unwrap()
      self.stream_purposes.remove(oldest)
    }
    self.stream_purpose_order.push_back(stream)
  }
  self.stream_purposes.set(stream, purpose)
  self.opened.push_back((purpose, stream))
}

///|
fn[C] NativeClient::record_notice(
  self : NativeClient[C],
  notice : @session.SessionNotice,
) -> Unit {
  match notice {
    Lifecycle(SessionEndedNotice(end)) => self.session_end = Some(end)
    _ => ()
  }
  self.notices.push_back(notice)
}

///|
priv enum PumpOnceOutcome {
  Progressed
  TimedOut
  StillInputBackpressured
}

///|
fn[C : NativeConnectionOps] NativeClient::pump_once(
  self : NativeClient[C],
  timeout_ms : Int32,
) -> Result[PumpOnceOutcome, NativeClientError] {
  if self.driver.input_backpressured() {
    self.driver.pump()
    self.drain_driver()
    if self.driver.failed() {
      return Err(DriverFailed(self.driver.failure().unwrap()))
    }
    if !self.notices.is_empty() || !self.opened.is_empty() {
      return Ok(Progressed)
    }
    if self.driver.input_backpressured() {
      return Ok(StillInputBackpressured)
    }
  }
  let event = self.connection.next_event(timeout_ms) catch {
    error => return Err(Connection(error))
  }
  match event {
    Timeout => Ok(TimedOut)
    PeerClosed(code) => {
      self.close_code = Some(code)
      let result = self.deliver_event(event)
      match result {
        Err(error) => Err(error)
        Ok(_) => Ok(Progressed)
      }
    }
    LocalClosed(code) => {
      self.close_code = Some(code)
      let result = self.deliver_event(event)
      match result {
        Err(error) => Err(error)
        Ok(_) => Ok(Progressed)
      }
    }
    _ => {
      let result = self.deliver_event(event)
      match result {
        Err(error) => Err(error)
        Ok(_) => Ok(Progressed)
      }
    }
  }
}

///|
fn[C : ConnectionOps] NativeClient::deliver_event(
  self : NativeClient[C],
  event : Event,
) -> Result[Bool, NativeClientError] {
  let result = self.driver.deliver_transport_event(
    event,
    fn(notice) { self.record_notice(notice) },
    fn(purpose, stream) { self.record_opened(purpose, stream) },
  )
  self.drain_driver()
  match result {
    DriverFailed =>
      match self.driver.failure() {
        Some(reason) => Err(DriverFailed(reason))
        None => Err(Connection(TransportError("driver failed")))
      }
    Accepted | Backpressure | Closed => Ok(true)
    @driver.DriverReceiveResult::.. =>
      Err(Connection(TransportError("unexpected driver receive result")))
  }
}

///|
pub extend NativeClientWait with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend NativeClientWait with Eq::{equal, not_equal}

///|
pub impl Show for NativeClientError with fn output(self, logger) {
  logger.write_string(self.message())
}

///|
pub extend NativeClientError with Show::{output}

///|
pub extend NativeClientError with Show::{to_string}
