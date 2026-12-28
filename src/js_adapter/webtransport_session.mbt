///|
priv struct WebTransportTransport {
  connection : WebTransportConnection
}

///|
/// Browser WebTransport close codes are unsigned 32-bit integers.
let webtransport_max_close_code : Int64 = 4294967295L

///|
/// Close code used when a MoQ/QUIC close code cannot be represented by the
/// browser WebTransport API. 1 is the MoQ internal error code, so an
/// unrepresentable error never becomes a clean close.
let webtransport_unrepresentable_close_code : Int64 = 1L

///|
/// Browser WebTransport close reasons are limited to 1024 UTF-8 bytes.
let webtransport_max_close_reason_bytes : Int32 = 1024

///|
/// Internal error close code used when the browser session driver fails.
let webtransport_internal_error_close_code : Int64 = 1L

///|
/// Truncate UTF-8 text to at most `max_bytes` bytes on a character boundary.
fn truncate_utf8_bytes(text : String, max_bytes : Int32) -> String {
  let bytes = @utf8.encode(text)
  if bytes.length() <= max_bytes {
    return text
  }
  let mut end = max_bytes
  while end > 0 && (bytes[end].to_int() & 0xC0) == 0x80 {
    end -= 1
  }
  @utf8.decode_lossy(bytes[:end])
}

///|
/// Normalize a MoQ close code and reason for the browser WebTransport API.
/// The code is preserved whenever it fits the API's unsigned 32-bit range;
/// only the reason is truncated to the API's 1024-byte limit. Native QUIC
/// carries only the code, so preserving the code is the cross-platform rule.
fn webtransport_close_arguments(
  code : UInt64,
  reason : Bytes,
) -> (Int64, String) {
  let close_code = if code <=
    webtransport_max_close_code.reinterpret_as_uint64() {
    code.reinterpret_as_int64()
  } else {
    webtransport_unrepresentable_close_code
  }
  let text = @utf8.decode_lossy(reason)
  (close_code, truncate_utf8_bytes(text, webtransport_max_close_reason_bytes))
}

///|
fn datagram_write_failure_outcome(
  error : WebTransportDatagramError,
) -> @driver.TransportWriteOutcome {
  match error {
    DatagramUnavailable => WriteFailed(Unavailable)
    DatagramTooLarge(_, _) => WriteFailed(Internal)
    DatagramQueueFull => WriteFailed(Unavailable)
    DatagramConnectionClosed => WriteFailed(Closed)
    DatagramWriteFailed(failure) =>
      match failure.source {
        Some("session") => WriteFailed(Closed)
        _ => WriteFailed(Unavailable)
      }
  }
}

///|
fn open_failure_outcome(
  failure : WebTransportFailure,
) -> @session.TransportFailure {
  match failure.source {
    Some("session") => Closed
    _ => Unavailable
  }
}

///|
fn write_failure_outcome(
  failure : WebTransportFailure,
) -> @driver.TransportWriteOutcome {
  match failure.stream_error_code {
    Some(code) => WriteReset(code.reinterpret_as_uint64())
    None =>
      match failure.source {
        Some("session") => WriteFailed(Closed)
        _ => WriteCanceled
      }
  }
}

///|
priv enum StreamEventOutcome {
  KeepReading
  StopReadingForConnectionClose
  StopReadingAndFailUnavailable
}

///|
fn stream_event_outcome(event : WebTransportStreamEvent) -> StreamEventOutcome {
  match event {
    StreamAcceptFailed(_) => StopReadingAndFailUnavailable
    ConnectionClosed(_) => StopReadingForConnectionClose
    _ => KeepReading
  }
}

///|
impl @driver.SessionTransport for WebTransportTransport with fn open_stream(
  self,
  direction,
  _purpose,
  on_done,
) {
  if !self.connection.has_outgoing_stream_capacity() {
    return Retry
  }
  let opening = match direction {
    Unidirectional => self.connection.open_unidirectional()
    Bidirectional => self.connection.open_bidirectional()
    @session.StreamDirection::.. => return Fatal(Internal)
  }
  let settled = Ref(false)
  let settle = fn(outcome : @driver.TransportOpenOutcome) -> Unit {
    if !settled.val {
      settled.val = true
      ignore(
        @js.throwable(fn() { on_done(outcome) }) catch {
          ThrowError(_) => ()
        },
      )
    }
  }
  ignore(
    opening
    .then(fn(result) {
      match result {
        Ok(stream) => settle(Opened(StreamId(stream)))
        Err(failure) => settle(OpenFailed(open_failure_outcome(failure)))
      }
      @js.Promise::resolve(())
    })
    .catch_(fn(_) {
      settle(OpenFailed(Internal))
      @js.Promise::resolve(())
    }),
  )
  Accepted
}

///|
impl @driver.SessionTransport for WebTransportTransport with fn send(
  self,
  stream,
  bytes,
  fin,
  on_done,
) {
  if !self.connection.has_stream_send_capacity(bytes.length()) {
    return Retry
  }
  let writing = self.connection.write_stream(stream.to_int64(), bytes, fin~)
  let settled = Ref(false)
  let settle = fn(outcome : @driver.TransportWriteOutcome) -> Unit {
    if !settled.val {
      settled.val = true
      ignore(
        @js.throwable(fn() { on_done(outcome) }) catch {
          ThrowError(_) => ()
        },
      )
    }
  }
  ignore(
    writing
    .then(fn(result) {
      match result {
        Ok(_) => settle(Written)
        Err(failure) => settle(write_failure_outcome(failure))
      }
      @js.Promise::resolve(())
    })
    .catch_(fn(_) {
      settle(WriteFailed(Internal))
      @js.Promise::resolve(())
    }),
  )
  Accepted
}

///|
impl @driver.SessionTransport for WebTransportTransport with fn send_datagram(
  self,
  bytes,
  on_done,
) {
  match self.connection.preflight_datagram_send(bytes.length()) {
    Some(DatagramQueueFull) => return Retry
    Some(DatagramUnavailable) => return Fatal(Unavailable)
    Some(DatagramConnectionClosed) => return Fatal(Closed)
    Some(DatagramTooLarge(_, _)) => return Fatal(Internal)
    Some(DatagramWriteFailed(_)) => return Fatal(Internal)
    None => ()
  }
  let sending = self.connection.send_datagram(bytes)
  let settled = Ref(false)
  let settle = fn(outcome : @driver.TransportWriteOutcome) -> Unit {
    if !settled.val {
      settled.val = true
      ignore(
        @js.throwable(fn() { on_done(outcome) }) catch {
          ThrowError(_) => ()
        },
      )
    }
  }
  ignore(
    sending
    .then(fn(result) {
      match result {
        Ok(_) => settle(Written)
        Err(error) => settle(datagram_write_failure_outcome(error))
      }
      @js.Promise::resolve(())
    })
    .catch_(fn(_) {
      settle(WriteFailed(Internal))
      @js.Promise::resolve(())
    }),
  )
  Accepted
}

///|
impl @driver.SessionTransport for WebTransportTransport with fn abort_send(
  self,
  stream,
  code,
) -> Unit {
  ignore(
    self.connection
    .abort_stream_write(stream.to_int64(), code.reinterpret_as_int64())
    .then(fn(_) { @js.Promise::resolve(()) })
    .catch_(fn(_) { @js.Promise::resolve(()) }),
  )
}

///|
impl @driver.SessionTransport for WebTransportTransport with fn stop_receiving(
  self,
  stream,
  code,
) -> Unit {
  ignore(
    self.connection
    .cancel_stream_read(stream.to_int64(), code.reinterpret_as_int64())
    .then(fn(_) { @js.Promise::resolve(()) })
    .catch_(fn(_) { @js.Promise::resolve(()) }),
  )
}

///|
impl @driver.SessionTransport for WebTransportTransport with fn close_connection(
  self,
  code,
  reason,
) -> Unit {
  let (close_code, close_reason) = webtransport_close_arguments(code, reason)
  match self.connection.close(close_code, close_reason) {
    Ok(_) => ()
    Err(_) => ignore(self.connection.close(close_code, ""))
  }
}

///|
struct WebTransportSessionDriver {
  connection : WebTransportConnection
  driver : @driver.SessionDriver[WebTransportTransport]
  notice_waiters : @deque.Deque[(@session.SessionNotice?) -> Unit]
  opened_stream_waiters : @deque.Deque[
    ((@session.StreamPurpose, @session.StreamId)?) -> Unit,
  ]
  mut active : Bool
  mut receiving_paused : Bool
  mut receiving_stopped : Bool
  mut stream_reading : Bool
  mut datagram_reading : Bool
  mut in_flush : Bool
  mut clock_timer : Int32?
  mut clock_scheduled_deadline : UInt64?
  mut datagram_read_ended : Bool
  mut datagram_capability : WebTransportDatagramCapability?
  mut failure_reason : @driver.SessionDriverFailureReason?
  mut handshake_timer : Int32?
  mut ready_resolved : Bool
}

///|
fn WebTransportSessionDriver::with_config(
  connection : WebTransportConnection,
  session : @session.Session,
  config : @driver.SessionDriverConfig,
) -> WebTransportSessionDriver {
  session.set_stream_delivery_capability(committed=true, abort_after_fin=false)
  let driver = @driver.SessionDriver::new(
    WebTransportTransport::{ connection, },
    session,
    config,
  )
  driver.set_clock(fn() { ffi_webtransport_monotonic_now().to_uint64() })
  let result = WebTransportSessionDriver::{
    connection,
    driver,
    notice_waiters: @deque.from_array([]),
    opened_stream_waiters: @deque.from_array([]),
    active: false,
    receiving_paused: false,
    receiving_stopped: false,
    stream_reading: false,
    datagram_reading: false,
    in_flush: false,
    clock_timer: None,
    clock_scheduled_deadline: None,
    datagram_read_ended: false,
    datagram_capability: None,
    failure_reason: None,
    handshake_timer: None,
    ready_resolved: false,
  }
  result.driver.set_update_handler(fn() { result.flush() })
  result
}

///|
/// Create an inactive driver for an established connection; call `start` to
/// begin I/O and advertise datagram capability.
pub fn WebTransportSessionDriver::new(
  connection : WebTransportConnection,
  session : @session.Session,
  driver_config~ : @driver.SessionDriverConfig = @driver.SessionDriverConfig::default(),
) -> WebTransportSessionDriver {
  WebTransportSessionDriver::with_config(connection, session, driver_config)
}

///|
/// Return a copy of `setup` without the Native-only PATH and AUTHORITY options.
/// WebTransport supplies these values through the connection URL instead.
pub fn setup_for_webtransport(setup : @protocol.Setup) -> @protocol.Setup {
  let options : Array[@protocol.SetupOption] = []
  for option in setup.options {
    if option.kind != @protocol.setup_option_path &&
      option.kind != @protocol.setup_option_authority {
      options.push(option)
    }
  }
  { options, }
}

///|
/// Pass `desired_subscriptions` to restore those subscriptions after SETUP and
/// `config` to override the session buffer and tombstone limits.
///
/// The session version comes from the WebTransport subprotocol negotiation.
/// The browser exposes the selected subprotocol only when `ready` resolves, so
/// if the connection's negotiation has not completed yet the session uses the
/// version this client offered; the same negotiation promise rejects any other
/// subprotocol before the session can start.
pub fn WebTransportSessionDriver::from_setup(
  connection : WebTransportConnection,
  setup : @protocol.Setup,
  desired_subscriptions~ : Array[@session.DesiredSubscription] = [],
  config~ : @session.SessionConfig = @session.SessionConfig::default(),
  driver_config~ : @driver.SessionDriverConfig = @driver.SessionDriverConfig::default(),
) -> Result[WebTransportSessionDriver, @session.SessionError] {
  let version = match connection.negotiated_version() {
    Some(version) => version
    None => connection.offered_version()
  }
  match
    @session.Session::new(
      Client,
      version,
      setup_for_webtransport(setup),
      desired_subscriptions~,
      config~,
    ) {
    Ok(session) =>
      Ok(WebTransportSessionDriver::new(connection, session, driver_config~))
    Err(error) => Err(error)
  }
}

///|
fn WebTransportSessionDriver::fail_unavailable(
  self : WebTransportSessionDriver,
) -> Unit {
  if self.active {
    self.receive_event(TransportFailed(Unavailable))
    self.fail_close()
  }
}

///|
/// Start the session, advertise Datagram capability, then process all
/// transport events until the session or connection ends.
///
/// `Ok(())` means I/O was started and the asynchronous WebTransport handshake
/// wait was scheduled; it does not mean the session is ready. Wait for the
/// `HandshakeCompleteNotice`. `Err(reason)` reports a driver that had already
/// failed synchronously. Asynchronous handshake, timeout, and session start
/// failures are reported through `failure()`, a `SessionEnded` notice when the
/// session is still live, and the connection close outcome.
///
/// The handshake wait uses `WebTransportConfig::handshake_timeout_ms` and
/// fails with `HandshakeTimeout` when it expires, mirroring the native
/// handshake deadline.
pub fn WebTransportSessionDriver::start(
  self : WebTransportSessionDriver,
) -> Result[Unit, @driver.SessionDriverFailureReason] {
  if self.active {
    return Ok(())
  }
  self.active = true
  self.receiving_stopped = false
  self.receiving_paused = false
  self.connection.resume_receiving()
  self.refresh_datagram_capability()
  match self.failure() {
    Some(error) => {
      self.fail_close()
      return Err(error)
    }
    None => ()
  }
  self.ensure_stream_reading()
  self.ensure_datagram_reading()
  self.read_close()
  self.ready_resolved = false
  let handshake_timeout_ms = self.connection.config.handshake_timeout_ms
  if handshake_timeout_ms > 0 {
    self.handshake_timer = Some(
      ffi_webtransport_set_timeout(
        fn() {
          self.handshake_timer = None
          if self.active && !self.ready_resolved {
            self.failure_reason = Some(HandshakeTimeout)
            self.receive_event(TransportFailed(Unavailable))
            self.fail_close()
          }
        },
        handshake_timeout_ms,
      ),
    )
  }
  self.run_clock()
  ignore(
    self.connection
    .ready()
    .then(fn(result) {
      self.ready_resolved = true
      match self.handshake_timer {
        Some(timer) => {
          ffi_webtransport_clear_timeout(timer)
          self.handshake_timer = None
        }
        None => ()
      }
      if self.active {
        match result {
          Ok(_) => {
            self.refresh_datagram_capability()
            match self.operations().start() {
              Ok(_) => ()
              Err(Session(error)) => {
                self.failure_reason = Some(SessionError(error))
                self.receive_event(TransportFailed(Internal))
                self.fail_close()
              }
              Err(Driver(PendingOverflow)) => {
                self.receive_event(TransportFailed(QueueOverflow))
                self.fail_close()
              }
              Err(Driver(_)) => {
                self.receive_event(TransportFailed(Internal))
                self.fail_close()
              }
            }
          }
          Err(_) => {
            self.receive_event(TransportFailed(Unavailable))
            self.fail_close()
          }
        }
      }
      @js.Promise::resolve(())
    })
    .catch_(fn(_) {
      self.fail_unavailable()
      @js.Promise::resolve(())
    }),
  )
  Ok(())
}

///|
/// The terminal failure reason recorded by the driver or by the asynchronous
/// session start, or `None` when no failure occurred.
pub fn WebTransportSessionDriver::failure(
  self : WebTransportSessionDriver,
) -> @driver.SessionDriverFailureReason? {
  match self.failure_reason {
    Some(reason) => Some(reason)
    None => self.driver.failure()
  }
}

///|
/// Count active streams and report the last local stream drop reason.
pub fn WebTransportSessionDriver::stream_statistics(
  self : WebTransportSessionDriver,
) -> WebTransportStreamStatistics {
  self.connection.stream_statistics()
}

///|
/// The MoQ version selected by the WebTransport subprotocol negotiation.
/// Returns `None` until the connection's `ready` promise resolves with an
/// accepted subprotocol.
pub fn WebTransportSessionDriver::negotiated_version(
  self : WebTransportSessionDriver,
) -> @protocol.Version? {
  self.connection.negotiated_version()
}

///|
#warnings("-missing_doc")
pub fn WebTransportSessionDriver::offered_version(
  self : WebTransportSessionDriver,
) -> @protocol.Version {
  self.connection.offered_version()
}

///|
#warnings("-missing_doc")
pub fn WebTransportSessionDriver::was_closed_locally(
  self : WebTransportSessionDriver,
) -> Bool {
  self.connection.was_closed_locally()
}

///|
/// Output-side backpressure alone does not pause the readers.
pub fn WebTransportSessionDriver::receiving_paused(
  self : WebTransportSessionDriver,
) -> Bool {
  self.connection.receiving_paused()
}

///|
/// Stop producing new session operations and drain notices and opened streams
/// to let the driver resume. Transport events are still read while only output
/// is staged; see `input_backpressured` for the reader gate.
pub fn WebTransportSessionDriver::backpressured(
  self : WebTransportSessionDriver,
) -> Bool {
  self.driver.backpressured()
}

///|
/// The adapter pauses its stream and datagram readers only while this returns
/// true.
pub fn WebTransportSessionDriver::input_backpressured(
  self : WebTransportSessionDriver,
) -> Bool {
  self.driver.input_backpressured()
}

///|
#warnings("-missing_doc")
pub fn WebTransportSessionDriver::is_closed(
  self : WebTransportSessionDriver,
) -> Bool {
  self.driver.is_closed()
}

///|
#warnings("-missing_doc")
pub fn WebTransportSessionDriver::operations(
  self : WebTransportSessionDriver,
) -> @driver.SessionOperations {
  self.driver.operations()
}

///|
/// The returned Promise remains pending until a notice arrives or the driver
/// ends. Queued notices are delivered before `None` after the session ends.
pub fn WebTransportSessionDriver::next_notice(
  self : WebTransportSessionDriver,
) -> @js.Promise[@session.SessionNotice?] {
  self.flush()
  match self.driver.pop_notice() {
    Some(notice) => {
      self.update_receive_pause()
      @js.Promise::resolve(Some(notice))
    }
    None =>
      if !self.active {
        @js.Promise::resolve(None)
      } else {
        Promise(fn(resolve, _reject) { self.notice_waiters.push_back(resolve) })
      }
  }
}

///|
/// Receive the next stream opened for a session action. This lets application
/// code retain the transport reference needed by later session operations.
pub fn WebTransportSessionDriver::next_opened_stream(
  self : WebTransportSessionDriver,
) -> @js.Promise[(@session.StreamPurpose, @session.StreamId)?] {
  self.flush()
  match self.driver.pop_opened_stream() {
    Some(stream) => {
      self.update_receive_pause()
      @js.Promise::resolve(Some(stream))
    }
    None =>
      if !self.active {
        @js.Promise::resolve(None)
      } else {
        Promise(fn(resolve, _reject) {
          self.opened_stream_waiters.push_back(resolve)
        })
      }
  }
}

///|
fn WebTransportSessionDriver::flush(self : WebTransportSessionDriver) -> Unit {
  if self.in_flush {
    return
  }
  self.in_flush = true
  let mut already_pumped = false
  while true {
    while !self.notice_waiters.is_empty() {
      match self.driver.pop_notice() {
        Some(notice) =>
          match self.notice_waiters.pop_front() {
            Some(waiter) => waiter(Some(notice))
            None => ()
          }
        None => break
      }
    }
    while !self.opened_stream_waiters.is_empty() {
      match self.driver.pop_opened_stream() {
        Some(stream) =>
          match self.opened_stream_waiters.pop_front() {
            Some(waiter) => waiter(Some(stream))
            None => ()
          }
        None => break
      }
    }
    if self.driver.failed() {
      self.finish()
      break
    }
    self.schedule_clock()
    if !already_pumped && self.active && self.driver.backpressured() {
      already_pumped = true
      self.driver.pump()
    } else {
      break
    }
  }
  self.in_flush = false
  self.update_receive_pause()
}

///|
fn WebTransportSessionDriver::feed(
  self : WebTransportSessionDriver,
  event : @session.SessionEvent,
) -> @driver.DriverReceiveResult {
  if !self.active {
    return Closed
  }
  let result = self.driver.receive(event)
  match result {
    Backpressure => self.pause_receiving()
    Closed | DriverFailed => {
      self.stop_receiving()
      self.finish()
    }
    Accepted => ()
    @driver.DriverReceiveResult::.. => {
      self.stop_receiving()
      self.finish()
    }
  }
  result
}

///|
fn WebTransportSessionDriver::pause_receiving(
  self : WebTransportSessionDriver,
) -> Unit {
  if !self.receiving_paused {
    self.receiving_paused = true
    self.connection.pause_receiving()
  }
}

///|
fn WebTransportSessionDriver::stop_receiving(
  self : WebTransportSessionDriver,
) -> Unit {
  self.receiving_stopped = true
  self.receiving_paused = true
  self.connection.pause_receiving()
}

///|
fn WebTransportSessionDriver::update_receive_pause(
  self : WebTransportSessionDriver,
) -> Unit {
  if !self.active || self.receiving_stopped {
    return
  }
  if self.driver.input_backpressured() {
    self.pause_receiving()
  } else if self.receiving_paused {
    self.receiving_paused = false
    self.connection.resume_receiving()
    self.ensure_stream_reading()
    self.ensure_datagram_reading()
  }
}

///|
fn WebTransportSessionDriver::receive_event(
  self : WebTransportSessionDriver,
  event : @session.SessionEvent,
) -> Unit {
  if !self.active {
    return
  }
  ignore(self.feed(event))
  match event {
    PeerClosed(_) => self.finish()
    StreamData(_, _) | DatagramReceived(_) => ()
    _ => self.refresh_datagram_capability()
  }
}

///|
fn WebTransportSessionDriver::ensure_stream_reading(
  self : WebTransportSessionDriver,
) -> Unit {
  if !self.active ||
    self.receiving_paused ||
    self.receiving_stopped ||
    self.stream_reading {
    return
  }
  self.stream_reading = true
  ignore(
    self.connection
    .next_stream_event()
    .then(fn(event) {
      self.stream_reading = false
      if self.active && !self.receiving_stopped {
        match event {
          LocalStreamOpened(_, _) => ()
          StreamStarted(stream, direction) =>
            self.receive_event(
              InboundStreamStarted(
                StreamId(stream),
                match direction {
                  Unidirectional => Unidirectional
                  Bidirectional => Bidirectional
                },
              ),
            )
          Data(stream, bytes) =>
            self.receive_event(StreamData(StreamId(stream), bytes))
          StreamFinished(stream) =>
            self.receive_event(InboundStreamFinished(StreamId(stream)))
          StreamDataCommitted(stream) =>
            ignore(self.feed(StreamDataCommitted(StreamId(stream))))
          StreamReset(stream, failure) => {
            let code = failure.stream_error_code
              .map(fn(c) { c.reinterpret_as_uint64() })
              .unwrap_or(0UL)
            self.receive_event(StreamReset(StreamId(stream), code))
          }
          SendStopped(stream, failure) => {
            let code = failure.stream_error_code
              .map(fn(c) { c.reinterpret_as_uint64() })
              .unwrap_or(0UL)
            self.receive_event(SendStopped(StreamId(stream), code))
          }
          StreamOverflow(stream, reason) =>
            self.receive_event(
              StreamDropped(
                StreamId(stream),
                match reason {
                  EventQueueCount => EventQueueCount
                  EventQueueBytes => EventQueueBytes
                  ActiveStreamLimit => ActiveStreamLimit
                },
              ),
            )
          StreamAcceptFailed(_) => ()
          ConnectionClosed(_) => ()
        }
        match stream_event_outcome(event) {
          KeepReading => ()
          StopReadingForConnectionClose => self.stop_receiving()
          StopReadingAndFailUnavailable => {
            self.fail_unavailable()
            self.stop_receiving()
          }
        }
      }
      self.update_receive_pause()
      self.ensure_stream_reading()
      @js.Promise::resolve(())
    })
    .catch_(fn(_) {
      self.stream_reading = false
      self.fail_unavailable()
      @js.Promise::resolve(())
    }),
  )
}

///|
fn WebTransportSessionDriver::ensure_datagram_reading(
  self : WebTransportSessionDriver,
) -> Unit {
  if !self.active ||
    self.receiving_paused ||
    self.receiving_stopped ||
    self.datagram_reading ||
    self.datagram_read_ended {
    return
  }
  self.datagram_reading = true
  ignore(
    self.connection
    .next_datagram()
    .then(fn(event) {
      self.datagram_reading = false
      if self.active && !self.receiving_stopped {
        match event {
          DatagramReceived(bytes) => self.receive_event(DatagramReceived(bytes))
          DatagramReceiveQueueFull =>
            self.receive_event(TransportFailed(QueueOverflow))
          DatagramsClosed => {
            self.datagram_read_ended = true
            self.datagram_capability = Some({ enabled: false, max_length: 0, })
            self.receive_event(
              DatagramSendCapabilityChanged(enabled=false, max_length=0),
            )
          }
          DatagramReceiveFailed(_) => {
            self.datagram_read_ended = true
            self.datagram_capability = Some({ enabled: false, max_length: 0, })
            self.fail_unavailable()
          }
        }
      }
      self.update_receive_pause()
      self.ensure_datagram_reading()
      @js.Promise::resolve(())
    })
    .catch_(fn(_) {
      self.datagram_reading = false
      if self.active {
        self.datagram_read_ended = true
        self.datagram_capability = Some({ enabled: false, max_length: 0, })
      }
      self.fail_unavailable()
      @js.Promise::resolve(())
    }),
  )
}

///|
fn WebTransportSessionDriver::refresh_datagram_capability(
  self : WebTransportSessionDriver,
) -> Unit {
  if self.active && !self.datagram_read_ended {
    let capability = self.connection.datagram_capability()
    let changed = match self.datagram_capability {
      Some(last) =>
        last.enabled != capability.enabled ||
        last.max_length != capability.max_length
      None => true
    }
    if changed {
      self.datagram_capability = Some(capability)
      ignore(
        self.feed(
          DatagramSendCapabilityChanged(
            enabled=capability.enabled,
            max_length=capability.max_length,
          ),
        ),
      )
    }
  }
}

///|
fn WebTransportSessionDriver::read_close(
  self : WebTransportSessionDriver,
) -> Unit {
  ignore(
    self.connection
    .closed()
    .then(fn(close) {
      match close {
        PeerClose(info) =>
          self.receive_event(
            PeerClosed(info.close_code.reinterpret_as_uint64()),
          )
        Failed(failure) =>
          self.receive_event(TransportFailed(open_failure_outcome(failure)))
        LocalClose => self.finish()
      }
      self.finish()
      @js.Promise::resolve(())
    })
    .catch_(fn(_) {
      self.fail_unavailable()
      @js.Promise::resolve(())
    }),
  )
}

///|
fn WebTransportSessionDriver::run_clock(
  self : WebTransportSessionDriver,
) -> Unit {
  self.schedule_clock()
}

///|
let max_clock_timer_delay_ms : UInt64 = 2147483647UL

///|
fn WebTransportSessionDriver::next_clock_delay_ms(
  self : WebTransportSessionDriver,
) -> Int32 {
  match self.driver.next_deadline_ms() {
    Some(deadline) => {
      let now = ffi_webtransport_monotonic_now().to_uint64()
      let delay = if deadline <= now { 0UL } else { deadline - now }
      if delay > max_clock_timer_delay_ms {
        max_clock_timer_delay_ms.to_int()
      } else {
        delay.to_int()
      }
    }
    None => {
      let interval = self.connection.config.liveness_clock_poll_interval_ms
      if interval < 1 {
        1
      } else {
        interval
      }
    }
  }
}

///|
fn WebTransportSessionDriver::schedule_clock(
  self : WebTransportSessionDriver,
) -> Unit {
  if !self.active {
    if self.clock_timer is Some(timer) {
      ffi_webtransport_clear_timeout(timer)
    }
    self.clock_timer = None
    self.clock_scheduled_deadline = None
    return
  }
  let deadline = self.driver.next_deadline_ms()
  let unchanged = self.clock_timer is Some(_) &&
    (match (self.clock_scheduled_deadline, deadline) {
      (None, None) => true
      (Some(scheduled), Some(next)) => scheduled == next
      _ => false
    })
  if unchanged {
    return
  }
  if self.clock_timer is Some(timer) {
    ffi_webtransport_clear_timeout(timer)
  }
  self.clock_timer = None
  self.clock_scheduled_deadline = deadline
  let delay = self.next_clock_delay_ms()
  self.clock_timer = Some(
    ffi_webtransport_set_timeout(
      fn() {
        self.clock_timer = None
        self.clock_scheduled_deadline = None
        if self.active {
          self.driver.tick()
          self.refresh_datagram_capability()
          self.flush()
        }
      },
      delay,
    ),
  )
}

///|
fn WebTransportSessionDriver::finish(self : WebTransportSessionDriver) -> Unit {
  if !self.active {
    return
  }
  self.active = false
  self.receiving_stopped = true
  self.receiving_paused = true
  self.connection.pause_receiving()
  if self.clock_timer is Some(timer) {
    ffi_webtransport_clear_timeout(timer)
  }
  self.clock_timer = None
  self.clock_scheduled_deadline = None
  match self.handshake_timer {
    Some(timer) => {
      ffi_webtransport_clear_timeout(timer)
      self.handshake_timer = None
    }
    None => ()
  }
  while !self.notice_waiters.is_empty() {
    match self.notice_waiters.pop_front() {
      Some(waiter) => waiter(None)
      None => ()
    }
  }
  while !self.opened_stream_waiters.is_empty() {
    match self.opened_stream_waiters.pop_front() {
      Some(waiter) => waiter(None)
      None => ()
    }
  }
}

///|
fn WebTransportSessionDriver::fail_close(
  self : WebTransportSessionDriver,
) -> Unit {
  self.finish()
  ignore(
    self.connection.close(
      webtransport_internal_error_close_code, "session driver failed",
    ),
  )
}

///|
extern "js" fn ffi_webtransport_monotonic_now() -> Double =
  #| () => globalThis.performance.now();

///|
extern "js" fn ffi_webtransport_set_timeout(
  callback : () -> Unit,
  delay_ms : Int32,
) -> Int32 =
  #| (callback, delay) => globalThis.setTimeout(callback, delay);

///|
extern "js" fn ffi_webtransport_clear_timeout(timer : Int32) -> Unit =
  #| timer => globalThis.clearTimeout(timer);
