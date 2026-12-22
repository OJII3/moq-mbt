///|
priv struct WebTransportTransport {
  connection : WebTransportConnection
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
        Err(_) => settle(WriteFailed(Unavailable))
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
  let reason = @utf8.decode_lossy(reason)
  match self.connection.close(code.reinterpret_as_int64(), reason) {
    Ok(_) => ()
    Err(_) => ignore(self.connection.close(0L, ""))
  }
}

///|
/// Drives a Sans-I/O session over a WebTransport connection. Session
/// mutations happen synchronously on the JS event loop; I/O promises feed
/// their results back as events and never block the receive pumps.
pub struct WebTransportSessionDriver {
  connection : WebTransportConnection
  priv driver : @driver.SessionDriver[WebTransportTransport]
  notice_waiters : @deque.Deque[(@session.SessionNotice?) -> Unit]
  opened_stream_waiters : @deque.Deque[
    ((@session.StreamPurpose, @session.StreamId)?) -> Unit,
  ]
  mut active : Bool
  mut clock_timer : Int32?
  mut clock_scheduled_deadline : UInt64?
  mut datagram_read_ended : Bool
  mut datagram_capability : WebTransportDatagramCapability?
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
    clock_timer: None,
    clock_scheduled_deadline: None,
    datagram_read_ended: false,
    datagram_capability: None,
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
) -> WebTransportSessionDriver {
  WebTransportSessionDriver::with_config(
    connection,
    session,
    @driver.SessionDriverConfig::default(),
  )
}

///|
/// Create a WebTransport driver and remove the Native-only PATH and AUTHORITY
/// setup parameters. Their WebTransport equivalents come from the URL. Pass
/// `desired_subscriptions` to restore those subscriptions after SETUP and
/// `config` to override the session buffer and tombstone limits.
pub fn WebTransportSessionDriver::from_setup(
  connection : WebTransportConnection,
  setup : @protocol.Setup,
  desired_subscriptions~ : Array[@session.DesiredSubscription] = [],
  config~ : @session.SessionConfig = @session.SessionConfig::default(),
) -> Result[WebTransportSessionDriver, @protocol.CodecError] {
  match
    @session.Session::new(
      Client,
      Draft22,
      setup.for_webtransport(),
      desired_subscriptions~,
      config~,
    ) {
    Ok(session) => Ok(WebTransportSessionDriver::new(connection, session))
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
pub fn WebTransportSessionDriver::start(
  self : WebTransportSessionDriver,
) -> Result[Unit, @driver.SessionDriverFailureReason] {
  if self.active {
    return Ok(())
  }
  self.active = true
  self.refresh_datagram_capability()
  match self.driver.failure() {
    Some(error) => {
      self.fail_close()
      return Err(error)
    }
    None => ()
  }
  self.read_stream_events()
  self.read_datagrams()
  self.read_close()
  self.run_clock()
  ignore(
    self.connection
    .ready()
    .then(fn(result) {
      if self.active {
        match result {
          Ok(_) => {
            self.refresh_datagram_capability()
            match self.operations().start() {
              Ok(_) => ()
              Err(Session(_)) => self.fail_close()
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
/// Count active streams and report the last local stream drop reason.
pub fn WebTransportSessionDriver::stream_statistics(
  self : WebTransportSessionDriver,
) -> WebTransportStreamStatistics {
  self.connection.stream_statistics()
}

///|
/// Return a driver-owned handle for running session operations. Operations
/// share the driver clock, drain session notices, and route emitted actions
/// through the driver's bounded pending queue and pump.
pub fn WebTransportSessionDriver::operations(
  self : WebTransportSessionDriver,
) -> @driver.SessionOperations {
  self.driver.operations()
}

///|
/// Receive the next session notice from the driver's bounded queue. The
/// returned Promise remains pending until a notice arrives or the driver ends.
/// Queued notices are delivered before `None` after the session ends.
pub fn WebTransportSessionDriver::next_notice(
  self : WebTransportSessionDriver,
) -> @js.Promise[@session.SessionNotice?] {
  self.flush()
  match self.driver.pop_notice() {
    Some(notice) => @js.Promise::resolve(Some(notice))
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
    Some(stream) => @js.Promise::resolve(Some(stream))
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
  } else {
    self.schedule_clock()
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
  self.driver.receive(event)
  match event {
    PeerClosed(_) => self.finish()
    StreamData(_, _) | DatagramReceived(_) => ()
    _ => self.refresh_datagram_capability()
  }
}

///|
fn WebTransportSessionDriver::read_stream_events(
  self : WebTransportSessionDriver,
) -> Unit {
  if !self.active {
    return
  }
  ignore(
    self.connection
    .next_stream_event()
    .then(fn(event) {
      let mut stop_reading = false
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
          self.driver.receive(StreamDataCommitted(StreamId(stream)))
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
        StreamAcceptFailed(_) => {
          stop_reading = true
          self.fail_unavailable()
        }
        // The connection.closed() promise carries the close cause into the
        // session state machine. Stop this reader while it is being handled.
        ConnectionClosed(_) => stop_reading = true
      }
      if !stop_reading {
        self.read_stream_events()
      }
      @js.Promise::resolve(())
    })
    .catch_(fn(_) {
      self.fail_unavailable()
      @js.Promise::resolve(())
    }),
  )
}

///|
fn WebTransportSessionDriver::read_datagrams(
  self : WebTransportSessionDriver,
) -> Unit {
  if !self.active {
    return
  }
  ignore(
    self.connection
    .next_datagram()
    .then(fn(event) {
      let mut continue_reading = true
      match event {
        DatagramReceived(bytes) => self.receive_event(DatagramReceived(bytes))
        DatagramReceiveQueueFull =>
          self.receive_event(TransportFailed(QueueOverflow))
        DatagramsClosed => {
          continue_reading = false
          self.datagram_read_ended = true
          self.datagram_capability = Some({ enabled: false, max_length: 0, })
          self.receive_event(
            DatagramSendCapabilityChanged(enabled=false, max_length=0),
          )
        }
        DatagramReceiveFailed(_) => {
          continue_reading = false
          self.datagram_read_ended = true
          self.datagram_capability = Some({ enabled: false, max_length: 0, })
          self.fail_unavailable()
        }
      }
      if continue_reading {
        self.read_datagrams()
      }
      @js.Promise::resolve(())
    })
    .catch_(fn(_) {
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
      self.driver.receive(
        DatagramSendCapabilityChanged(
          enabled=capability.enabled,
          max_length=capability.max_length,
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
let fallback_clock_interval_ms : Int32 = 1000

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
    None => fallback_clock_interval_ms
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
  if self.clock_timer is Some(timer) {
    ffi_webtransport_clear_timeout(timer)
  }
  self.clock_timer = None
  self.clock_scheduled_deadline = None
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
  ignore(self.connection.close(0L, "session driver failed"))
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
