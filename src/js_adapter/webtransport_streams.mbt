///|
/// The direction of a WebTransport stream.
#non_exhaustive
pub(all) enum WebTransportStreamDirection {
  Unidirectional
  Bidirectional
}

///|
/// Why a WebTransport stream was stopped locally.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum WebTransportStreamOverflowReason {
  EventQueueCount
  EventQueueBytes
  ActiveStreamLimit
}

///|
/// The stream and local limit that stopped it.
#derive(Debug, Eq)
pub(all) struct WebTransportStreamOverflow {
  stream : Int64
  reason : WebTransportStreamOverflowReason
}

///|
/// Current stream counts and overflow counters for one WebTransport connection.
/// `active_incoming` counts peer-opened streams and `active_outgoing` counts
/// locally opened streams, including bidirectional streams.
#derive(Debug, Eq)
pub(all) struct WebTransportStreamStatistics {
  active_incoming : Int32
  active_outgoing : Int32
  event_queue_count_overflows : Int32
  event_queue_byte_overflows : Int32
  active_stream_limit_overflows : Int32
  last_overflow : WebTransportStreamOverflow?
}

///|
/// An event from a browser WebTransport stream.
#non_exhaustive
pub(all) enum WebTransportStreamEvent {
  StreamStarted(Int64, WebTransportStreamDirection)
  LocalStreamOpened(Int64, WebTransportStreamDirection)
  Data(Int64, Bytes)
  StreamFinished(Int64)
  /// WebTransport close fulfilled after reaching all data committed.
  StreamDataCommitted(Int64)
  StreamReset(Int64, WebTransportFailure)
  SendStopped(Int64, WebTransportFailure)
  /// The adapter stopped this stream because a local limit was exceeded.
  StreamOverflow(Int64, WebTransportStreamOverflowReason)
  /// The adapter stopped accepting incoming streams because the accept loop failed.
  StreamAcceptFailed(WebTransportFailure)
  ConnectionClosed(WebTransportClose)
}

///|
priv struct WebTransportStreamState {
  locally_opened : Bool
  mut reader : @streams.ReadableStreamDefaultReader?
  mut writer : @streams.WritableStreamDefaultWriter?
  read_cancelled : Ref[Bool]
  write_aborted : Ref[Bool]
  write_closed : Ref[Bool]
}

///|
priv struct WebTransportStreamManager {
  raw : @js.Any
  locally_closed : Ref[Bool]
  streams : Map[Int64, WebTransportStreamState]
  mut active_incoming : Int32
  mut active_outgoing : Int32
  events : @deque.Deque[WebTransportStreamEvent]
  event_waiters : @deque.Deque[(WebTransportStreamEvent) -> Unit]
  next_stream_ref : Ref[Int64]
  pending_stream_opens : Ref[Int32]
  send_budget : SendQueueBudget
  pending_event_bytes : Ref[Int32]
  connection_ended : Ref[Bool]
  final_close : Ref[WebTransportClose?]
  read_paused : Ref[Bool]
  read_resume_waiters : @deque.Deque[(Unit) -> Unit]
  mut event_queue_count_overflows : Int32
  mut event_queue_byte_overflows : Int32
  mut active_stream_limit_overflows : Int32
  mut last_overflow : WebTransportStreamOverflow?
}

///|
let max_stream_events : Int32 = 256

///|
let max_stream_event_bytes : Int32 = 1024 * 1024

///|
let max_pending_stream_opens : Int32 = 64

///|
/// Outgoing and incoming streams have independent limits so local subscriptions
/// and Object streams cannot consume the capacity reserved for peer publishers.
let max_active_incoming_streams : Int32 = 64

///|
let max_active_outgoing_streams : Int32 = 64

///|
let max_pending_stream_sends : Int32 = 256

///|
let max_pending_stream_send_bytes : Int32 = 1024 * 1024

///|
fn release_reader_lock(reader : @streams.ReadableStreamDefaultReader) -> Unit {
  ignore(
    @js.throwable(fn() -> Result[Unit, @js.Any] {
      reader.release_lock()
      Ok(())
    }) catch {
      ThrowError(_) => Err(@js.undefined())
    },
  )
}

///|
fn release_writer_lock(writer : @streams.WritableStreamDefaultWriter) -> Unit {
  ignore(
    @js.throwable(fn() -> Result[Unit, @js.Any] {
      writer.release_lock()
      Ok(())
    }) catch {
      ThrowError(_) => Err(@js.undefined())
    },
  )
}

///|
/// Pause every stream reader and incoming-stream accept loop. Events already
/// queued in this manager remain bounded and are not discarded.
fn WebTransportStreamManager::pause_reading(
  self : WebTransportStreamManager,
) -> Unit {
  self.read_paused.val = true
}

///|
/// Resume paused stream readers and accept loops.
fn WebTransportStreamManager::resume_reading(
  self : WebTransportStreamManager,
) -> Unit {
  self.read_paused.val = false
  while !self.read_resume_waiters.is_empty() {
    match self.read_resume_waiters.pop_front() {
      Some(resolve) => resolve(())
      None => ()
    }
  }
}

///|
/// Resolve when reading is allowed to continue.
fn WebTransportStreamManager::wait_for_read_resume(
  self : WebTransportStreamManager,
) -> @js.Promise[Unit] {
  if !self.read_paused.val {
    @js.Promise::resolve(())
  } else {
    Promise(fn(resolve, _reject) { self.read_resume_waiters.push_back(resolve) })
  }
}

///|
fn WebTransportStreamManager::connection_closed(
  self : WebTransportStreamManager,
  outcome : WebTransportClose,
) -> Unit {
  self.connection_ended.val = true
  self.final_close.val = Some(outcome)
  self.shutdown_streams()
  self.resume_reading()
  self.enqueue_stream_event(ConnectionClosed(outcome))
}

///|
fn stream_event_stream(event : WebTransportStreamEvent) -> Int64 {
  match event {
    StreamStarted(stream, _)
    | LocalStreamOpened(stream, _)
    | Data(stream, _)
    | StreamFinished(stream)
    | StreamDataCommitted(stream)
    | StreamReset(stream, _)
    | SendStopped(stream, _)
    | StreamOverflow(stream, _) => stream
    StreamAcceptFailed(_) => 0L
    ConnectionClosed(_) => 0L
  }
}

///|
fn WebTransportStreamManager::active_stream_count(
  self : WebTransportStreamManager,
  locally_opened : Bool,
) -> Int32 {
  if locally_opened {
    self.active_outgoing
  } else {
    self.active_incoming
  }
}

///|
fn WebTransportStreamManager::decrement_active_stream(
  self : WebTransportStreamManager,
  locally_opened : Bool,
) -> Unit {
  if locally_opened {
    if self.active_outgoing > 0 {
      self.active_outgoing -= 1
    }
  } else if self.active_incoming > 0 {
    self.active_incoming -= 1
  }
}

///|
fn WebTransportStreamManager::statistics(
  self : WebTransportStreamManager,
) -> WebTransportStreamStatistics {
  {
    active_incoming: self.active_stream_count(false),
    active_outgoing: self.active_stream_count(true),
    event_queue_count_overflows: self.event_queue_count_overflows,
    event_queue_byte_overflows: self.event_queue_byte_overflows,
    active_stream_limit_overflows: self.active_stream_limit_overflows,
    last_overflow: self.last_overflow,
  }
}

///|
fn WebTransportStreamManager::has_outgoing_stream_capacity(
  self : WebTransportStreamManager,
) -> Bool {
  if self.connection_ended.val || self.locally_closed.val {
    return false
  }
  self.active_stream_count(true) + self.pending_stream_opens.val <
  max_active_outgoing_streams
}

///|
fn WebTransportStreamManager::has_send_capacity(
  self : WebTransportStreamManager,
  bytes_len : Int32,
) -> Bool {
  self.send_budget.has_capacity(bytes_len)
}

///|
fn WebTransportStreamManager::record_stream_overflow(
  self : WebTransportStreamManager,
  stream : Int64,
  reason : WebTransportStreamOverflowReason,
) -> Unit {
  match reason {
    EventQueueCount => self.event_queue_count_overflows += 1
    EventQueueBytes => self.event_queue_byte_overflows += 1
    ActiveStreamLimit => self.active_stream_limit_overflows += 1
  }
  self.last_overflow = Some({ stream, reason, })
}

///|
/// Stop one stream and enqueue its overflow notice even when the event queue is
/// full. The session must learn about the drop to release that stream's state.
fn WebTransportStreamManager::drop_stream_for_overflow(
  self : WebTransportStreamManager,
  stream : Int64,
  reason : WebTransportStreamOverflowReason,
) -> Unit {
  self.record_stream_overflow(stream, reason)
  self.stop_stream(stream)
  let event = StreamOverflow(stream, reason)
  match self.event_waiters.pop_front() {
    Some(waiter) => waiter(event)
    None => self.events.push_back(event)
  }
}

///|
fn WebTransportStreamManager::enqueue_stream_event(
  self : WebTransportStreamManager,
  event : WebTransportStreamEvent,
) -> Unit {
  if event is ConnectionClosed(_) {
    self.events.clear()
    self.pending_event_bytes.val = 0
    match self.event_waiters.pop_front() {
      Some(waiter) => {
        waiter(event)
        while !self.event_waiters.is_empty() {
          match self.event_waiters.pop_front() {
            Some(waiter) => waiter(event)
            None => ()
          }
        }
      }
      None => self.events.push_back(event)
    }
    return
  }
  if self.connection_ended.val || self.locally_closed.val {
    return
  }
  match self.event_waiters.pop_front() {
    Some(waiter) => {
      waiter(event)
      return
    }
    None => ()
  }
  match event {
    StreamAcceptFailed(_) => self.events.push_back(event)
    Data(stream, bytes) if bytes.length() >
      max_stream_event_bytes - self.pending_event_bytes.val =>
      self.drop_stream_for_overflow(stream, EventQueueBytes)
    _ if self.events.length() >= max_stream_events - 1 => {
      let stream = stream_event_stream(event)
      if stream != 0L {
        self.drop_stream_for_overflow(stream, EventQueueCount)
      }
    }
    Data(_, bytes) => {
      self.pending_event_bytes.val += bytes.length()
      self.events.push_back(event)
    }
    _ => self.events.push_back(event)
  }
}

///|
fn WebTransportStreamManager::stop_stream(
  self : WebTransportStreamManager,
  stream : Int64,
) -> Unit {
  match self.streams.get(stream) {
    Some(state) => {
      match state.reader {
        Some(reader) =>
          ignore(
            @js.from_async(async fn() {
              state.read_cancelled.val = true
              reader.cancel() catch {
                _ => ()
              }
            }).catch_(fn(_) { @js.Promise::resolve(()) }),
          )
        None => ()
      }
      match state.writer {
        Some(writer) =>
          ignore(
            @js.from_async(async fn() {
              state.write_aborted.val = true
              writer.abort() catch {
                _ => ()
              }
              release_writer_lock(writer)
            }).catch_(fn(_) { @js.Promise::resolve(()) }),
          )
        None => ()
      }
      self.streams.remove(stream)
      self.decrement_active_stream(state.locally_opened)
    }
    None => ()
  }
}

///|
/// Wait for the next stream lifecycle or data event. Data chunks preserve the
/// exact Uint8Array view range and are copied into owned MoonBit Bytes.
fn WebTransportStreamManager::next_stream_event(
  self : WebTransportStreamManager,
) -> @js.Promise[WebTransportStreamEvent] {
  match self.events.pop_front() {
    Some(event) => {
      match event {
        Data(_, bytes) => self.pending_event_bytes.val -= bytes.length()
        _ => ()
      }
      @js.Promise::resolve(event)
    }
    None =>
      match self.final_close.val {
        Some(close) => @js.Promise::resolve(ConnectionClosed(close))
        None =>
          Promise(fn(resolve, _reject) { self.event_waiters.push_back(resolve) })
      }
  }
}

///|
fn WebTransportStreamManager::allocate_stream_ref(
  self : WebTransportStreamManager,
) -> Int64 {
  let id = self.next_stream_ref.val
  self.next_stream_ref.val += 1L
  id
}

///|
fn WebTransportStreamManager::shutdown_streams(
  self : WebTransportStreamManager,
) -> Unit {
  for _, state in self.streams {
    match state.reader {
      Some(reader) =>
        ignore(
          @js.from_async(async fn() {
            state.read_cancelled.val = true
            reader.cancel() catch {
              _ => ()
            }
          }).catch_(fn(_) { @js.Promise::resolve(()) }),
        )
      None => ()
    }
    match state.writer {
      Some(writer) =>
        ignore(
          @js.from_async(async fn() {
            state.write_aborted.val = true
            writer.abort() catch {
              _ => ()
            }
            release_writer_lock(writer)
          }).catch_(fn(_) { @js.Promise::resolve(()) }),
        )
      None => ()
    }
  }
  self.streams.clear()
  self.active_incoming = 0
  self.active_outgoing = 0
  self.resume_reading()
}

///|
fn WebTransportStreamManager::register_stream(
  self : WebTransportStreamManager,
  stream : @js.Any,
  direction : WebTransportStreamDirection,
  locally_opened : Bool,
) -> Int64 {
  let has_reader = direction is Bidirectional || !locally_opened
  let has_writer = direction is Bidirectional || locally_opened
  if self.connection_ended.val || self.locally_closed.val {
    ffi_webtransport_discard_stream(
      stream,
      has_reader,
      has_writer,
      direction is Unidirectional,
    )
    return 0L
  }
  let active_limit = if locally_opened {
    max_active_outgoing_streams
  } else {
    max_active_incoming_streams
  }
  if self.active_stream_count(locally_opened) >= active_limit {
    let id = self.allocate_stream_ref()
    self.drop_stream_for_overflow(id, ActiveStreamLimit)
    ffi_webtransport_discard_stream(
      stream,
      has_reader,
      has_writer,
      direction is Unidirectional,
    )
    return 0L
  }
  let reader = if has_reader {
    let readable : @streams.ReadableStream = if direction is Unidirectional {
      stream.cast()
    } else {
      stream["readable"].cast()
    }
    Some(readable.get_reader())
  } else {
    None
  }
  let writer = if has_writer {
    let writable : @streams.WritableStream = if direction is Unidirectional {
      stream.cast()
    } else {
      stream["writable"].cast()
    }
    Some(writable.get_writer())
  } else {
    None
  }
  let id = self.allocate_stream_ref()
  let state = WebTransportStreamState::{
    locally_opened,
    reader,
    writer,
    read_cancelled: Ref(false),
    write_aborted: Ref(false),
    write_closed: Ref(false),
  }
  self.streams[id] = state
  if locally_opened {
    self.active_outgoing += 1
  } else {
    self.active_incoming += 1
  }
  self.enqueue_stream_event(
    if locally_opened {
      LocalStreamOpened(id, direction)
    } else {
      StreamStarted(id, direction)
    },
  )
  match writer {
    Some(writer) =>
      ignore(
        writer
        .closed()
        .catch_(fn(error) {
          if !state.write_aborted.val {
            ignore(
              @js.throwable(fn() {
                self.enqueue_stream_event(
                  SendStopped(id, webtransport_failure(@js.any(error))),
                )
              }) catch {
                ThrowError(_) => ()
              },
            )
            release_writer_lock(writer)
            self.release_writer(id)
          }
          @js.Promise::resolve(())
        })
        .catch_(fn(_) { @js.Promise::resolve(()) }),
      )
    None => ()
  }
  if reader is Some(reader) {
    self.start_reading(id, reader)
  }
  id
}

///|
fn WebTransportStreamManager::start_reading(
  self : WebTransportStreamManager,
  stream : Int64,
  reader : @streams.ReadableStreamDefaultReader,
) -> Unit {
  ignore(
    @js.from_async(async fn() {
      let mut ended = false
      while !ended {
        self.wait_for_read_resume().wait()
        if self.connection_ended.val {
          ended = true
          release_reader_lock(reader)
        } else {
          try {
            let result = reader.read()
            if result["done"].cast() {
              ended = true
              release_reader_lock(reader)
              match self.streams.get(stream) {
                Some(state) if !state.read_cancelled.val =>
                  self.enqueue_stream_event(StreamFinished(stream))
                _ => ()
              }
              self.release_reader(stream)
            } else {
              let view : @arraybuffer.Uint8Array = result["value"].cast()
              self.enqueue_stream_event(
                Data(
                  stream,
                  uint8array_to_bytes(ffi_webtransport_copy_view(view)),
                ),
              )
            }
          } catch {
            error => {
              ended = true
              release_reader_lock(reader)
              match self.streams.get(stream) {
                Some(state) if !state.read_cancelled.val =>
                  self.enqueue_stream_event(
                    StreamReset(stream, webtransport_failure(@js.any(error))),
                  )
                _ => ()
              }
              self.release_reader(stream)
            }
          }
        }
      }
    }).catch_(fn(_) { @js.Promise::resolve(()) }),
  )
}

///|
fn WebTransportStreamManager::release_reader(
  self : WebTransportStreamManager,
  stream : Int64,
) -> Unit {
  match self.streams.get(stream) {
    Some(state) => {
      state.reader = None
      if state.writer is None {
        self.streams.remove(stream)
        self.decrement_active_stream(state.locally_opened)
      } else {
        self.streams[stream] = state
      }
    }
    None => ()
  }
}

///|
fn WebTransportStreamManager::start_accepting_streams(
  self : WebTransportStreamManager,
) -> Unit {
  let incoming_uni : @streams.ReadableStream = self.raw["incomingUnidirectionalStreams"].cast()
  let incoming_bidi : @streams.ReadableStream = self.raw["incomingBidirectionalStreams"].cast()
  self.start_accepting(incoming_uni, Unidirectional)
  self.start_accepting(incoming_bidi, Bidirectional)
}

///|
fn WebTransportStreamManager::start_accepting(
  self : WebTransportStreamManager,
  incoming : @streams.ReadableStream,
  direction : WebTransportStreamDirection,
) -> Unit {
  let reader = incoming.get_reader()
  let failed = Ref(false)
  let report_failure = fn(error : @js.Any) -> Unit {
    if !failed.val {
      failed.val = true
      self.enqueue_stream_event(StreamAcceptFailed(webtransport_failure(error)))
    }
  }
  ignore(
    @js.from_async(async fn() {
      let mut ended = false
      while !ended {
        self.wait_for_read_resume().wait()
        if self.connection_ended.val {
          ended = true
          release_reader_lock(reader)
        } else {
          try {
            let result = reader.read()
            if result["done"].cast() {
              ended = true
              release_reader_lock(reader)
            } else {
              let stream : @js.Any = result["value"]
              ignore(self.register_stream(stream, direction, false))
            }
          } catch {
            error => {
              ended = true
              release_reader_lock(reader)
              report_failure(@js.any(error))
            }
          }
        }
      }
    }).catch_(fn(error) {
      release_reader_lock(reader)
      report_failure(@js.any(error))
      @js.Promise::resolve(())
    }),
  )
}

///|
fn WebTransportStreamManager::open_unidirectional(
  self : WebTransportStreamManager,
) -> @js.Promise[Result[Int64, WebTransportFailure]] {
  self.open_stream("createUnidirectionalStream", Unidirectional)
}

///|
fn WebTransportStreamManager::open_bidirectional(
  self : WebTransportStreamManager,
) -> @js.Promise[Result[Int64, WebTransportFailure]] {
  self.open_stream("createBidirectionalStream", Bidirectional)
}

///|
fn WebTransportStreamManager::open_stream(
  self : WebTransportStreamManager,
  method_name : String,
  direction : WebTransportStreamDirection,
) -> @js.Promise[Result[Int64, WebTransportFailure]] {
  if self.locally_closed.val || self.connection_ended.val {
    return @js.Promise::resolve(
      Err({
        name: "InvalidStateError",
        message: "connection is closed",
        source: Some("session"),
        stream_error_code: None,
      }),
    )
  }
  if self.pending_stream_opens.val >= max_pending_stream_opens {
    return @js.Promise::resolve(
      Err({
        name: "QuotaExceededError",
        message: "stream open queue is full",
        source: Some("stream"),
        stream_error_code: None,
      }),
    )
  }
  self.pending_stream_opens.val += 1
  let pending_released = Ref(false)
  let release_pending = fn() -> Unit {
    if !pending_released.val {
      pending_released.val = true
      self.pending_stream_opens.val -= 1
    }
  }
  let discard_stream = fn(stream : @js.Any) -> Unit {
    if @js.is_nullish(stream) {
      return
    }
    ignore(
      @js.throwable(fn() -> Result[Unit, @js.Any] {
        ffi_webtransport_discard_stream(
          stream,
          direction is Bidirectional,
          true,
          direction is Unidirectional,
        )
        Ok(())
      }) catch {
        ThrowError(_) => Err(@js.undefined())
      },
    )
  }
  let result = @js.throwable(fn() -> Result[@js.Promise[@js.Any], @js.Any] {
    let settled = ffi_webtransport_settle(self.raw._call(method_name, []))
    Ok(settled)
  }) catch {
    ThrowError(error) => Err(error)
  }
  match result {
    Err(error) => {
      release_pending()
      @js.Promise::resolve(Err(webtransport_failure(error)))
    }
    Ok(settled_promise) =>
      settled_promise
      .then(fn(settled) {
        release_pending()
        let ok = @js.throwable(fn() -> Bool { settled["ok"].cast() }) catch {
          ThrowError(_) => false
        }
        if !ok {
          let error = @js.throwable(fn() -> @js.Any { settled["error"] }) catch {
            ThrowError(_) => @js.undefined()
          }
          @js.Promise::resolve(Err(webtransport_failure(error)))
        } else {
          let stream = @js.throwable(fn() -> @js.Any { settled["value"] }) catch {
            ThrowError(_) => @js.undefined()
          }
          if self.locally_closed.val || self.connection_ended.val {
            discard_stream(stream)
            @js.Promise::resolve(
              Err({
                name: "AbortError",
                message: "connection closed while opening stream",
                source: Some("session"),
                stream_error_code: None,
              }),
            )
          } else {
            let register_result = @js.throwable(fn() -> Result[Int64, @js.Any] {
              Ok(self.register_stream(stream, direction, true))
            }) catch {
              ThrowError(error) => Err(error)
            }
            match register_result {
              Err(error) => {
                discard_stream(stream)
                @js.Promise::resolve(Err(webtransport_failure(error)))
              }
              Ok(id) =>
                if id == 0L {
                  @js.Promise::resolve(
                    Err({
                      name: "QuotaExceededError",
                      message: "active stream limit reached",
                      source: Some("stream"),
                      stream_error_code: None,
                    }),
                  )
                } else {
                  @js.Promise::resolve(Ok(id))
                }
            }
          }
        }
      })
      .catch_(fn(error) {
        release_pending()
        @js.Promise::resolve(Err(webtransport_failure(@js.any(error))))
      })
  }
}

///|
fn WebTransportStreamManager::write_stream(
  self : WebTransportStreamManager,
  stream : Int64,
  bytes : Bytes,
  fin~ : Bool,
) -> @js.Promise[Result[Unit, WebTransportFailure]] {
  if self.locally_closed.val || self.connection_ended.val {
    return @js.Promise::resolve(
      Err({
        name: "InvalidStateError",
        message: "connection is closed",
        source: Some("session"),
        stream_error_code: None,
      }),
    )
  }
  if !self.send_budget.has_capacity(bytes.length()) {
    return @js.Promise::resolve(
      Err({
        name: "QuotaExceededError",
        message: "stream send queue is full",
        source: Some("stream"),
        stream_error_code: None,
      }),
    )
  }
  guard self.streams.get(stream) is Some(state) else {
    return @js.Promise::resolve(
      Err({
        name: "InvalidStateError",
        message: "unknown stream",
        source: Some("stream"),
        stream_error_code: None,
      }),
    )
  }
  guard state.writer is Some(writer) else {
    return @js.Promise::resolve(
      Err({
        name: "InvalidStateError",
        message: "stream has no send side",
        source: Some("stream"),
        stream_error_code: None,
      }),
    )
  }
  if state.write_closed.val {
    return @js.Promise::resolve(
      Err({
        name: "InvalidStateError",
        message: "stream send side is already closed",
        source: Some("stream"),
        stream_error_code: None,
      }),
    )
  }
  if fin {
    state.write_closed.val = true
  }
  self.send_budget.acquire(bytes.length())
  let complete = fn(
    result : Result[Unit, WebTransportFailure],
  ) -> @js.Promise[Result[Unit, WebTransportFailure]] {
    self.send_budget.release(bytes.length())
    @js.Promise::resolve(result)
  }
  let fail_write = fn(
    error : @js.Any,
  ) -> @js.Promise[Result[Unit, WebTransportFailure]] {
    state.write_aborted.val = true
    release_writer_lock(writer)
    self.release_writer(stream)
    complete(Err(webtransport_failure(error)))
  }
  let start_write = fn() -> @js.Promise[Result[Unit, WebTransportFailure]] {
    let write_result = @js.throwable(fn() -> Result[@js.Promise[Unit], @js.Any] {
      let data = bytes_to_uint8array(bytes)
      // Call the browser's write directly instead of the async wrapper, which
      // awaits the write promise and serializes stream writes.
      let write : @js.Promise[Unit] = @js.any(writer)
        ._call("write", [data.as_any()])
        .cast()
      Ok(write)
    }) catch {
      ThrowError(error) => Err(error)
    }
    match write_result {
      Err(error) => fail_write(error)
      Ok(write) =>
        write
        .then(fn(_) {
          if !fin {
            return complete(Ok(()))
          }
          let close_result = @js.throwable(fn() -> Result[
            @js.Promise[Unit],
            @js.Any,
          ] {
            let close : @js.Promise[Unit] = @js.any(writer)
              ._call("close", [])
              .cast()
            Ok(close)
          }) catch {
            ThrowError(error) => Err(error)
          }
          match close_result {
            Err(error) => fail_write(error)
            Ok(close) =>
              close
              .then(fn(_) {
                self.enqueue_stream_event(StreamDataCommitted(stream))
                release_writer_lock(writer)
                self.release_writer(stream)
                complete(Ok(()))
              })
              .catch_(fn(error) { fail_write(@js.any(error)) })
          }
        })
        .catch_(fn(error) { fail_write(@js.any(error)) })
    }
  }
  @js.throwable(fn() -> @js.Promise[Result[Unit, WebTransportFailure]] {
    // `writer.ready` is only needed when the stream has no capacity. Waiting
    // for it unconditionally costs a promise round trip per write.
    let desired_size : Int32 = writer.desiredSize().cast()
    if desired_size > 0 {
      start_write()
    } else {
      writer
      .ready()
      .then(fn(_) { start_write() })
      .catch_(fn(error) { fail_write(@js.any(error)) })
    }
  }) catch {
    ThrowError(error) => fail_write(error)
  }
}

///|
fn WebTransportStreamManager::cancel_stream_read(
  self : WebTransportStreamManager,
  stream : Int64,
  error_code : Int64,
) -> @js.Promise[Result[Unit, WebTransportFailure]] {
  match self.streams.get(stream) {
    Some(state) =>
      match state.reader {
        Some(reader) =>
          @js.from_async(async fn() {
            try {
              state.read_cancelled.val = true
              ffi_webtransport_reader_cancel(reader.as_any(), error_code).wait()
              Ok(())
            } catch {
              error => Err(webtransport_failure(@js.any(error)))
            }
          })
        None =>
          @js.Promise::resolve(
            Err({
              name: "InvalidStateError",
              message: "stream has no receive side",
              source: Some("session"),
              stream_error_code: None,
            }),
          )
      }
    None =>
      @js.Promise::resolve(
        Err({
          name: "InvalidStateError",
          message: "unknown stream",
          source: Some("session"),
          stream_error_code: None,
        }),
      )
  }
}

///|
fn WebTransportStreamManager::abort_stream_write(
  self : WebTransportStreamManager,
  stream : Int64,
  error_code : Int64,
) -> @js.Promise[Result[Unit, WebTransportFailure]] {
  match self.streams.get(stream) {
    Some(state) =>
      match state.writer {
        Some(writer) =>
          @js.from_async(async fn() {
            try {
              state.write_aborted.val = true
              state.write_closed.val = true
              ffi_webtransport_writer_abort(writer.as_any(), error_code).wait()
              release_writer_lock(writer)
              self.release_writer(stream)
              Ok(())
            } catch {
              error => {
                release_writer_lock(writer)
                self.release_writer(stream)
                Err(webtransport_failure(@js.any(error)))
              }
            }
          })
        None =>
          @js.Promise::resolve(
            Err({
              name: "InvalidStateError",
              message: "stream has no send side",
              source: Some("session"),
              stream_error_code: None,
            }),
          )
      }
    None =>
      @js.Promise::resolve(
        Err({
          name: "InvalidStateError",
          message: "unknown stream",
          source: Some("session"),
          stream_error_code: None,
        }),
      )
  }
}

///|
fn WebTransportStreamManager::release_writer(
  self : WebTransportStreamManager,
  stream : Int64,
) -> Unit {
  match self.streams.get(stream) {
    Some(state) => {
      state.writer = None
      if state.reader is None {
        self.streams.remove(stream)
        self.decrement_active_stream(state.locally_opened)
      } else {
        self.streams[stream] = state
      }
    }
    None => ()
  }
}

///|
extern "js" fn ffi_webtransport_writer_abort(
  writer : @js.Any,
  error_code : Int64,
) -> @js.Promise[Unit] =
  #| (writer, errorCode) => writer.abort(new WebTransportError({ streamErrorCode: Number(errorCode) }))

///|
extern "js" fn ffi_webtransport_reader_cancel(
  reader : @js.Any,
  error_code : Int64,
) -> @js.Promise[Unit] =
  #| (reader, errorCode) => reader.cancel(new WebTransportError({ streamErrorCode: Number(errorCode) }))

///|
extern "js" fn ffi_webtransport_copy_view(
  view : @arraybuffer.Uint8Array,
) -> @arraybuffer.Uint8Array =
  #| (view) => view.slice()

///|
extern "js" fn ffi_webtransport_discard_stream(
  stream : @js.Any,
  has_reader : Bool,
  has_writer : Bool,
  unidirectional : Bool,
) -> Unit =
  #| (stream, hasReader, hasWriter, unidirectional) => {
  #|   const readable = unidirectional ? stream : stream.readable;
  #|   const writable = unidirectional ? stream : stream.writable;
  #|   if (hasReader) void readable.cancel().catch(() => {});
  #|   if (hasWriter) void writable.abort().catch(() => {});
  #| }

///|
pub extend WebTransportStreamOverflowReason with @moonbitlang/core/debug.Debug::{
  to_repr,
}

///|
pub extend WebTransportStreamOverflowReason with Eq::{equal, not_equal}

///|
pub extend WebTransportStreamOverflow with @moonbitlang/core/debug.Debug::{
  to_repr,
}

///|
pub extend WebTransportStreamOverflow with Eq::{equal, not_equal}

///|
pub extend WebTransportStreamStatistics with @moonbitlang/core/debug.Debug::{
  to_repr,
}

///|
pub extend WebTransportStreamStatistics with Eq::{equal, not_equal}
