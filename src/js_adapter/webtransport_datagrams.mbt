///|
/// Whether datagrams are available and the maximum payload length.
pub(all) struct WebTransportDatagramCapability {
  enabled : Bool
  max_length : Int32
}

///|
/// An error from browser WebTransport datagram operations.
#non_exhaustive
pub(all) enum WebTransportDatagramError {
  DatagramUnavailable
  DatagramTooLarge(Int32, Int32)
  DatagramQueueFull
  DatagramConnectionClosed
  DatagramWriteFailed(WebTransportFailure)
}

///|
/// An event from the browser WebTransport datagram stream.
#non_exhaustive
pub(all) enum WebTransportDatagramEvent {
  DatagramReceived(Bytes)
  DatagramReceiveQueueFull
  DatagramsClosed
  /// The adapter stopped reading datagrams because the receive loop failed.
  DatagramReceiveFailed(WebTransportFailure)
}

///|
priv struct WebTransportDatagramManager {
  mut reader : @streams.ReadableStreamDefaultReader?
  mut writer : @streams.WritableStreamDefaultWriter?
  datagrams : @js.Any
  queue : @deque.Deque[Bytes]
  waiters : @deque.Deque[(WebTransportDatagramEvent) -> Unit]
  send_budget : SendQueueBudget
  pending_receive_bytes : Ref[Int32]
  receive_queue_full : Ref[Bool]
  receive_failure : Ref[WebTransportFailure?]
  ended : Ref[Bool]
  read_paused : Ref[Bool]
  read_resume_waiters : @deque.Deque[(Unit) -> Unit]
}

///|
let max_pending_datagram_sends : Int32 = 64

///|
let max_pending_datagram_send_bytes : Int32 = 1024 * 1024

///|
let max_pending_datagram_receives : Int32 = 256

///|
let max_pending_datagram_receive_bytes : Int32 = 1024 * 1024

///|
fn WebTransportDatagramManager::new(
  raw : @js.Any,
) -> WebTransportDatagramManager {
  let datagrams = raw["datagrams"]
  let enabled = !@js.is_nullish(datagrams) &&
    !@js.is_nullish(datagrams["readable"]) &&
    !@js.is_nullish(datagrams["writable"])
  let reader = if enabled {
    let readable : @streams.ReadableStream = datagrams["readable"].cast()
    Some(readable.get_reader())
  } else {
    None
  }
  let writer = if enabled {
    let writable : @streams.WritableStream = datagrams["writable"].cast()
    Some(writable.get_writer())
  } else {
    None
  }
  {
    reader,
    writer,
    datagrams,
    queue: @deque.from_array([]),
    waiters: @deque.from_array([]),
    send_budget: SendQueueBudget::new(
      max_pending_datagram_sends, max_pending_datagram_send_bytes,
    ),
    pending_receive_bytes: Ref(0),
    receive_queue_full: Ref(false),
    receive_failure: Ref(None),
    ended: Ref(false),
    read_paused: Ref(false),
    read_resume_waiters: @deque.from_array([]),
  }
}

///|
/// Pause the datagram reader loop. Datagrams already queued remain bounded.
fn WebTransportDatagramManager::pause_reading(
  self : WebTransportDatagramManager,
) -> Unit {
  self.read_paused.val = true
}

///|
/// Resume the paused datagram reader loop.
fn WebTransportDatagramManager::resume_reading(
  self : WebTransportDatagramManager,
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
fn WebTransportDatagramManager::wait_for_read_resume(
  self : WebTransportDatagramManager,
) -> @js.Promise[Unit] {
  if !self.read_paused.val {
    @js.Promise::resolve(())
  } else {
    Promise(fn(resolve, _reject) { self.read_resume_waiters.push_back(resolve) })
  }
}

///|
fn WebTransportDatagramManager::capability(
  self : WebTransportDatagramManager,
) -> WebTransportDatagramCapability {
  {
    enabled: self.writer is Some(_) && !self.ended.val,
    max_length: if self.writer is Some(_) {
      self.datagrams["maxDatagramSize"].cast()
    } else {
      0
    },
  }
}

///|
fn WebTransportDatagramManager::start_reading(
  self : WebTransportDatagramManager,
) -> Unit {
  match self.reader {
    Some(reader) =>
      ignore(
        @js.from_async(async fn() {
          let mut done = false
          while !done && !self.ended.val {
            self.wait_for_read_resume().wait()
            if self.ended.val {
              done = true
              release_reader_lock(reader)
            } else {
              try {
                let result = reader.read()
                if self.ended.val {
                  done = true
                  release_reader_lock(reader)
                } else if result["done"].cast() {
                  done = true
                  self.finish_reading(reader)
                } else {
                  let view : @arraybuffer.Uint8Array = result["value"].cast()
                  let bytes = uint8array_to_bytes(
                    ffi_webtransport_copy_view(view),
                  )
                  match self.waiters.pop_front() {
                    Some(waiter) => waiter(DatagramReceived(bytes))
                    None =>
                      if self.queue.length() < max_pending_datagram_receives &&
                        bytes.length() <=
                        max_pending_datagram_receive_bytes -
                        self.pending_receive_bytes.val {
                        self.queue.push_back(bytes)
                        self.pending_receive_bytes.val += bytes.length()
                      } else {
                        done = true
                        self.receive_queue_full.val = true
                        self.finish_reading(reader)
                      }
                  }
                }
              } catch {
                error => {
                  done = true
                  if self.ended.val {
                    release_reader_lock(reader)
                  } else {
                    self.receive_failure.val = Some(
                      webtransport_failure(@js.any(error)),
                    )
                    self.finish_reading(reader)
                  }
                }
              }
            }
          }
        }).catch_(fn(error) {
          if self.ended.val {
            release_reader_lock(reader)
          } else {
            self.receive_failure.val = Some(
              webtransport_failure(@js.any(error)),
            )
            self.finish_reading(reader)
          }
          @js.Promise::resolve(())
        }),
      )
    None => ()
  }
}

///|
fn WebTransportDatagramManager::finish_reading(
  self : WebTransportDatagramManager,
  reader : @streams.ReadableStreamDefaultReader,
) -> Unit {
  release_reader_lock(reader)
  self.reader = None
  match self.receive_failure.val {
    Some(failure) if !self.ended.val =>
      if !self.waiters.is_empty() {
        self.receive_failure.val = None
        self.notify_waiters(DatagramReceiveFailed(failure))
      }
    _ => self.notify_closed()
  }
}

///|
fn WebTransportDatagramManager::next_datagram(
  self : WebTransportDatagramManager,
) -> @js.Promise[WebTransportDatagramEvent] {
  if self.ended.val {
    return @js.Promise::resolve(DatagramsClosed)
  }
  match self.queue.pop_front() {
    Some(bytes) => {
      self.pending_receive_bytes.val -= bytes.length()
      return @js.Promise::resolve(DatagramReceived(bytes))
    }
    None => ()
  }
  if self.receive_queue_full.val {
    self.receive_queue_full.val = false
    return @js.Promise::resolve(DatagramReceiveQueueFull)
  }
  match self.receive_failure.val {
    Some(failure) => {
      self.receive_failure.val = None
      return @js.Promise::resolve(DatagramReceiveFailed(failure))
    }
    None => ()
  }
  if self.reader is None {
    return @js.Promise::resolve(DatagramsClosed)
  }
  Promise(fn(resolve, _reject) { self.waiters.push_back(resolve) })
}

///|
fn WebTransportDatagramManager::send_datagram(
  self : WebTransportDatagramManager,
  bytes : Bytes,
) -> @js.Promise[Result[Unit, WebTransportDatagramError]] {
  guard self.writer is Some(writer) else {
    return @js.Promise::resolve(
      Err(
        if self.ended.val {
          DatagramConnectionClosed
        } else {
          DatagramUnavailable
        },
      ),
    )
  }
  if self.ended.val {
    return @js.Promise::resolve(Err(DatagramConnectionClosed))
  }
  let max_result = @js.throwable(fn() -> Result[Int32, @js.Any] {
    let max_length : Int32 = self.datagrams["maxDatagramSize"].cast()
    Ok(max_length)
  }) catch {
    ThrowError(error) => Err(error)
  }
  let max_length = match max_result {
    Ok(max_length) => max_length
    Err(error) =>
      return @js.Promise::resolve(
        Err(DatagramWriteFailed(webtransport_failure(error))),
      )
  }
  if bytes.length() > max_length {
    return @js.Promise::resolve(
      Err(DatagramTooLarge(bytes.length(), max_length)),
    )
  }
  if !self.send_budget.has_capacity(bytes.length()) {
    return @js.Promise::resolve(Err(DatagramQueueFull))
  }
  self.send_budget.acquire(bytes.length())
  let released = Ref(false)
  let release_budget = fn() -> Unit {
    if !released.val {
      released.val = true
      self.send_budget.release(bytes.length())
    }
  }
  let complete = fn(
    result : Result[Unit, WebTransportDatagramError],
  ) -> @js.Promise[Result[Unit, WebTransportDatagramError]] {
    release_budget()
    @js.Promise::resolve(result)
  }
  let fail_send = fn(
    error : @js.Any,
  ) -> @js.Promise[Result[Unit, WebTransportDatagramError]] {
    release_budget()
    @js.Promise::resolve(Err(DatagramWriteFailed(webtransport_failure(error))))
  }
  let start_write = fn() -> @js.Promise[Result[Unit, WebTransportDatagramError]] {
    if self.ended.val {
      return complete(Err(DatagramConnectionClosed))
    }
    let max_result = @js.throwable(fn() -> Result[Int32, @js.Any] {
      let current_max_length : Int32 = self.datagrams["maxDatagramSize"].cast()
      Ok(current_max_length)
    }) catch {
      ThrowError(error) => Err(error)
    }
    match max_result {
      Err(error) => fail_send(error)
      Ok(current_max_length) =>
        if bytes.length() > current_max_length {
          complete(Err(DatagramTooLarge(bytes.length(), current_max_length)))
        } else {
          let write_result = @js.throwable(fn() -> Result[
            @js.Promise[Unit],
            @js.Any,
          ] {
            let data = bytes_to_uint8array(bytes)
            // Call the browser's write directly instead of the async wrapper,
            // which awaits the write promise and serializes datagram sends.
            let write : @js.Promise[Unit] = @js.any(writer)
              ._call("write", [data.as_any()])
              .cast()
            Ok(write)
          }) catch {
            ThrowError(error) => Err(error)
          }
          match write_result {
            Err(error) => fail_send(error)
            Ok(write) =>
              write
              .then(fn(_) { complete(Ok(())) })
              .catch_(fn(error) { fail_send(@js.any(error)) })
          }
        }
    }
  }
  @js.throwable(fn() -> @js.Promise[Result[Unit, WebTransportDatagramError]] {
    // `writer.ready` is only needed when the stream has no capacity. Waiting
    // for it unconditionally costs a promise round trip per datagram.
    let desired_size : Int32 = writer.desiredSize().cast()
    if desired_size > 0 {
      start_write()
    } else {
      writer
      .ready()
      .then(fn(_) { start_write() })
      .catch_(fn(error) { fail_send(@js.any(error)) })
    }
  }) catch {
    ThrowError(error) => fail_send(error)
  }
}

///|
fn WebTransportDatagramManager::connection_closed(
  self : WebTransportDatagramManager,
) -> Unit {
  if self.ended.val {
    return
  }
  self.ended.val = true
  self.queue.clear()
  self.pending_receive_bytes.val = 0
  self.receive_queue_full.val = false
  self.receive_failure.val = None
  self.resume_reading()
  match self.reader {
    Some(reader) => {
      self.reader = None
      self.notify_closed()
      ignore(
        @js.from_async(async fn() {
          reader.cancel() catch {
            _ => ()
          }
          release_reader_lock(reader)
        }).catch_(fn(_) {
          release_reader_lock(reader)
          @js.Promise::resolve(())
        }),
      )
    }
    None => self.notify_closed()
  }
  match self.writer {
    Some(writer) => {
      self.writer = None
      ignore(
        @js.from_async(async fn() {
          ffi_webtransport_abort_datagram_writer(writer.as_any()).wait() catch {
            _ => ()
          }
          release_writer_lock(writer)
        }).catch_(fn(_) {
          release_writer_lock(writer)
          @js.Promise::resolve(())
        }),
      )
    }
    None => ()
  }
}

///|
extern "js" fn ffi_webtransport_abort_datagram_writer(
  writer : @js.Any,
) -> @js.Promise[Unit] =
  #| writer => writer.abort(new Error("datagram connection closed"))

///|
fn WebTransportDatagramManager::notify_waiters(
  self : WebTransportDatagramManager,
  event : WebTransportDatagramEvent,
) -> Unit {
  while !self.waiters.is_empty() {
    match self.waiters.pop_front() {
      Some(waiter) => waiter(event)
      None => ()
    }
  }
}

///|
fn WebTransportDatagramManager::notify_closed(
  self : WebTransportDatagramManager,
) -> Unit {
  self.notify_waiters(DatagramsClosed)
}
