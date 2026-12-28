///|
/// State shared by every request family record: admission phase, stream
/// lifetime, buffered response bytes, retention bookkeeping, and the request
/// stream the record is attached to (if any).
///
/// Family records embed this value instead of redeclaring the fields, so the
/// common terminal/closed/eviction-base/buffer-release rules live in one
/// implementation. Family-specific differences are described by
/// `RequestFamily::meta()` and dispatched in `request_registry.mbt`.
priv struct RequestCore {
  mut state : RequestPhase
  mut lifetime : @lifecycle.RequestLifetime
  response_buffer : ByteQueue
  mut completed_queued : Bool
  mut stream : StreamId?
}

///|
fn RequestCore::new(counter : BufferCounter, stream : StreamId?) -> RequestCore {
  {
    state: Pending,
    lifetime: @lifecycle.RequestLifetime::new(),
    response_buffer: ByteQueue::tracked(counter),
    completed_queued: false,
    stream,
  }
}

///|
/// A core that starts in the accepted phase (used by records that are born
/// accepted, such as namespace-publisher tracks).
fn RequestCore::accepted(
  counter : BufferCounter,
  stream : StreamId?,
) -> RequestCore {
  let core = RequestCore::new(counter, stream)
  core.mark_accepted()
  core
}

///|
fn RequestCore::is_accepted(self : RequestCore) -> Bool {
  self.state.is_accepted()
}

///|
fn RequestCore::is_terminal(self : RequestCore) -> Bool {
  self.state.is_terminal()
}

///|
fn RequestCore::mark_accepted(self : RequestCore) -> Unit {
  self.state = Accepted
}

///|
fn RequestCore::mark_terminal(self : RequestCore) -> Unit {
  self.state = Terminal
}

///|
/// Whether the record is attached to a request stream whose two send
/// directions are both closed.
fn RequestCore::stream_fully_closed(self : RequestCore) -> Bool {
  match self.stream {
    Some(_) => self.lifetime.local_send_closed && self.lifetime.peer_send_closed
    None => false
  }
}

///|
/// The base retention condition shared by every self-contained family: the
/// request is terminal and its request stream is fully closed. `streamless`
/// admits records that never own a request stream (streamless fill fetches).
fn RequestCore::evictable_base(self : RequestCore, streamless : Bool) -> Bool {
  self.is_terminal() && (streamless || self.stream_fully_closed())
}

///|
/// Release the retained bytes of the tracked response buffer. Called by the
/// registry removal path before the record leaves its family map so buffer
/// accounting cannot outlive the record.
fn RequestCore::release_response_buffer(self : RequestCore) -> Unit {
  self.response_buffer.clear()
}
