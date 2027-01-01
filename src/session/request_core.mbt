///|
priv struct RequestCore {
  mut state : RequestPhase
  mut lifetime : @moq_lifecycle.RequestLifetime
  response_buffer : ByteQueue
  mut completed_queued : Bool
  mut stream : StreamId?
}

///|
fn RequestCore::new(counter : BufferCounter, stream : StreamId?) -> RequestCore {
  {
    state: Pending,
    lifetime: @moq_lifecycle.RequestLifetime::new(),
    response_buffer: ByteQueue::tracked(counter),
    completed_queued: false,
    stream,
  }
}

///|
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
fn RequestCore::stream_fully_closed(self : RequestCore) -> Bool {
  match self.stream {
    Some(_) => self.lifetime.local_send_closed && self.lifetime.peer_send_closed
    None => false
  }
}

///|
fn RequestCore::evictable_base(self : RequestCore, streamless : Bool) -> Bool {
  self.is_terminal() && (streamless || self.stream_fully_closed())
}

///|
fn RequestCore::release_response_buffer(self : RequestCore) -> Unit {
  self.response_buffer.clear()
}
