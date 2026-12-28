///|
priv struct ControlState {
  mut outbound_control_stream : StreamId?
  mut peer_control_stream : StreamId?
  mut start_requested : Bool
  control_buffer : ByteQueue
  mut control_goaway_sent : Bool
  mut control_goaway_received : Bool
  mut peer_goaway_boundary : UInt64?
  mut control_goaway_deadline : UInt64?
}

///|
fn ControlState::new() -> ControlState {
  {
    outbound_control_stream: None,
    peer_control_stream: None,
    start_requested: false,
    control_buffer: ByteQueue::new(),
    control_goaway_sent: false,
    control_goaway_received: false,
    peer_goaway_boundary: None,
    control_goaway_deadline: None,
  }
}

///|
fn ControlState::clear(self : ControlState) -> Unit {
  self.outbound_control_stream = None
  self.peer_control_stream = None
  self.start_requested = false
  self.control_goaway_deadline = None
  self.control_buffer.clear()
}

///|
fn ControlState::start_requested(self : ControlState) -> Bool {
  self.start_requested
}

///|
fn ControlState::mark_start_requested(self : ControlState) -> Unit {
  self.start_requested = true
}

///|
fn ControlState::outbound_stream(self : ControlState) -> StreamId? {
  self.outbound_control_stream
}

///|
fn ControlState::is_outbound_stream(
  self : ControlState,
  stream : StreamId,
) -> Bool {
  self.outbound_control_stream == Some(stream)
}

///|
fn ControlState::is_peer_stream(self : ControlState, stream : StreamId) -> Bool {
  self.peer_control_stream == Some(stream)
}

///|
fn ControlState::bind_outbound_stream(
  self : ControlState,
  stream : StreamId,
) -> Unit {
  self.outbound_control_stream = Some(stream)
}

///|
fn ControlState::bind_peer_stream(
  self : ControlState,
  stream : StreamId,
) -> Unit {
  self.peer_control_stream = Some(stream)
}

///|
fn ControlState::goaway_sent(self : ControlState) -> Bool {
  self.control_goaway_sent
}

///|
fn ControlState::goaway_received(self : ControlState) -> Bool {
  self.control_goaway_received
}

///|
/// Record that a control GOAWAY was sent with the given absolute deadline.
fn ControlState::mark_goaway_sent(
  self : ControlState,
  deadline : UInt64?,
) -> Unit {
  self.control_goaway_sent = true
  self.control_goaway_deadline = deadline
}

///|
fn ControlState::mark_goaway_received(self : ControlState) -> Unit {
  self.control_goaway_received = true
  self.peer_goaway_boundary = Some(0UL)
}

///|
/// Whether the peer sent a control GOAWAY and new requests are therefore
/// forbidden.
fn ControlState::peer_goaway_received(self : ControlState) -> Bool {
  self.peer_goaway_boundary is Some(_)
}

///|
fn ControlState::goaway_deadline(self : ControlState) -> UInt64? {
  self.control_goaway_deadline
}

///|
fn ControlState::clear_goaway_deadline(self : ControlState) -> Unit {
  self.control_goaway_deadline = None
}

///|
fn ControlState::buffer(self : ControlState) -> ByteQueue {
  self.control_buffer
}

///|
fn ControlState::buffer_length(self : ControlState) -> Int32 {
  self.control_buffer.length()
}

///|
fn ControlState::buffer_is_empty(self : ControlState) -> Bool {
  self.control_buffer.is_empty()
}

///|
fn ControlState::buffer_append(self : ControlState, bytes : Bytes) -> Unit {
  self.control_buffer.append(bytes)
}

///|
fn ControlState::buffer_clear(self : ControlState) -> Unit {
  self.control_buffer.clear()
}

///|
fn ControlState::buffered_bytes(self : ControlState) -> Int32 {
  self.control_buffer.retained_bytes()
}
