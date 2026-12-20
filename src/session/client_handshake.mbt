///|
/// The transport selects the version before constructing the handshake.
#derive(Debug, Eq)
pub(all) enum Version {
  Draft22
}

///|
/// Errors carry the MoQT connection-close code to use at the transport boundary.
#derive(Debug, Eq)
pub(all) enum HandshakeError {
  InvalidSetup(@protocol.CodecError)
  DuplicateControlStream
  ControlStreamClosed
  InvalidServerPath
  InvalidServerAuthority
  AlreadyCompleted
  BufferLimitExceeded
}

///|
/// Return the MoQT connection-close code for the handshake error.
pub fn HandshakeError::close_code(self : HandshakeError) -> UInt64 {
  match self {
    InvalidServerPath => 0x8
    InvalidServerAuthority => 0x19
    AlreadyCompleted => 0x1
    _ => 0x3
  }
}

///|
/// Ready includes any bytes following SETUP on the same control stream.
/// The caller retains that stream for later control messages; it must not FIN it.
#derive(Debug, Eq)
pub(all) enum HandshakeProgress {
  Pending
  Ready(@protocol.Setup, Bytes)
}

///|
/// Implements the client SETUP exchange. No sockets, clocks, or transport
/// stream IDs are interpreted here. Stream references are opaque caller-provided
/// values.
struct ClientHandshake {
  version : Version
  outbound : Bytes
  mut peer_stream : StreamId?
  buffer : ByteQueue
  buffer_limit : UInt64
  mut completed : Bool
}

///|
/// Validate and snapshot local SETUP before opening the transport control stream.
/// `buffer_limit` bounds bytes buffered while receiving the SETUP frame; the
/// default preserves the maximum Draft 22 SETUP frame size.
pub fn ClientHandshake::new(
  version : Version,
  setup : @protocol.Setup,
  buffer_limit~ : UInt64 = 65546UL,
) -> Result[ClientHandshake, @protocol.CodecError] {
  match @protocol.encode_setup(setup) {
    Err(error) => Err(error)
    Ok(outbound) =>
      Ok({
        version,
        outbound,
        peer_stream: None,
        buffer: ByteQueue::new(),
        buffer_limit,
        completed: false,
      })
  }
}

///|
/// Return the negotiated protocol version.
pub fn ClientHandshake::version(self : ClientHandshake) -> Version {
  self.version
}

///|
/// Write once to a newly opened unidirectional control stream, without FIN.
/// SETUP's message type is also the stream type; no extra prefix is required.
pub fn ClientHandshake::outbound_setup(self : ClientHandshake) -> Bytes {
  self.outbound
}

///|
/// Return the leading SETUP header prefix available from buffered bytes and
/// the start of the next receive chunk.
fn ClientHandshake::header_prefix(
  self : ClientHandshake,
  bytes : Bytes,
) -> Bytes {
  if self.buffer.length() >= 11 {
    return self.buffer.peek_prefix(11)
  }
  let current = self.buffer.to_bytes()
  let count = Int32::min(bytes.length(), 11 - current.length())
  if count == 0 {
    current
  } else if count == bytes.length() {
    current + bytes
  } else {
    current + bytes[:count].to_owned()
  }
}

///|
/// Feed ordered bytes from the peer's unidirectional control stream.
/// Call only until Ready. The returned trailing bytes belong to the next
/// control-message handler, which is outside this initial handshake scope.
pub fn ClientHandshake::receive(
  self : ClientHandshake,
  stream : StreamId,
  bytes : Bytes,
) -> Result[HandshakeProgress, HandshakeError] {
  match self.peer_stream {
    Some(previous) if previous != stream => return Err(DuplicateControlStream)
    None => self.peer_stream = Some(stream)
    _ => ()
  }
  if self.completed {
    return Err(AlreadyCompleted)
  }
  let header = self.header_prefix(bytes)
  match @protocol.setup_frame_length(header) {
    Incomplete => {
      if buffer_limit_exceeded(
          self.buffer.length(),
          bytes.length(),
          self.buffer_limit,
        ) {
        return Err(BufferLimitExceeded)
      }
      if !bytes.is_empty() {
        self.buffer.append(bytes)
      }
      Ok(Pending)
    }
    Invalid(error) => Err(InvalidSetup(error))
    Complete(frame_length, _) => {
      let already = self.buffer.length()
      let needed = if frame_length > already {
        frame_length - already
      } else {
        0
      }
      let take = Int32::min(bytes.length(), needed)
      if buffer_limit_exceeded(already, take, self.buffer_limit) {
        return Err(BufferLimitExceeded)
      }
      if take > 0 {
        if take == bytes.length() {
          self.buffer.append(bytes)
        } else {
          self.buffer.append(bytes[:take].to_owned())
        }
      }
      if self.buffer.length() < frame_length {
        return Ok(Pending)
      }
      let input = self.buffer.to_bytes()
      match @protocol.decode_setup(input) {
        Incomplete => Ok(Pending)
        Invalid(error) => Err(InvalidSetup(error))
        Complete(setup, consumed) => {
          for option in setup.options {
            if option.kind == 1 {
              return Err(InvalidServerPath)
            }
            if option.kind == 5 {
              return Err(InvalidServerAuthority)
            }
          }
          let trailing = input[consumed:].to_owned() + bytes[take:].to_owned()
          self.buffer.clear()
          self.completed = true
          Ok(Ready(setup, trailing))
        }
      }
    }
  }
}

///|
/// A control stream ending at any point is a protocol violation (Draft 22 §3.3).
pub fn ClientHandshake::control_closed(
  _self : ClientHandshake,
) -> HandshakeError {
  ControlStreamClosed
}

///|
pub extend Version with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend Version with Eq::{equal, not_equal}

///|
pub extend HandshakeError with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend HandshakeError with Eq::{equal, not_equal}

///|
pub extend HandshakeProgress with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend HandshakeProgress with Eq::{equal, not_equal}
