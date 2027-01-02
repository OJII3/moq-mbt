///|
/// Errors carry the MoQT connection-close code to use at the transport boundary.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum HandshakeError {
  InvalidSetup(@protocol.DecodeError)
  DuplicateControlStream
  ControlStreamClosed
  InvalidServerPath
  InvalidServerAuthority
  MalformedPath
  MalformedAuthority
  AlreadyCompleted
  BufferLimitExceeded
  InvalidAuthTokenStructure
  InvalidAuthTokenAlias
}

///|
/// A user-facing description of the handshake failure, including the decode
/// field and offset detail carried by `InvalidSetup`.
pub fn HandshakeError::message(self : HandshakeError) -> String {
  match self {
    InvalidSetup(cause) =>
      "SETUP is malformed or cannot be encoded: \{cause.message()}"
    DuplicateControlStream => "Peer opened more than one control stream"
    ControlStreamClosed => "The control stream was closed"
    InvalidServerPath => "Server SETUP must not contain PATH"
    InvalidServerAuthority => "Server SETUP must not contain AUTHORITY"
    MalformedPath => "Client SETUP PATH is malformed"
    MalformedAuthority => "Client SETUP AUTHORITY is malformed"
    AlreadyCompleted => "The handshake has already completed"
    BufferLimitExceeded =>
      "Control stream receive buffer limit exceeded during SETUP"
    InvalidAuthTokenStructure =>
      "SETUP Authorization Token structure is malformed"
    InvalidAuthTokenAlias =>
      "SETUP must not contain Authorization Token DELETE or USE_ALIAS"
  }
}

///|
#warnings("-missing_doc")
pub fn HandshakeError::close_code(self : HandshakeError) -> UInt64 {
  match self {
    InvalidServerPath => 0x8
    InvalidServerAuthority => 0x19
    MalformedPath => 0x9
    MalformedAuthority => 0x1a
    AlreadyCompleted => 0x1
    InvalidAuthTokenStructure => 0x6
    InvalidAuthTokenAlias => 0x3
    InvalidSetup(_)
    | DuplicateControlStream
    | ControlStreamClosed
    | BufferLimitExceeded => 0x3
  }
}

///|
/// Ready includes any bytes following SETUP on the same control stream.
/// The caller retains that stream for later control messages; it must not FIN it.
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum HandshakeProgress {
  Pending
  Ready(@protocol.Setup, Bytes)
}

///|
let default_handshake_buffer_limit : UInt64 = 1024UL * 1024UL

///|
priv struct SetupHandshakeState {
  version : @protocol.Version
  outbound : Bytes
  mut peer_stream : StreamId?
  buffer : ByteQueue
  buffer_limit : UInt64
  mut completed : Bool
}

///|
fn SetupHandshakeState::new(
  version : @protocol.Version,
  setup : @protocol.Setup,
  buffer_limit : UInt64,
) -> Result[SetupHandshakeState, @protocol.EncodeError] {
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
/// Local SETUP encoding failures become handshake errors with the same cause
/// and location detail; errors without a structural field point at SETUP.
fn setup_decode_error(error : @protocol.EncodeError) -> @protocol.DecodeError {
  @protocol.DecodeError::new(
    error.cause(),
    error.field().unwrap_or(SetupField),
    error.offset(),
  )
}

///|
fn SetupHandshakeState::version(
  self : SetupHandshakeState,
) -> @protocol.Version {
  self.version
}

///|
fn SetupHandshakeState::outbound_setup(self : SetupHandshakeState) -> Bytes {
  self.outbound
}

///|
fn SetupHandshakeState::clear_buffer(self : SetupHandshakeState) -> Unit {
  self.buffer.clear()
}

///|
fn SetupHandshakeState::buffered_bytes(self : SetupHandshakeState) -> Int32 {
  self.buffer.length()
}

///|
fn SetupHandshakeState::header_prefix(
  self : SetupHandshakeState,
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
fn SetupHandshakeState::receive(
  self : SetupHandshakeState,
  stream : StreamId,
  bytes : Bytes,
  validate : (@protocol.Setup) -> HandshakeError?,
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
    Incomplete(_) => {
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
        Incomplete(_) => Ok(Pending)
        Invalid(error) => Err(InvalidSetup(error))
        Complete(setup, consumed) => {
          match validate(setup) {
            Some(error) => return Err(error)
            None => ()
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
fn validate_server_setup(setup : @protocol.Setup) -> HandshakeError? {
  match @protocol.setup_auth_tokens(setup) {
    Ok(_) => ()
    Err(_) => return Some(InvalidAuthTokenStructure)
  }
  for option in setup.options {
    if option.kind == @protocol.setup_option_path {
      return Some(InvalidServerPath)
    }
    if option.kind == @protocol.setup_option_authority {
      return Some(InvalidServerAuthority)
    }
  }
  None
}

///|
fn validate_client_peer_setup(setup : @protocol.Setup) -> HandshakeError? {
  let tokens = match @protocol.setup_auth_tokens(setup) {
    Ok(value) => value
    Err(_) => return Some(InvalidAuthTokenStructure)
  }
  for token in tokens {
    match token {
      Delete(_) | UseAlias(_) => return Some(InvalidAuthTokenAlias)
      _ => ()
    }
  }
  for option in setup.options {
    if option.kind == @protocol.setup_option_path {
      match option.value {
        Data(path) =>
          if !path.is_empty() && path[0] != b'/' && path[0] != b'?' {
            return Some(MalformedPath)
          }
        _ => return Some(MalformedPath)
      }
    }
    if option.kind == @protocol.setup_option_authority {
      match option.value {
        Data(authority) =>
          if authority.is_empty() {
            return Some(MalformedAuthority)
          }
        _ => return Some(MalformedAuthority)
      }
    }
  }
  None
}

///|
pub extend HandshakeError with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub impl Show for HandshakeError with fn output(self, logger) {
  logger.write_string(self.message())
}

///|
pub extend HandshakeError with Show::{output}

///|
pub extend HandshakeError with Show::{to_string}

///|
pub extend HandshakeError with Eq::{equal, not_equal}

///|
pub extend HandshakeProgress with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend HandshakeProgress with Eq::{equal, not_equal}
