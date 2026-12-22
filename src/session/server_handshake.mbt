///|
/// Implements the server SETUP exchange. A server's local SETUP must not
/// carry the client-only PATH or AUTHORITY options; a received client SETUP
/// may carry them with basic syntax validation. No sockets, clocks, or
/// transport stream IDs are interpreted here.
struct ServerHandshake {
  state : SetupHandshakeState
}

///|
/// Validate and snapshot local SETUP before opening the transport control stream.
/// `buffer_limit` bounds bytes buffered while receiving the SETUP frame; the
/// default preserves the maximum Draft 22 SETUP frame size.
pub fn ServerHandshake::new(
  version : Version,
  setup : @protocol.Setup,
  buffer_limit~ : UInt64 = 65546UL,
) -> Result[ServerHandshake, HandshakeError] {
  match validate_server_setup(setup) {
    Some(error) => return Err(error)
    None => ()
  }
  match SetupHandshakeState::new(version, setup, buffer_limit) {
    Err(error) => Err(InvalidSetup(error))
    Ok(state) => Ok({ state, })
  }
}

///|
/// Return the negotiated protocol version.
pub fn ServerHandshake::version(self : ServerHandshake) -> Version {
  self.state.version()
}

///|
/// Write once to a newly opened unidirectional control stream, without FIN.
/// SETUP's message type is also the stream type; no extra prefix is required.
pub fn ServerHandshake::outbound_setup(self : ServerHandshake) -> Bytes {
  self.state.outbound_setup()
}

///|
/// Feed ordered bytes from the client's unidirectional control stream.
/// Call only until Ready. The returned trailing bytes belong to the next
/// control-message handler, which is outside this initial handshake scope.
pub fn ServerHandshake::receive(
  self : ServerHandshake,
  stream : StreamId,
  bytes : Bytes,
) -> Result[HandshakeProgress, HandshakeError] {
  self.state.receive(stream, bytes, validate_client_peer_setup)
}

///|
/// A control stream ending at any point is a protocol violation (Draft 22 §3.3).
pub fn ServerHandshake::control_closed(
  _self : ServerHandshake,
) -> HandshakeError {
  ControlStreamClosed
}

///|
fn ServerHandshake::clear_buffer(self : ServerHandshake) -> Unit {
  self.state.clear_buffer()
}
