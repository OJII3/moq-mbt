///|
/// Server-side Draft 22 SETUP handshake state. Validates local SETUP at
/// construction and the peer SETUP while feeding ordered control-stream bytes
/// until `Ready`.
struct ServerHandshake {
  state : SetupHandshakeState
}

///|
/// Validate and snapshot local SETUP before opening the transport control stream.
/// `buffer_limit` bounds bytes buffered while receiving the SETUP frame; the
/// default matches `SessionConfig::control_stream_buffer_limit`.
pub fn ServerHandshake::new(
  version : Version,
  setup : @protocol.Setup,
  buffer_limit~ : UInt64 = default_handshake_buffer_limit,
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
/// The version fixed when the handshake was constructed, not inferred from
/// received bytes.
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

///|
fn ServerHandshake::buffered_bytes(self : ServerHandshake) -> Int32 {
  self.state.buffered_bytes()
}
