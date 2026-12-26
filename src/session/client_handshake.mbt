///|
/// Re-export the protocol version type so callers can keep using
/// `@session.Version` and the unqualified `Draft22` constructor.
pub using @protocol {type Version}

///|
/// Client-side Draft 22 SETUP handshake state. Validates local SETUP at
/// construction and the peer SETUP while feeding ordered control-stream bytes
/// until `Ready`.
struct ClientHandshake {
  state : SetupHandshakeState
}

///|
/// Validate and snapshot local SETUP before opening the transport control stream.
/// `buffer_limit` bounds bytes buffered while receiving the SETUP frame; the
/// default matches `SessionConfig::control_stream_buffer_limit`.
pub fn ClientHandshake::new(
  version : Version,
  setup : @protocol.Setup,
  buffer_limit~ : UInt64 = default_handshake_buffer_limit,
) -> Result[ClientHandshake, HandshakeError] {
  match SetupHandshakeState::new(version, setup, buffer_limit) {
    Err(error) => Err(InvalidSetup(error))
    Ok(state) => Ok({ state, })
  }
}

///|
/// The version fixed when the handshake was constructed, not inferred from
/// received bytes.
pub fn ClientHandshake::version(self : ClientHandshake) -> Version {
  self.state.version()
}

///|
/// Write once to a newly opened unidirectional control stream, without FIN.
/// SETUP's message type is also the stream type; no extra prefix is required.
pub fn ClientHandshake::outbound_setup(self : ClientHandshake) -> Bytes {
  self.state.outbound_setup()
}

///|
/// Feed ordered bytes from the peer's unidirectional control stream.
/// Call only until Ready. The returned trailing bytes belong to the next
/// control-message handler.
pub fn ClientHandshake::receive(
  self : ClientHandshake,
  stream : StreamId,
  bytes : Bytes,
) -> Result[HandshakeProgress, HandshakeError] {
  self.state.receive(stream, bytes, validate_server_setup)
}

///|
/// A control stream ending at any point is a protocol violation (Draft 22 §3.3).
pub fn ClientHandshake::control_closed(
  _self : ClientHandshake,
) -> HandshakeError {
  ControlStreamClosed
}

///|
fn ClientHandshake::clear_buffer(self : ClientHandshake) -> Unit {
  self.state.clear_buffer()
}

///|
fn ClientHandshake::buffered_bytes(self : ClientHandshake) -> Int32 {
  self.state.buffered_bytes()
}
