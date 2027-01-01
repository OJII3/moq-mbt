///|
/// Validate a WebTransport CONNECT `:authority` value before it reaches the
/// HTTP/3 encoder. Empty, whitespace, control characters, userinfo, path, and
/// query/fragment delimiters are rejected.
fn wt_valid_authority(authority : String) -> Bool {
  if authority.is_empty() || authority.length() > 65535 {
    return false
  }
  for byte in @utf8.encode(authority) {
    let code = byte.to_int()
    if code <= 0x20 ||
      code == 0x7f ||
      code == 0x2f ||
      code == 0x3f ||
      code == 0x23 ||
      code == 0x40 {
      return false
    }
  }
  true
}

///|
/// Validate a WebTransport CONNECT `:path` value: it must be absolute and
/// contain no control characters or fragment delimiter.
fn wt_valid_path(path : String) -> Bool {
  if !path.has_prefix("/") {
    return false
  }
  for byte in @utf8.encode(path) {
    let code = byte.to_int()
    if code < 0x20 || code == 0x7f || code == 0x23 {
      return false
    }
  }
  true
}

///|
/// Native WebTransport-over-HTTP/3 draft-02 client connection.
///
/// Wraps a raw QUIC `Connection` negotiated with ALPN `h3` and the shared
/// `WebTransportAdapter`, which owns the Sans-I/O HTTP/3 `Client` state
/// machine, stream preambles, datagram prefixes, capabilities, error-code
/// translation, and session close capsules. This type only adds the client
/// handshake parameters and the public `ConnectionOps` / `NativeConnectionOps`
/// contract.
#warnings("-pub_struct_all_private")
pub struct WebTransportConnection {
  priv adapter : WebTransportAdapter
  priv version : @protocol.Version
}

///|
/// Connect to a WebTransport endpoint over HTTP/3 and begin the WebTransport
/// handshake. The CONNECT request is sent after the server's SETTINGS enable
/// WebTransport. `path` is the `:path` value (default `/`); `authority`
/// defaults to `host:port` with IPv6 brackets.
pub fn WebTransportConnection::connect_with_trust(
  host : String,
  port : Int32,
  path~ : String = "/",
  authority~ : String? = None,
  trust~ : Trust = System,
  config~ : TransportConfig = TransportConfig::default(),
  version~ : @protocol.Version = Draft22,
) -> WebTransportConnection raise TransportError {
  let resolved_path = if path.is_empty() || path.has_prefix("?") {
    "/" + path
  } else if !path.has_prefix("/") {
    "/" + path
  } else {
    path
  }
  let resolved_authority = match authority {
    Some(value) => value
    None =>
      if host.contains(":") {
        "[" + host + "]:" + port.to_string()
      } else {
        host + ":" + port.to_string()
      }
  }
  if !wt_valid_authority(resolved_authority) {
    raise TransportError("invalid WebTransport authority")
  }
  if !wt_valid_path(resolved_path) {
    raise TransportError("invalid WebTransport path")
  }
  let raw = Connection::connect_h3_with_trust(
    host,
    port,
    trust~,
    config~,
    version~,
  )
  let adapter = WebTransportAdapter::new_client(
    raw,
    resolved_authority,
    resolved_path,
    @protocol.alpn_for(version),
    config,
  )
  { adapter, version, }
}

///|
/// Block for the next application transport event, or return `Timeout`.
/// `Connected` is reported once the WebTransport session is established.
pub fn WebTransportConnection::next_event(
  self : WebTransportConnection,
  timeout_ms : Int32,
) -> Event raise TransportError {
  self.adapter.next_event(timeout_ms)
}

///|
/// The ALPN selected by TLS, `h3` after the QUIC handshake completes.
pub fn WebTransportConnection::negotiated_alpn(
  self : WebTransportConnection,
) -> Bytes? raise TransportError {
  self.adapter.negotiated_alpn()
}

///|
/// The WebTransport application protocol selected by the server, or `None`
/// before the session is established.
pub fn WebTransportConnection::negotiated_protocol(
  self : WebTransportConnection,
) -> String? {
  self.adapter.negotiated_protocol()
}

///|
/// The MoQ version offered for WebTransport `WT-Protocol` negotiation.
pub fn WebTransportConnection::offered_version(
  self : WebTransportConnection,
) -> @protocol.Version {
  self.version
}

///|
/// The MoQ version selected by `WT-Protocol` negotiation, or `None` before
/// the session is established and after it closes. The TLS ALPN stays `h3`;
/// callers select the MoQ session version from this value, not the ALPN.
pub fn WebTransportConnection::negotiated_version(
  self : WebTransportConnection,
) -> @protocol.Version? {
  self.adapter.negotiated_version()
}

///|
/// Whether the WebTransport session is established.
pub fn WebTransportConnection::session_established(
  self : WebTransportConnection,
) -> Bool {
  self.adapter.session_established()
}

///|
/// Client Initial Destination Connection ID, when the transport exposes it.
pub fn WebTransportConnection::initial_destination_connection_id(
  self : WebTransportConnection,
) -> Bytes? raise TransportError {
  self.adapter.initial_destination_connection_id()
}

///|
/// Latest WebTransport datagram capability. Disabled until the session is
/// established and the server enabled HTTP Datagrams; `max_length` excludes
/// the Quarter Stream ID prefix.
pub fn WebTransportConnection::datagram_send_capability(
  self : WebTransportConnection,
) -> DatagramSendCapability {
  self.adapter.datagram_send_capability()
}

///|
/// Close the WebTransport session and the underlying QUIC connection, waiting
/// for shutdown to complete. Sends a CLOSE_WEBTRANSPORT_SESSION capsule and
/// FIN when the session is established.
pub fn WebTransportConnection::close(
  self : WebTransportConnection,
  error_code~ : Int64 = 0,
) -> Unit {
  self.adapter.close(error_code~)
}

///|
/// Close immediately, waiting for the transport shutdown to complete.
pub fn WebTransportConnection::close_connection_now(
  self : WebTransportConnection,
  code : Int64,
) -> Unit {
  self.adapter.close_connection_now(code)
}

///|
pub impl ConnectionOps for WebTransportConnection with fn stream_capacity(self) {
  self.adapter.stream_capacity()
}

///|
pub impl ConnectionOps for WebTransportConnection with fn open_uni_stream(self) {
  self.adapter.open_uni_stream()
}

///|
pub impl ConnectionOps for WebTransportConnection with fn open_bidi_stream(self) {
  self.adapter.open_bidi_stream()
}

///|
pub impl ConnectionOps for WebTransportConnection with fn send_bytes(
  self,
  stream,
  bytes,
  fin,
) {
  self.adapter.send_bytes(stream, bytes, fin~)
}

///|
pub impl ConnectionOps for WebTransportConnection with fn send_datagram_bytes(
  self,
  bytes,
) {
  self.adapter.send_datagram_bytes(bytes)
}

///|
pub impl ConnectionOps for WebTransportConnection with fn abort_send_stream(
  self,
  stream,
  code,
) {
  self.adapter.abort_send_stream(stream, code)
}

///|
pub impl ConnectionOps for WebTransportConnection with fn stop_receiving_stream(
  self,
  stream,
  code,
) {
  self.adapter.stop_receiving_stream(stream, code)
}

///|
pub impl ConnectionOps for WebTransportConnection with fn close_connection(
  self,
  code,
) {
  self.adapter.close_connection(code)
}

///|
pub impl ConnectionOps for WebTransportConnection with fn poll_close_connection(
  self,
  now_ms,
  timeout_ms,
) {
  self.adapter.poll_close_connection(now_ms, timeout_ms)
}

///|
pub impl ConnectionOps for WebTransportConnection with fn on_close(
  self,
  observer,
) {
  self.adapter.on_close(observer)
}

///|
pub impl NativeConnectionOps for WebTransportConnection with fn next_event(
  self,
  timeout_ms,
) {
  self.next_event(timeout_ms)
}

///|
pub impl NativeConnectionOps for WebTransportConnection with fn offered_version(
  self,
) {
  self.offered_version()
}

///|
pub impl NativeConnectionOps for WebTransportConnection with fn negotiated_alpn(
  self,
) {
  self.negotiated_alpn()
}

///|
pub impl NativeConnectionOps for WebTransportConnection with fn negotiated_version(
  self,
) {
  self.negotiated_version()
}

///|
pub impl NativeConnectionOps for WebTransportConnection with fn datagram_send_capability(
  self,
) {
  self.datagram_send_capability()
}

///|
pub impl NativeConnectionOps for WebTransportConnection with fn close_connection_now(
  self,
  code,
) {
  self.close_connection_now(code)
}
