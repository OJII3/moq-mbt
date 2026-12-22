///|
/// Native MsQuic server listener. Accepted connections are `Connection` values.
/// Call `close` when finished; methods run on the calling thread.
struct Server {
  mut raw : RawServer?
}

///|
fn server_error_message(bytes : Bytes) -> String {
  let array = bytes.to_array()
  let mut length = 0
  while length < array.length() && array[length] != b'\x00' {
    length += 1
  }
  @utf8.decode_lossy(bytes[:length])
}

///|
/// Start a QUIC listener using ALPN `moqt-22` and the given PEM certificate and
/// private key files. `port` may be 0 to bind an ephemeral UDP port.
pub fn Server::listen(
  cert_path : String,
  key_path : String,
  bind_host : String,
  port : Int32,
) -> Server raise TransportError {
  if cert_path.is_empty() || cert_path.contains("\u0000") {
    raise TransportError("invalid certificate path")
  }
  if key_path.is_empty() || key_path.contains("\u0000") {
    raise TransportError("invalid private key path")
  }
  if bind_host.is_empty() ||
    bind_host.length() > 255 ||
    bind_host.contains("\u0000") {
    raise TransportError("invalid bind host")
  }
  if port < 0 || port > 65535 {
    raise TransportError("invalid server port")
  }
  let cert_cstr = @utf8.encode(cert_path) + b"\x00"
  let key_cstr = @utf8.encode(key_path) + b"\x00"
  let host_cstr = @utf8.encode(bind_host) + b"\x00"
  let alpn = b"moqt-22"
  let error_buffer = Bytes::make(512, 0)
  let raw = native_server_listen(
    cert_cstr,
    key_cstr,
    host_cstr,
    port,
    alpn,
    alpn.length(),
    max_bytes,
    max_events,
    max_streams,
    handshake_timeout_ms,
    idle_timeout_ms,
    error_buffer,
    error_buffer.length(),
  )
  if !native_server_valid(raw) {
    let message = server_error_message(error_buffer)
    raise TransportError(
      if message.is_empty() {
        "MsQuic server initialization failed"
      } else {
        message
      },
    )
  }
  { raw: Some(raw), }
}

///|
fn Server::handle(self : Server) -> RawServer raise TransportError {
  guard self.raw is Some(raw) else { raise ServerClosed }
  raw
}

///|
/// Accept the next incoming connection. A non-positive timeout polls without
/// blocking; a positive timeout waits up to `timeout_ms`; a negative timeout
/// waits until a connection is accepted or the server closes.
pub fn Server::accept(
  self : Server,
  timeout_ms : Int32,
) -> Connection? raise TransportError {
  let raw = self.handle()
  let connection = native_server_accept(raw, timeout_ms)
  if !native_connection_valid(connection) {
    None
  } else {
    Some(Connection::from_raw(connection))
  }
}

///|
/// Monotonic server activity counter bumped by listener and connection activity
/// and by server close.
pub fn Server::activity(self : Server) -> UInt64 raise TransportError {
  let raw = self.handle()
  native_server_activity(raw).reinterpret_as_uint64()
}

///|
/// Block until server activity differs from `activity` or the timeout expires.
/// `timeout_ms < 0` waits indefinitely. Returns the current activity counter.
pub fn Server::wait(
  self : Server,
  activity : UInt64,
  timeout_ms : Int32,
) -> UInt64 raise TransportError {
  let raw = self.handle()
  native_server_wait(raw, activity.reinterpret_as_int64(), timeout_ms).reinterpret_as_uint64()
}

///|
/// The actual local UDP port bound by the listener.
pub fn Server::port(self : Server) -> Int32 raise TransportError {
  let raw = self.handle()
  let port = native_server_port(raw)
  if port == -1 {
    raise ServerClosed
  }
  if port < 0 {
    raise TransportError("failed to query server port")
  }
  port
}

///|
/// Close the listener and free queued unaccepted connections. Calling this
/// method more than once is harmless. Already accepted connections remain valid
/// until their own `close` is called.
pub fn Server::close(self : Server) -> Unit {
  if self.raw is Some(raw) {
    self.raw = None
    native_server_close(raw)
  }
}
