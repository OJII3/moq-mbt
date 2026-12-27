///|
/// Call `close` when finished; methods run on the calling thread.
struct Server {
  mut raw : RawServer?
  config : TransportConfig
  version : @protocol.Version
}

///|
/// Server status codes 1..18 must stay in sync with `MOQ_SERVER_STATUS_*` in
/// `src/transport/msquic.c`.
let server_status_cert_missing : Int32 = 1

///|
let server_status_cert_inaccessible : Int32 = 2

///|
let server_status_cert_not_file : Int32 = 3

///|
let server_status_cert_unreadable : Int32 = 4

///|
let server_status_key_missing : Int32 = 5

///|
let server_status_key_inaccessible : Int32 = 6

///|
let server_status_key_not_file : Int32 = 7

///|
let server_status_key_unreadable : Int32 = 8

///|
let server_status_invalid_host : Int32 = 9

///|
let server_status_host_no_address : Int32 = 10

///|
let server_status_out_of_memory : Int32 = 11

///|
let server_status_msquic_open : Int32 = 12

///|
let server_status_registration : Int32 = 13

///|
let server_status_configuration : Int32 = 14

///|
let server_status_credential : Int32 = 15

///|
let server_status_listener_open : Int32 = 16

///|
let server_status_listener_start : Int32 = 17

///|
let server_status_invalid_argument : Int32 = 18

///|
fn server_listen_error_message(
  code : Int32,
  detail : Int32,
  cert_path : String,
  key_path : String,
  bind_host : String,
) -> String {
  if code == server_status_cert_missing {
    "certificate file not found: \{cert_path}"
  } else if code == server_status_cert_inaccessible {
    "certificate file is inaccessible: \{cert_path} (errno \{detail})"
  } else if code == server_status_cert_not_file {
    "certificate path is not a regular file: \{cert_path}"
  } else if code == server_status_cert_unreadable {
    "certificate file is not readable: \{cert_path} (errno \{detail})"
  } else if code == server_status_key_missing {
    "private key file not found: \{key_path}"
  } else if code == server_status_key_inaccessible {
    "private key file is inaccessible: \{key_path} (errno \{detail})"
  } else if code == server_status_key_not_file {
    "private key path is not a regular file: \{key_path}"
  } else if code == server_status_key_unreadable {
    "private key file is not readable: \{key_path} (errno \{detail})"
  } else if code == server_status_invalid_host {
    "invalid bind host '\{bind_host}': resolution error \{detail}"
  } else if code == server_status_host_no_address {
    "bind host '\{bind_host}' did not resolve to an IPv4 or IPv6 address"
  } else if code == server_status_out_of_memory {
    "out of memory"
  } else if code == server_status_msquic_open {
    "MsQuic open failed (status \{detail})"
  } else if code == server_status_registration {
    "MsQuic registration failed (status \{detail})"
  } else if code == server_status_configuration {
    "MsQuic configuration failed (status \{detail})"
  } else if code == server_status_credential {
    "TLS credential load failed (status \{detail}); check certificate and key files"
  } else if code == server_status_listener_open {
    "MsQuic listener open failed (status \{detail})"
  } else if code == server_status_listener_start {
    "MsQuic listener start failed (status \{detail})"
  } else if code == server_status_invalid_argument {
    "invalid server configuration"
  } else {
    "MsQuic server initialization failed"
  }
}

///|
let webtransport_alpn : Bytes = b"h3"

///|
fn server_extra_alpn(webtransport : Bool) -> Bytes {
  if webtransport {
    webtransport_alpn
  } else {
    b""
  }
}

///|
fn webtransport_listen_supported(
  version : @protocol.Version,
  alpn : Bytes,
) -> Bool {
  version == Draft22 && alpn == @protocol.alpn_bytes_for(Draft22)
}

///|
/// Start a QUIC listener offering the ALPN for `version` and the given PEM
/// certificate and private key files. `port` may be 0 to bind an ephemeral UDP
/// port. When `webtransport` is true, the listener also offers the `h3` ALPN;
/// `webtransport` requires Draft 22.
pub fn Server::listen(
  cert_path : String,
  key_path : String,
  bind_host : String,
  port : Int32,
  config~ : TransportConfig = TransportConfig::default(),
  version~ : @protocol.Version = Draft22,
  webtransport~ : Bool = false,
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
  config.validate()
  let alpn = @protocol.alpn_bytes_for(version)
  if webtransport && !webtransport_listen_supported(version, alpn) {
    raise TransportError("WebTransport requires Draft 22")
  }
  let cert_cstr = @utf8.encode(cert_path) + b"\x00"
  let key_cstr = @utf8.encode(key_path) + b"\x00"
  let host_cstr = @utf8.encode(bind_host) + b"\x00"
  let extra_alpn = server_extra_alpn(webtransport)
  let status_buffer = Bytes::make(8, 0)
  let raw = native_server_listen(
    cert_cstr,
    key_cstr,
    host_cstr,
    port,
    alpn,
    alpn.length(),
    extra_alpn,
    extra_alpn.length(),
    config.max_queued_bytes,
    config.max_queued_events,
    config.resume_queued_bytes,
    config.resume_queued_events,
    config.max_peer_bidi_streams,
    config.max_peer_unidi_streams,
    config.handshake_timeout_ms,
    config.idle_timeout_ms,
    config.execution_profile.code(),
    config.send_buffering,
    config.datagram_receive,
    status_buffer,
  )
  if !native_server_valid(raw) {
    let code = read_i32_le(status_buffer, 0)
    let detail = read_i32_le(status_buffer, 4)
    raise TransportError(
      server_listen_error_message(code, detail, cert_path, key_path, bind_host),
    )
  }
  { raw: Some(raw), config, version, }
}

///|
fn Server::handle(self : Server) -> RawServer raise TransportError {
  guard self.raw is Some(raw) else { raise ServerClosed }
  raw
}

///|
/// Accept the next incoming connection. A timeout of 0 polls without blocking;
/// a positive timeout waits up to `timeout_ms`; a negative timeout waits until
/// a connection is accepted or the server closes.
pub fn Server::accept(
  self : Server,
  timeout_ms : Int32,
) -> Connection? raise TransportError {
  let raw = self.handle()
  let connection = native_server_accept(raw, timeout_ms)
  if !native_connection_valid(connection) {
    None
  } else {
    Some(Connection::from_raw(connection, self.config, self.version))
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
