///|
/// Call `close` when finished; methods run on the calling thread.
struct Server {
  mut raw : RawServer?
  config : TransportConfig
  version : @protocol.Version
  certificate_fingerprint : Bytes
}

///|
let server_status_codes : ServerStatusCodes = ServerStatusCodes::new()

///|
fn server_listen_error_message(
  code : Int32,
  detail : Int32,
  cert_path : String,
  key_path : String,
  bind_host : String,
) -> String {
  if code == server_status_codes.cert_missing {
    "certificate file not found: \{cert_path}"
  } else if code == server_status_codes.cert_inaccessible {
    "certificate file is inaccessible: \{cert_path} (errno \{detail})"
  } else if code == server_status_codes.cert_not_file {
    "certificate path is not a regular file: \{cert_path}"
  } else if code == server_status_codes.cert_unreadable {
    "certificate file is not readable: \{cert_path} (errno \{detail})"
  } else if code == server_status_codes.key_missing {
    "private key file not found: \{key_path}"
  } else if code == server_status_codes.key_inaccessible {
    "private key file is inaccessible: \{key_path} (errno \{detail})"
  } else if code == server_status_codes.key_not_file {
    "private key path is not a regular file: \{key_path}"
  } else if code == server_status_codes.key_unreadable {
    "private key file is not readable: \{key_path} (errno \{detail})"
  } else if code == server_status_codes.invalid_host {
    "invalid bind host '\{bind_host}': resolution error \{detail}"
  } else if code == server_status_codes.host_no_address {
    "bind host '\{bind_host}' did not resolve to an IPv4 or IPv6 address"
  } else if code == server_status_codes.out_of_memory {
    "out of memory"
  } else if code == server_status_codes.msquic_open {
    "MsQuic open failed (status \{detail})"
  } else if code == server_status_codes.registration {
    "MsQuic registration failed (status \{detail})"
  } else if code == server_status_codes.configuration {
    "MsQuic configuration failed (status \{detail})"
  } else if code == server_status_codes.credential {
    "TLS credential load failed (status \{detail}); check certificate and key files"
  } else if code == server_status_codes.listener_open {
    "MsQuic listener open failed (status \{detail})"
  } else if code == server_status_codes.listener_start {
    "MsQuic listener start failed (status \{detail})"
  } else if code == server_status_codes.invalid_argument {
    "invalid server configuration"
  } else {
    "MsQuic server initialization failed"
  }
}

///|
let webtransport_alpn : Bytes = @protocol.http3_alpn_bytes()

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
  @protocol.version_from_alpn_bytes(alpn) == Some(version)
}

///|
fn validate_server_listen_options(
  bind_host : String,
  port : Int32,
  config : TransportConfig,
  version : @protocol.Version,
  webtransport : Bool,
) -> Unit raise TransportError {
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
    raise TransportError("WebTransport requires a supported MoQ version ALPN")
  }
}

///|
fn server_listen_native(
  cert_path : String,
  key_path : String,
  bind_host : String,
  port : Int32,
  config : TransportConfig,
  version : @protocol.Version,
  webtransport : Bool,
) -> RawServer raise TransportError {
  validate_server_listen_options(bind_host, port, config, version, webtransport)
  let alpn = @protocol.alpn_bytes_for(version)
  let cert_cstr = @utf8.encode(cert_path) + b"\x00"
  let key_cstr = @utf8.encode(key_path) + b"\x00"
  let host_cstr = @utf8.encode(bind_host) + b"\x00"
  let extra_alpn = server_extra_alpn(webtransport)
  let event_codes = NativeEventCodes::new().to_bytes()
  let status_codes = server_status_codes.to_bytes()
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
    config.bind_address_family.code(),
    native_registration_name,
    event_codes,
    event_codes.length(),
    status_codes,
    status_codes.length(),
    status_buffer,
  )
  if !native_server_valid(raw) {
    let code = read_i32_le(status_buffer, 0)
    let detail = read_i32_le(status_buffer, 4)
    raise TransportError(
      server_listen_error_message(code, detail, cert_path, key_path, bind_host),
    )
  }
  raw
}

///|
fn certificate_fingerprint_from_pem(
  path : String,
  data : Bytes,
) -> Bytes raise TransportError {
  let blocks = @pem.decode(data) catch {
    _ => raise TransportError("certificate file is not valid PEM: \{path}")
  }
  for block in blocks {
    if block.label == "CERTIFICATE" {
      return @sha256.sum256(block.bytes)
    }
    if block.label == "TRUSTED CERTIFICATE" || block.label == "X509 CERTIFICATE" {
      raise TransportError(
        "unsupported certificate PEM block in \{path}: expected CERTIFICATE first, got \{block.label}",
      )
    }
  }
  raise TransportError(
    "certificate file contains no CERTIFICATE block: \{path}",
  )
}

///|
/// Start a QUIC listener offering the ALPN for `version` and the given TLS
/// source. `port` may be 0 to bind an ephemeral UDP port. When `webtransport`
/// is true, the listener also offers the `h3` ALPN; `webtransport` requires
/// Draft 22.
pub fn Server::listen_tls(
  tls : ServerTls,
  bind_host : String,
  port : Int32,
  config~ : TransportConfig = TransportConfig::default(),
  version~ : @protocol.Version = Draft22,
  webtransport~ : Bool = false,
) -> Server raise TransportError {
  tls.validate()
  validate_server_listen_options(bind_host, port, config, version, webtransport)
  match tls {
    Files({ cert, key, }) => {
      let data = read_tls_material(cert)
      let fingerprint = certificate_fingerprint_from_pem(cert, data)
      let cert_tmp = write_private_temp_file("moq-cert-", data, "certificate")
      defer remove_temp_file(cert_tmp)
      let raw = server_listen_native(
        cert_tmp, key, bind_host, port, config, version, webtransport,
      )
      { raw: Some(raw), config, version, certificate_fingerprint: fingerprint, }
    }
    Generate({ hosts, }) => {
      let now = native_unix_time_seconds()
      let generated = @tls_generate.generate_self_signed_certificate(
        hosts,
        now,
        random=fn(length) {
          let out = Bytes::make(length, 0)
          let status = native_secure_random(out, length)
          if status != 0 {
            None
          } else {
            Some(out)
          }
        },
      ) catch {
        TlsGenerateError(message) => raise TransportError(message)
      }
      let cert_tmp = write_private_temp_file(
        "moq-cert-",
        generated.cert_pem,
        "certificate",
      )
      defer remove_temp_file(cert_tmp)
      let key_tmp = write_private_temp_file(
        "moq-key-",
        generated.key_pem,
        "private key",
      )
      defer remove_temp_file(key_tmp)
      let raw = server_listen_native(
        cert_tmp, key_tmp, bind_host, port, config, version, webtransport,
      )
      {
        raw: Some(raw),
        config,
        version,
        certificate_fingerprint: @sha256.sum256(generated.cert_der),
      }
    }
  }
}

///|
/// SHA-256 digest of the DER-encoded leaf certificate served by this
/// listener. Use lowercase hex encoding for the `/certificate.sha256` value
/// and fingerprint pins.
pub fn Server::certificate_sha256(self : Server) -> Bytes {
  self.certificate_fingerprint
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
