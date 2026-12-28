///|
/// Path served by `CertificateHttpServer`.
let http_certificate_path : String = "/certificate.sha256"

///|
/// Maximum request header bytes buffered per connection. A larger request is
/// answered with 431 and closed.
let http_certificate_max_header_bytes : Int32 = 8192

///|
/// Maximum concurrent HTTP connections retained by one server.
let http_certificate_max_connections : Int32 = 16

///|
/// Socket listen backlog requested for the HTTP listener.
let http_certificate_listen_backlog : Int32 = 16

///|
/// Maximum pending accepts drained in one `poll` call.
let http_certificate_accept_batch : Int32 = 8

///|
/// Buffer size for one nonblocking read.
let http_certificate_read_chunk_bytes : Int32 = 1024

///|
/// Inactivity timeout for a connection that has not completed its request or
/// response.
let http_certificate_connection_timeout_ms : UInt64 = 5000

///|
priv struct HttpConnection {
  stream : RawTcpStream
  request : Array[Byte]
  mut response : Bytes?
  mut response_offset : Int32
  mut last_active_ms : UInt64
}

///|
/// Minimal plain-HTTP/1.1 listener serving the served certificate's SHA-256
/// fingerprint at `GET /certificate.sha256`. `poll` must be called from the
/// owner's loop; each `poll` accepts pending connections, advances reads and
/// writes without blocking, and closes completed or idle connections.
struct CertificateHttpServer {
  mut raw : RawTcpListener?
  fingerprint_body : Bytes
  read_buffer : Bytes
  mut connections : Array[HttpConnection]
}

///|
priv enum HttpCertificateRoute {
  Fingerprint
  NotFound
  MethodNotAllowed
  BadRequest
  HeaderTooLarge
}

///|
fn http_listen_error_message(
  code : Int32,
  detail : Int32,
  bind_host : String,
) -> String {
  if code == 1 {
    "invalid HTTP bind host '\{bind_host}' (resolver error \{detail})"
  } else if code == 2 {
    "could not bind HTTP listener on '\{bind_host}' (error \{detail})"
  } else {
    "could not create HTTP listener on '\{bind_host}' (error \{code}/\{detail})"
  }
}

///|
/// Start a plain-HTTP listener on `bind_host`:`port` (`port = 0` binds an
/// ephemeral port). The listener serves the lowercase hex encoding of
/// `certificate_sha256` at `GET /certificate.sha256`.
pub fn CertificateHttpServer::listen(
  bind_host : String,
  port : Int32,
  certificate_sha256 : Bytes,
) -> CertificateHttpServer raise TransportError {
  if bind_host.is_empty() ||
    bind_host.length() > 255 ||
    bind_host.contains("\u0000") {
    raise TransportError("invalid HTTP bind host")
  }
  if port < 0 || port > 65535 {
    raise TransportError("invalid HTTP listen port")
  }
  if certificate_sha256.length() != 32 {
    raise TransportError(
      "HTTP certificate endpoint requires a 32-byte SHA-256 fingerprint",
    )
  }
  let status = Bytes::make(8, 0)
  let raw = native_tcp_listen(
    @utf8.encode(bind_host) + b"\x00",
    port,
    http_certificate_listen_backlog,
    status,
  )
  if !native_tcp_listener_valid(raw) {
    raise TransportError(
      http_listen_error_message(
        read_i32_le(status, 0),
        read_i32_le(status, 4),
        bind_host,
      ),
    )
  }
  {
    raw: Some(raw),
    fingerprint_body: @utf8.encode(@hex.encode(certificate_sha256)),
    read_buffer: Bytes::make(http_certificate_read_chunk_bytes, 0),
    connections: [],
  }
}

///|
/// Actual bound TCP port, or `-1` after `close`.
pub fn CertificateHttpServer::port(self : CertificateHttpServer) -> Int32 {
  match self.raw {
    Some(raw) => native_tcp_listener_port(raw)
    None => -1
  }
}

///|
fn find_http_header_end(request : Array[Byte]) -> Int32? {
  if request.length() < 4 {
    return None
  }
  for index in 0..<(request.length() - 3) {
    if request[index] == b'\r' &&
      request[index + 1] == b'\n' &&
      request[index + 2] == b'\r' &&
      request[index + 3] == b'\n' {
      return Some(index + 4)
    }
  }
  None
}

///|
fn request_text(request : Array[Byte], start : Int32, end : Int32) -> String {
  let slice : Array[Byte] = []
  for index in start..<end {
    slice.push(request[index])
  }
  @utf8.decode_lossy(Bytes::from_array(slice))
}

///|
fn classify_http_request(
  request : Array[Byte],
  header_end : Int32,
) -> HttpCertificateRoute {
  let mut line_end = -1
  for index in 0..<(header_end - 1) {
    if request[index] == b'\r' && request[index + 1] == b'\n' {
      line_end = index
      break
    }
  }
  if line_end <= 0 {
    return BadRequest
  }
  let mut first_space = -1
  let mut second_space = -1
  for index in 0..<line_end {
    if request[index] == b' ' {
      if first_space < 0 {
        first_space = index
      } else if second_space < 0 {
        second_space = index
      }
    }
  }
  if first_space <= 0 || second_space < 0 || second_space <= first_space + 1 {
    return BadRequest
  }
  let method_text = request_text(request, 0, first_space)
  let target = request_text(request, first_space + 1, second_space)
  let version = request_text(request, second_space + 1, line_end)
  if version != "HTTP/1.1" && version != "HTTP/1.0" {
    return BadRequest
  }
  if method_text != "GET" {
    return MethodNotAllowed
  }
  if !target.has_prefix("/") {
    return BadRequest
  }
  let path = match target.split("?").next() {
    Some(value) => value.to_owned()
    None => target
  }
  if path == http_certificate_path {
    Fingerprint
  } else {
    NotFound
  }
}

///|
fn http_bytes_response(
  status : String,
  extra_headers : String,
  body : Bytes,
) -> Bytes {
  let header = "HTTP/1.1 \{status}\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: \{body.length()}\r\n\{extra_headers}Connection: close\r\n\r\n"
  let out : Array[Byte] = []
  for byte in @utf8.encode(header) {
    out.push(byte)
  }
  for byte in body {
    out.push(byte)
  }
  Bytes::from_array(out)
}

///|
fn http_certificate_response(
  route : HttpCertificateRoute,
  fingerprint_body : Bytes,
) -> Bytes {
  match route {
    Fingerprint => http_bytes_response("200 OK", "", fingerprint_body)
    NotFound => http_bytes_response("404 Not Found", "", b"not found\n")
    MethodNotAllowed =>
      http_bytes_response(
        "405 Method Not Allowed", "Allow: GET\r\n", b"method not allowed\n",
      )
    BadRequest => http_bytes_response("400 Bad Request", "", b"bad request\n")
    HeaderTooLarge =>
      http_bytes_response(
        "431 Request Header Fields Too Large", "", b"request header fields too large\n",
      )
  }
}

///|
fn service_http_connection(
  conn : HttpConnection,
  read_buffer : Bytes,
  fingerprint_body : Bytes,
  now_ms : UInt64,
) -> Bool {
  if conn.response is None &&
    now_ms > conn.last_active_ms + http_certificate_connection_timeout_ms {
    return false
  }
  while conn.response is None {
    let read = native_tcp_read(conn.stream, read_buffer, read_buffer.length())
    if read > 0 {
      conn.last_active_ms = now_ms
      for index in 0..<read {
        conn.request.push(read_buffer[index])
      }
      if conn.request.length() > http_certificate_max_header_bytes {
        conn.response = Some(
          http_certificate_response(HeaderTooLarge, fingerprint_body),
        )
        break
      }
      match find_http_header_end(conn.request) {
        Some(header_end) => {
          let route = classify_http_request(conn.request, header_end)
          conn.response = Some(
            http_certificate_response(route, fingerprint_body),
          )
          break
        }
        None =>
          if conn.request.length() >= http_certificate_max_header_bytes {
            conn.response = Some(
              http_certificate_response(HeaderTooLarge, fingerprint_body),
            )
            break
          }
      }
    } else if read == 0 {
      return false
    } else if read == -1 {
      break
    } else {
      return false
    }
  }
  match conn.response {
    None => true
    Some(response) => {
      while conn.response_offset < response.length() {
        let written = native_tcp_write(
          conn.stream,
          response,
          conn.response_offset,
          response.length() - conn.response_offset,
        )
        if written > 0 {
          conn.response_offset += written
          conn.last_active_ms = now_ms
        } else if written == -1 {
          if now_ms >
            conn.last_active_ms + http_certificate_connection_timeout_ms {
            return false
          }
          return true
        } else {
          return false
        }
      }
      false
    }
  }
}

///|
/// Advance the HTTP listener without blocking. Accepts pending connections,
/// reads complete request headers, writes responses, and closes finished,
/// malformed, or idle connections. Call `close` to release the listener.
pub fn CertificateHttpServer::poll(self : CertificateHttpServer) -> Unit {
  match self.raw {
    None => return
    Some(listener) => {
      let now_ms = monotonic_now_ms()
      let mut accepted = 0
      while accepted < http_certificate_accept_batch &&
            self.connections.length() < http_certificate_max_connections {
        let stream = native_tcp_try_accept(listener)
        if !native_tcp_stream_valid(stream) {
          break
        }
        self.connections.push({
          stream,
          request: [],
          response: None,
          response_offset: 0,
          last_active_ms: now_ms,
        })
        accepted += 1
      }
      let active : Array[HttpConnection] = []
      for connection in self.connections {
        if service_http_connection(
            connection,
            self.read_buffer,
            self.fingerprint_body,
            now_ms,
          ) {
          active.push(connection)
        } else {
          native_tcp_stream_close(connection.stream)
        }
      }
      self.connections = active
    }
  }
}

///|
/// Close the listener and every retained connection. Idempotent.
pub fn CertificateHttpServer::close(self : CertificateHttpServer) -> Unit {
  for connection in self.connections {
    native_tcp_stream_close(connection.stream)
  }
  self.connections = []
  match self.raw {
    Some(raw) => {
      self.raw = None
      native_tcp_listener_close(raw)
    }
    None => ()
  }
}
