///|
/// An error from a WebTransport adapter operation.
///
/// URL admission, API availability, connection setup, and close-argument
/// validation are decided in MoonBit. The JavaScript FFI only parses inputs
/// and reports primitive success or failure.
#derive(Debug, Eq)
pub(all) suberror WebTransportError {
  /// The browser URL parser rejected the input as an absolute URL.
  InvalidUrl(String)
  /// The URL scheme is neither `https:` nor `moqt:`.
  UnsupportedScheme(String)
  /// The URL has no host name.
  MissingHost(String)
  /// The URL embeds a user name or password.
  UrlHasCredentials(String)
  /// The URL carries a fragment.
  UrlHasFragment(String)
  /// The browser does not expose the `WebTransport` constructor.
  ApiUnavailable
  /// Creating or initializing the browser connection failed.
  ConnectionFailed(String)
  /// The close code does not fit the Web API's unsigned 32-bit range.
  InvalidCloseCode(Int64)
  /// The UTF-8 close reason exceeds the Web API's 1024-byte limit.
  CloseReasonTooLong(Int32)
}

///|
/// Return a user-facing description of the error.
pub fn WebTransportError::message(self : WebTransportError) -> String {
  match self {
    InvalidUrl(url) => "invalid WebTransport URL: \{url}"
    UnsupportedScheme(scheme) =>
      "expected an https:// or moqt:// URL, got scheme \{scheme}"
    MissingHost(url) => "WebTransport URL has no host name: \{url}"
    UrlHasCredentials(url) =>
      "WebTransport URL must not contain credentials: \{url}"
    UrlHasFragment(url) =>
      "WebTransport URL must not contain a fragment: \{url}"
    ApiUnavailable =>
      "WebTransport API is unavailable; use a supporting browser in a secure context"
    ConnectionFailed(message) => "WebTransport connection failed: \{message}"
    InvalidCloseCode(code) =>
      "WebTransport close code must be an unsigned 32-bit integer, got \{code}"
    CloseReasonTooLong(length) =>
      "WebTransport close reason is \{length} UTF-8 bytes; the limit is 1024"
  }
}

///|
pub impl Show for WebTransportError with fn output(self, logger) {
  logger.write_string(self.message())
}

///|
/// A rejected WebTransport operation as reported by the browser.
pub(all) struct WebTransportFailure {
  name : String
  message : String
  source : String?
  stream_error_code : Int64?
}

///|
/// The close code and reason exchanged when a WebTransport session closes.
pub(all) struct WebTransportCloseInfo {
  close_code : Int64
  reason : String
}

///|
/// How a WebTransport session closed.
#non_exhaustive
pub(all) enum WebTransportClose {
  LocalClose
  PeerClose(WebTransportCloseInfo)
  Failed(WebTransportFailure)
}

///|
/// Browser WebTransport session for MOQT draft-22.
/// `closed` resolves once with the local or peer close, or with
/// `WebTransportClose::Failed` when the connection ends with a failure; it
/// does not reject. Closing while `ready` is pending cancels that connection.
struct WebTransportConnection {
  raw : @js.Any
  ready : @js.Promise[Result[String, WebTransportFailure]]
  closed : @js.Promise[WebTransportClose]
  locally_closed : Ref[Bool]
  /// The version selected by the subprotocol negotiation; `None` until the
  /// connection's `ready` promise resolves.
  negotiated_version : Ref[@protocol.Version?]
  stream_manager : WebTransportStreamManager
  datagram_manager : WebTransportDatagramManager
}

///|
/// Create a WebTransport session from an HTTPS URL or an MOQT URI. For an
/// MOQT URI, its path and query are preserved while replacing `moqt:` with
/// `https:`. An empty hash list uses the browser's default Web PKI validation;
/// supplying SHA-256 hashes pins the server certificate.
#warnings("-result_error_return")
pub fn WebTransportConnection::connect(
  moqt_uri : String,
  certificate_hashes~ : Array[@arraybuffer.Uint8Array] = [],
) -> Result[WebTransportConnection, WebTransportError] {
  let url = match resolve_webtransport_url(moqt_uri) {
    Ok(url) => url
    Err(error) => return Err(error)
  }
  let connection_box : Ref[WebTransportConnection?] = Ref(None)
  let raw_box : Ref[@js.Any?] = Ref(None)
  let api_unavailable = Ref(false)
  let negotiated_version : Ref[@protocol.Version?] = Ref(None)
  let _result = @js.try_sync(fn() {
    let raw = ffi_webtransport_new(
      url,
      moqt_protocol,
      FixedArray::from_array(certificate_hashes),
    )
    if @js.is_nullish(raw) {
      api_unavailable.val = true
      return @js.undefined()
    }
    raw_box.val = Some(raw)
    let ready_raw : @js.Any = raw["ready"]
    let closed_raw : @js.Any = raw["closed"]
    let locally_closed_box = Ref(false)
    let ready_settled = ffi_webtransport_settle(ready_raw)
    let ready : @js.Promise[Result[String, WebTransportFailure]] = ready_settled
      .then(fn(settled) {
        if !settled["ok"].cast() {
          @js.Promise::resolve(Err(webtransport_failure(settled["error"])))
        } else if locally_closed_box.val {
          @js.Promise::resolve(
            Err({
              name: "AbortError",
              message: "connection closed while waiting for ready",
              source: Some("session"),
              stream_error_code: None,
            }),
          )
        } else {
          let selected : String = raw["protocol"].cast()
          if selected != moqt_protocol {
            let error = WebTransportFailure::{
              name: "ProtocolError",
              message: "server selected unsupported WebTransport protocol: " +
              selected,
              source: None,
              stream_error_code: None,
            }
            if connection_box.val is Some(connection) {
              ignore(connection.close(0L, ""))
            }
            @js.Promise::resolve(Err(error))
          } else {
            // `selected` matched the ALPN we offered, so the reverse table
            // records the version the session must use.
            negotiated_version.val = @protocol.version_from_alpn(selected)
            @js.Promise::resolve(Ok(selected))
          }
        }
      })
      .catch_(fn(error) {
        @js.Promise::resolve(Err(webtransport_failure(@js.any(error))))
      })
    let closed_settled = ffi_webtransport_settle(closed_raw)
    let closed : @js.Promise[WebTransportClose] = closed_settled.then(fn(
      settled,
    ) {
      let outcome = @js.throwable(fn() -> WebTransportClose {
        if !settled["ok"].cast() {
          Failed(webtransport_failure(settled["error"]))
        } else {
          let info = settled["value"]
          let close_code = if @js.is_nullish(info) {
            0L
          } else {
            @js.throwable(fn() -> Int64 { ffi_webtransport_close_code(info) }) catch {
              ThrowError(_) => 0L
            }
          }
          let reason_value = if @js.is_nullish(info) {
            @js.undefined()
          } else {
            @js.throwable(fn() -> @js.Any { info["reason"] }) catch {
              ThrowError(_) => @js.undefined()
            }
          }
          let reason = if @js.typeof_(reason_value) == "string" {
            reason_value.cast()
          } else {
            ""
          }
          let close_info = WebTransportCloseInfo::{ close_code, reason, }
          if locally_closed_box.val {
            LocalClose
          } else {
            PeerClose(close_info)
          }
        }
      }) catch {
        ThrowError(_) => Failed(webtransport_failure(@js.undefined()))
      }
      match connection_box.val {
        Some(connection) => {
          ignore(
            @js.throwable(fn() {
              connection.stream_manager.connection_closed(outcome)
            }) catch {
              ThrowError(_) => ()
            },
          )
          ignore(
            @js.throwable(fn() {
              connection.datagram_manager.connection_closed()
            }) catch {
              ThrowError(_) => ()
            },
          )
        }
        None => ()
      }
      @js.Promise::resolve(outcome)
    })
    let connection = WebTransportConnection::{
      raw,
      ready,
      closed,
      locally_closed: locally_closed_box,
      negotiated_version,
      stream_manager: {
        raw,
        locally_closed: locally_closed_box,
        streams: {},
        active_incoming: 0,
        active_outgoing: 0,
        events: @deque.from_array([]),
        event_waiters: @deque.from_array([]),
        next_stream_ref: Ref(1L),
        pending_stream_opens: Ref(0),
        send_budget: SendQueueBudget::new(
          max_pending_stream_sends, max_pending_stream_send_bytes,
        ),
        pending_event_bytes: Ref(0),
        connection_ended: Ref(false),
        final_close: Ref(None),
        read_paused: Ref(false),
        read_resume_waiters: @deque.from_array([]),
        event_queue_count_overflows: 0,
        event_queue_byte_overflows: 0,
        active_stream_limit_overflows: 0,
        last_overflow: None,
      },
      datagram_manager: WebTransportDatagramManager::new(raw),
    }
    connection_box.val = Some(connection)
    connection.stream_manager.start_accepting_streams()
    connection.datagram_manager.start_reading()
    @js.undefined()
  }) catch {
    JsError(message) => {
      match raw_box.val {
        Some(raw) =>
          ignore(
            @js.throwable(fn() -> Result[Unit, @js.Any] {
              ffi_webtransport_close(raw, 0L, "")
              Ok(())
            }) catch {
              ThrowError(_) => Err(@js.undefined())
            },
          )
        None => ()
      }
      return Err(ConnectionFailed(message))
    }
  }
  if api_unavailable.val {
    return Err(ApiUnavailable)
  }
  match connection_box.val {
    Some(connection) => Ok(connection)
    None =>
      Err(ConnectionFailed("WebTransport constructor returned no connection"))
  }
}

///|
/// The MoQ version selected by the WebTransport subprotocol negotiation.
/// Returns `None` until the connection's `ready` promise resolves with an
/// accepted subprotocol. An unsupported selection rejects `ready` and leaves
/// this value `None`.
pub fn WebTransportConnection::negotiated_version(
  self : WebTransportConnection,
) -> @protocol.Version? {
  self.negotiated_version.val
}

///|
/// The MoQ version this client offered for the WebTransport subprotocol.
/// Because the adapter accepts only the offered identifier, a successful
/// negotiation always selects this version.
pub fn WebTransportConnection::offered_version(
  _self : WebTransportConnection,
) -> @protocol.Version {
  webtransport_offered_version
}

///|
/// Wait for the next stream lifecycle or data event. Data chunks preserve the
/// exact Uint8Array view range and are copied into owned MoonBit Bytes.
pub fn WebTransportConnection::next_stream_event(
  self : WebTransportConnection,
) -> @js.Promise[WebTransportStreamEvent] {
  self.stream_manager.next_stream_event()
}

///|
/// Count active streams by direction and report why the adapter last stopped
/// a stream. Incoming and outgoing streams have separate limits.
pub fn WebTransportConnection::stream_statistics(
  self : WebTransportConnection,
) -> WebTransportStreamStatistics {
  self.stream_manager.statistics()
}

///|
/// Whether another locally opened stream can be registered without exceeding
/// the outgoing stream limit. Pending opens count against the limit.
pub fn WebTransportConnection::has_outgoing_stream_capacity(
  self : WebTransportConnection,
) -> Bool {
  self.stream_manager.has_outgoing_stream_capacity()
}

///|
/// Synchronously report whether a stream write of `bytes_len` bytes fits the
/// local pending-send budget. Callers on the JS thread can check this before
/// `write_stream` so a full local queue becomes backpressure instead of a
/// stream failure.
pub fn WebTransportConnection::has_stream_send_capacity(
  self : WebTransportConnection,
  bytes_len : Int32,
) -> Bool {
  self.stream_manager.has_send_capacity(bytes_len)
}

///|
/// Report whether unreliable datagrams are available and the largest payload
/// accepted by this WebTransport session.
pub fn WebTransportConnection::datagram_capability(
  self : WebTransportConnection,
) -> WebTransportDatagramCapability {
  self.datagram_manager.capability()
}

///|
/// Wait for one incoming datagram. Each event preserves the browser's original
/// datagram boundary; payload bytes are copied into MoonBit-owned storage.
pub fn WebTransportConnection::next_datagram(
  self : WebTransportConnection,
) -> @js.Promise[WebTransportDatagramEvent] {
  self.datagram_manager.next_datagram()
}

///|
/// Send one datagram without adding MoQ or HTTP Datagram framing. Completion
/// reports local Web Streams write completion, not QUIC acknowledgement or
/// peer delivery.
pub fn WebTransportConnection::send_datagram(
  self : WebTransportConnection,
  bytes : Bytes,
) -> @js.Promise[Result[Unit, WebTransportDatagramError]] {
  self.datagram_manager.send_datagram(bytes)
}

///|
/// Open a local unidirectional stream and return its opaque session reference.
/// The corresponding StreamStarted event is queued before any data event.
pub fn WebTransportConnection::open_unidirectional(
  self : WebTransportConnection,
) -> @js.Promise[Result[Int64, WebTransportFailure]] {
  self.stream_manager.open_unidirectional()
}

///|
/// Open a local bidirectional stream and return its opaque session reference.
pub fn WebTransportConnection::open_bidirectional(
  self : WebTransportConnection,
) -> @js.Promise[Result[Int64, WebTransportFailure]] {
  self.stream_manager.open_bidirectional()
}

///|
/// Write bytes in call order, respecting writer.ready. `fin=true` closes the
/// send side after the write. Completion means the browser accepted the write;
/// non-final writes do not report a QUIC acknowledgement. A final write waits
/// for WebTransport close and emits StreamDataCommitted.
pub fn WebTransportConnection::write_stream(
  self : WebTransportConnection,
  stream : Int64,
  bytes : Bytes,
  fin~ : Bool = false,
) -> @js.Promise[Result[Unit, WebTransportFailure]] {
  self.stream_manager.write_stream(stream, bytes, fin~)
}

///|
/// Cancel the receive side. This maps to reader.cancel and reports a stream
/// reset only when the browser rejects the operation.
pub fn WebTransportConnection::cancel_stream_read(
  self : WebTransportConnection,
  stream : Int64,
  error_code : Int64,
) -> @js.Promise[Result[Unit, WebTransportFailure]] {
  self.stream_manager.cancel_stream_read(stream, error_code)
}

///|
/// Abort the send side with a WebTransport stream error code.
pub fn WebTransportConnection::abort_stream_write(
  self : WebTransportConnection,
  stream : Int64,
  error_code : Int64,
) -> @js.Promise[Result[Unit, WebTransportFailure]] {
  self.stream_manager.abort_stream_write(stream, error_code)
}

///|
/// Resolves `true` when Draft 22 negotiation succeeds. If the timeout expires,
/// the pending WebTransport connection is closed and this resolves `false`.
/// Rejections from the browser's `ready` promise are preserved.
pub fn WebTransportConnection::wait_ready(
  self : WebTransportConnection,
  timeout_ms : Int32,
) -> @js.Promise[Result[Bool, WebTransportFailure]] {
  let ready : @js.Promise[Result[Bool, WebTransportFailure]] = self.ready.then(fn(
    result,
  ) {
    @js.Promise::resolve(result.map(_ => true))
  })
  let timeout : @js.Promise[Result[Bool, WebTransportFailure]] = @js.from_async(async fn() {
      @js.sleep(timeout_ms)
      Ok(false)
    },
  )
  let raced : @js.Promise[Result[Bool, WebTransportFailure]] = @js.Promise::race([
      ready, timeout,
    ],
  )
  raced
  .then(fn(result) {
    if result is Ok(false) {
      ignore(self.close(0L, ""))
    }
    @js.Promise::resolve(result)
  })
  .catch_(fn(error) {
    @js.Promise::resolve(Err(webtransport_failure(@js.any(error))))
  })
}

///|
/// Resolve when the WebTransport handshake completes.
pub fn WebTransportConnection::ready(
  self : WebTransportConnection,
) -> @js.Promise[Result[String, WebTransportFailure]] {
  self.ready
}

///|
/// Resolve once with the local close, the peer close, or
/// `WebTransportClose::Failed` when the connection ends with a failure. The
/// returned promise always resolves; inspect the `WebTransportClose` variant.
pub fn WebTransportConnection::closed(
  self : WebTransportConnection,
) -> @js.Promise[WebTransportClose] {
  self.closed
}

///|
/// Return the WebTransport subprotocol selected by the server.
pub fn WebTransportConnection::protocol(
  self : WebTransportConnection,
) -> String {
  self.raw["protocol"].cast()
}

///|
fn webtransport_failure(error : @js.Any) -> WebTransportFailure {
  if @js.is_nullish(error) {
    return {
      name: "Error",
      message: "unknown WebTransport error",
      source: None,
      stream_error_code: None,
    }
  }
  let name = js_string_property(error, "name").unwrap_or("Error")
  let message = match js_string_property(error, "message") {
    Some(message) => message
    None =>
      match js_string_property(error, "_0") {
        Some(message) => message
        None =>
          match @js.typeof_(error) {
            "string" | "number" | "boolean" | "bigint" =>
              @js.Any::to_string(error)
            _ => "unknown WebTransport error"
          }
      }
  }
  let source = js_string_property(error, "source")
  let stream_error_code = match js_any_property(error, "streamErrorCode") {
    Some(code_value) if !@js.is_nullish(code_value) => {
      let code_result = @js.throwable(fn() -> Result[Int64, @js.Any] {
        Ok(ffi_webtransport_stream_error_code(code_value))
      }) catch {
        ThrowError(_) => Err(@js.undefined())
      }
      match code_result {
        Ok(code) => Some(code)
        Err(_) => None
      }
    }
    _ => None
  }
  { name, message, source, stream_error_code, }
}

///|
/// Read a string property from an arbitrary JavaScript value, returning None
/// for missing, non-string, or inaccessible properties.
fn js_string_property(value : @js.Any, key : String) -> String? {
  match js_any_property(value, key) {
    Some(raw) =>
      if @js.typeof_(raw) == "string" {
        Some(raw.cast())
      } else {
        None
      }
    None => None
  }
}

///|
/// Read a property from an arbitrary JavaScript value, returning None when the
/// property access throws.
fn js_any_property(value : @js.Any, key : String) -> @js.Any? {
  let result = @js.throwable(fn() -> Result[@js.Any, @js.Any] { Ok(value[key]) }) catch {
    ThrowError(_) => Err(@js.undefined())
  }
  match result {
    Ok(raw) => Some(raw)
    Err(_) => None
  }
}

///|
/// Close the session once. Close codes must fit the Web API's unsigned-long
/// range and reason must fit its 1024-byte UTF-8 limit.
#warnings("-result_error_return")
pub fn WebTransportConnection::close(
  self : WebTransportConnection,
  close_code : Int64,
  reason : String,
) -> Result[Unit, WebTransportError] {
  if close_code < 0L || close_code > 4294967295L {
    return Err(InvalidCloseCode(close_code))
  }
  let reason_bytes = @utf8.encode(reason).length()
  if reason_bytes > 1024 {
    return Err(CloseReasonTooLong(reason_bytes))
  }
  if !self.locally_closed.val {
    self.locally_closed.val = true
    ffi_webtransport_close(self.raw, close_code, reason)
  }
  Ok(())
}

///|
/// Whether the local endpoint initiated the close.
pub fn WebTransportConnection::was_closed_locally(
  self : WebTransportConnection,
) -> Bool {
  self.locally_closed.val
}

///|
/// Pause the adapter's stream and datagram reader loops while the session
/// driver needs session notices drained before it can accept more events.
fn WebTransportConnection::pause_receiving(
  self : WebTransportConnection,
) -> Unit {
  self.stream_manager.pause_reading()
  self.datagram_manager.pause_reading()
}

///|
/// Resume the adapter's stream and datagram reader loops.
fn WebTransportConnection::resume_receiving(
  self : WebTransportConnection,
) -> Unit {
  self.stream_manager.resume_reading()
  self.datagram_manager.resume_reading()
}

///|
/// Whether the adapter's stream and datagram reader loops are paused because
/// the session driver needs session notices drained.
pub fn WebTransportConnection::receiving_paused(
  self : WebTransportConnection,
) -> Bool {
  self.stream_manager.read_paused.val || self.datagram_manager.read_paused.val
}

///|
/// The parsed components of a URL accepted by the WebTransport adapter.
priv struct WebTransportUrl {
  scheme : String
  host : String
  hostname : String
  path : String
  query : String
  username : String
  password : String
  fragment : String
}

///|
/// Validate an `https://` or `moqt://` URL and return the URL passed to the
/// WebTransport constructor. The FFI parses the input; scheme admission,
/// authority checks, and `moqt:` to `https:` translation happen here so the
/// JavaScript layer makes no policy decision.
#warnings("-result_error_return")
fn resolve_webtransport_url(
  moqt_uri : String,
) -> Result[String, WebTransportError] {
  let parsed = ffi_webtransport_parse_url(moqt_uri)
  if @js.is_nullish(parsed) {
    return Err(InvalidUrl(moqt_uri))
  }
  let url = WebTransportUrl::{
    scheme: ffi_webtransport_url_part(parsed, "protocol"),
    host: ffi_webtransport_url_part(parsed, "host"),
    hostname: ffi_webtransport_url_part(parsed, "hostname"),
    path: ffi_webtransport_url_part(parsed, "pathname"),
    query: ffi_webtransport_url_part(parsed, "search"),
    username: ffi_webtransport_url_part(parsed, "username"),
    password: ffi_webtransport_url_part(parsed, "password"),
    fragment: ffi_webtransport_url_part(parsed, "hash"),
  }
  if url.scheme != "moqt:" && url.scheme != "https:" {
    return Err(UnsupportedScheme(url.scheme))
  }
  if url.hostname == "" {
    return Err(MissingHost(moqt_uri))
  }
  if url.username != "" || url.password != "" {
    return Err(UrlHasCredentials(moqt_uri))
  }
  if url.fragment != "" {
    return Err(UrlHasFragment(moqt_uri))
  }
  // WebTransport accepts only HTTP(S). Preserve the authority, path, and
  // query exactly as the browser parsed them.
  Ok("https://" + url.host + url.path + url.query)
}

///|
/// Parse an absolute URL with the browser parser. Returns null when the input
/// is not a valid URL; URL admission stays in MoonBit.
extern "js" fn ffi_webtransport_parse_url(input : String) -> @js.Any =
  #| input => {
  #|   try { return new URL(input); } catch (_) { return null; }
  #| }

///|
/// Read one string component from a parsed URL object.
extern "js" fn ffi_webtransport_url_part(
  url : @js.Any,
  part : String,
) -> String =
  #| (url, part) => String(url[part])

///|
extern "js" fn ffi_webtransport_new(
  url : String,
  protocol : String,
  certificate_hashes : FixedArray[@arraybuffer.Uint8Array],
) -> @js.Any =
  #| (url, protocol, certificateHashes) => {
  #|   const WebTransport = globalThis["WebTransport"];
  #|   if (typeof WebTransport !== "function") return null;
  #|   return new WebTransport(url, {
  #|     protocols: [protocol],
  #|     serverCertificateHashes: certificateHashes.map(value => ({ algorithm: "sha-256", value })),
  #|   });
  #| }

///|
extern "js" fn ffi_webtransport_close(
  transport : @js.Any,
  close_code : Int64,
  reason : String,
) -> Unit =
  #| (transport, closeCode, reason) => transport.close({ closeCode: Number(closeCode), reason })

///|
extern "js" fn ffi_webtransport_close_code(info : @js.Any) -> Int64 =
  #| (info) => BigInt(info.closeCode)

///|
extern "js" fn ffi_webtransport_stream_error_code(code : @js.Any) -> Int64 =
  #| (code) => BigInt(code)

///|
extern "js" fn ffi_webtransport_settle(
  promise : @js.Any,
) -> @js.Promise[@js.Any] =
  #| (promise) => Promise.resolve(promise).then(
  #|   value => ({ ok: true, value }),
  #|   error => ({ ok: false, error }),
  #| )

///|
pub extend WebTransportError with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend WebTransportError with Eq::{equal, not_equal}

///|
pub extend WebTransportError with Show::{to_string, output}
