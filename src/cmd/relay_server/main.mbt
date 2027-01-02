///|
extern "C" fn exit(status : Int32) -> Unit = "exit"

///|
extern "C" fn flush_stdout() -> Unit = "relay_server_flush_stdout"

///|
fn usage() -> String {
  "usage: relay_server --listen-tls-cert=PATH --listen-tls-key=PATH [--bind=HOST] [--port=PORT]\n" +
  "       relay_server --listen-tls-generate=HOST[,HOST...] [--bind=HOST] [--port=PORT]\n" +
  "  TLS source (exactly one): --listen-tls-cert with --listen-tls-key, or\n" +
  "    --listen-tls-generate (repeatable, comma-separated IP/DNS hosts)\n" +
  "  certificate fingerprint HTTP endpoint: --web-http-listen=HOST:PORT\n" +
  "  relay limits: --max-connections=N --max-tracks=N --max-namespaces=N\n" +
  "    --max-cache-bytes-per-track=N --max-cache-bytes-total=N\n" +
  "    --max-buffered-bytes-per-destination=N --max-buffered-bytes-total=N\n" +
  "    --max-buffered-bytes-per-connection=N\n" +
  "    --max-fetch-response-bytes=N\n" +
  "    --max-link-queued-bytes=N --max-request-wait-ms=N\n" +
  "    --max-pending-subscriptions=N --max-rendezvous-timeout-ms=N\n" +
  "    --max-upstream-fetch-jobs=N --max-filter-ranges=N\n" +
  "    --max-auth-token-cache-size=N\n" +
  "    --goaway-timeout-ms=N --publish-done-retry-ms=N\n" +
  "    --publish-done-retry-max-ms=N\n" +
  "  session/driver limits: --max-session-buffered-bytes=N\n" +
  "    --pending-overflow=backpressure|fail-session\n" +
  "  transport limits: --max-queued-bytes=N --max-queued-events=N\n" +
  "    --max-local-streams=N --max-active-incoming-streams=N\n" +
  "    --max-active-outgoing-streams=N --max-peer-bidi-streams=N\n" +
  "    --max-peer-unidi-streams=N --handshake-timeout-ms=N\n" +
  "    --idle-timeout-ms=N --close-timeout-ms=N"
}

///|
fn parse_non_negative(text : String) -> Int32? {
  let value = @string.parse_int(text) catch { _ => return None }
  if value < 0 {
    None
  } else {
    Some(value)
  }
}

///|
fn parse_u64(text : String) -> UInt64? {
  match parse_non_negative(text) {
    Some(value) => Some(value.to_uint64())
    None => None
  }
}

///|
fn parse_i32(text : String) -> Int32? {
  match parse_non_negative(text) {
    Some(value) => if value > 2147483647 { None } else { Some(value) }
    None => None
  }
}

///|
fn option_value(arg : String, name : String) -> String? {
  let prefix = "--\{name}="
  if arg.has_prefix(prefix) {
    Some(arg[prefix.length():].to_owned())
  } else {
    None
  }
}

///|
fn trim_host(text : String) -> String {
  let bytes = @utf8.encode(text)
  let mut first = 0
  let mut last = bytes.length()
  while first < last {
    let code = bytes[first].to_int()
    if code == 0x20 || code == 0x09 || code == 0x0a || code == 0x0d {
      first += 1
    } else {
      break
    }
  }
  while last > first {
    let code = bytes[last - 1].to_int()
    if code == 0x20 || code == 0x09 || code == 0x0a || code == 0x0d {
      last -= 1
    } else {
      break
    }
  }
  let out : Array[Byte] = []
  for index in first..<last {
    out.push(bytes[index])
  }
  @utf8.decode_lossy(Bytes::from_array(out))
}

///|
fn parse_host_port(text : String) -> (String, String)? {
  if text.is_empty() {
    return None
  }
  if text.has_prefix("[") {
    let parts = text[1:].split("]:").map(fn(part) { part.to_owned() }).collect()
    if parts.length() != 2 ||
      parts[0].is_empty() ||
      parts[1].is_empty() ||
      parts[1].contains("]") {
      return None
    }
    Some((parts[0], parts[1]))
  } else {
    let parts = text.split(":").map(fn(part) { part.to_owned() }).collect()
    if parts.length() != 2 || parts[0].is_empty() || parts[1].is_empty() {
      return None
    }
    Some((parts[0], parts[1]))
  }
}

///|
fn main {
  let args = @env.args()
  if args.length() < 2 {
    eprintln(usage())
    exit(2)
    return
  }
  let mut bind_host = "0.0.0.0"
  let mut port_text = "4443"
  let mut config = @native_relay.RelayServerConfig::default()
  let mut valid = true
  let tls_certs : Array[String] = []
  let tls_keys : Array[String] = []
  let tls_generate_hosts : Array[String] = []
  let mut listen_tls_flag_seen = false
  let mut web_http_listen_text : String? = None
  let mut index = 1
  while index < args.length() {
    let arg = args[index]
    if !arg.has_prefix("--") {
      eprintln(
        "relay_server: positional CERT KEY is not supported; use --listen-tls-cert=PATH --listen-tls-key=PATH or --listen-tls-generate=HOSTS",
      )
      valid = false
    } else if arg.has_prefix("--bind=") {
      bind_host = arg[7:].to_owned()
    } else if arg.has_prefix("--port=") {
      port_text = arg[7:].to_owned()
    } else if option_value(arg, "max-connections") is Some(text) {
      match parse_u64(text) {
        Some(value) =>
          config = {
            ..config,
            relay: { ..config.relay, max_connections: value, },
          }
        None => valid = false
      }
    } else if option_value(arg, "max-tracks") is Some(text) {
      match parse_u64(text) {
        Some(value) =>
          config = { ..config, relay: { ..config.relay, max_tracks: value, }, }
        None => valid = false
      }
    } else if option_value(arg, "max-namespaces") is Some(text) {
      match parse_u64(text) {
        Some(value) =>
          config = {
            ..config,
            relay: { ..config.relay, max_namespaces: value, },
          }
        None => valid = false
      }
    } else if option_value(arg, "max-cache-bytes-per-track") is Some(text) {
      match parse_u64(text) {
        Some(value) =>
          config = {
            ..config,
            relay: { ..config.relay, max_cache_bytes_per_track: value, },
          }
        None => valid = false
      }
    } else if option_value(arg, "max-cache-bytes-total") is Some(text) {
      match parse_u64(text) {
        Some(value) =>
          config = {
            ..config,
            relay: { ..config.relay, max_cache_bytes_total: value, },
          }
        None => valid = false
      }
    } else if option_value(arg, "max-buffered-bytes-per-destination")
      is Some(text) {
      match parse_u64(text) {
        Some(value) =>
          config = {
            ..config,
            relay: {
              ..config.relay,
              max_buffered_bytes_per_destination: value,
            },
          }
        None => valid = false
      }
    } else if option_value(arg, "max-buffered-bytes-total") is Some(text) {
      match parse_u64(text) {
        Some(value) =>
          config = {
            ..config,
            relay: { ..config.relay, max_buffered_bytes_total: value, },
          }
        None => valid = false
      }
    } else if option_value(arg, "max-buffered-bytes-per-connection")
      is Some(text) {
      match parse_u64(text) {
        Some(value) =>
          config = {
            ..config,
            relay: { ..config.relay, max_buffered_bytes_per_connection: value, },
          }
        None => valid = false
      }
    } else if option_value(arg, "max-fetch-response-bytes") is Some(text) {
      match parse_u64(text) {
        Some(value) =>
          config = {
            ..config,
            relay: { ..config.relay, max_fetch_response_bytes: value, },
          }
        None => valid = false
      }
    } else if option_value(arg, "max-session-buffered-bytes") is Some(text) {
      match parse_u64(text) {
        Some(value) =>
          config = {
            ..config,
            relay: {
              ..config.relay,
              session_config: {
                ..config.relay.session_config,
                max_session_buffered_bytes: value,
              },
            },
          }
        None => valid = false
      }
    } else if option_value(arg, "pending-overflow") is Some(text) {
      if text == "backpressure" {
        config = {
          ..config,
          relay: {
            ..config.relay,
            driver_config: {
              ..config.relay.driver_config,
              pending_overflow: Backpressure,
            },
          },
        }
      } else if text == "fail-session" {
        config = {
          ..config,
          relay: {
            ..config.relay,
            driver_config: {
              ..config.relay.driver_config,
              pending_overflow: FailSession,
            },
          },
        }
      } else {
        valid = false
      }
    } else if option_value(arg, "max-link-queued-bytes") is Some(text) {
      match parse_u64(text) {
        Some(value) =>
          config = {
            ..config,
            relay: { ..config.relay, max_link_queued_bytes: value, },
          }
        None => valid = false
      }
    } else if option_value(arg, "max-request-wait-ms") is Some(text) {
      match parse_u64(text) {
        Some(value) =>
          config = {
            ..config,
            relay: { ..config.relay, max_request_wait_ms: value, },
          }
        None => valid = false
      }
    } else if option_value(arg, "max-pending-subscriptions") is Some(text) {
      match parse_u64(text) {
        Some(value) =>
          config = {
            ..config,
            relay: { ..config.relay, max_pending_subscriptions: value, },
          }
        None => valid = false
      }
    } else if option_value(arg, "max-rendezvous-timeout-ms") is Some(text) {
      match parse_u64(text) {
        Some(value) =>
          config = {
            ..config,
            relay: { ..config.relay, max_rendezvous_timeout_ms: value, },
          }
        None => valid = false
      }
    } else if option_value(arg, "max-upstream-fetch-jobs") is Some(text) {
      match parse_u64(text) {
        Some(value) =>
          config = {
            ..config,
            relay: { ..config.relay, max_upstream_fetch_jobs: value, },
          }
        None => valid = false
      }
    } else if option_value(arg, "max-filter-ranges") is Some(text) {
      match parse_u64(text) {
        Some(value) =>
          config = {
            ..config,
            relay: { ..config.relay, max_filter_ranges: value, },
          }
        None => valid = false
      }
    } else if option_value(arg, "max-auth-token-cache-size") is Some(text) {
      match parse_u64(text) {
        Some(value) =>
          config = {
            ..config,
            relay: { ..config.relay, max_auth_token_cache_size: value, },
          }
        None => valid = false
      }
    } else if option_value(arg, "goaway-timeout-ms") is Some(text) {
      match parse_u64(text) {
        Some(value) =>
          config = {
            ..config,
            relay: { ..config.relay, goaway_timeout_ms: value, },
          }
        None => valid = false
      }
    } else if option_value(arg, "publish-done-retry-ms") is Some(text) {
      match parse_u64(text) {
        Some(value) =>
          config = {
            ..config,
            relay: { ..config.relay, publish_done_retry_ms: value, },
          }
        None => valid = false
      }
    } else if option_value(arg, "publish-done-retry-max-ms") is Some(text) {
      match parse_u64(text) {
        Some(value) =>
          config = {
            ..config,
            relay: { ..config.relay, publish_done_retry_max_ms: value, },
          }
        None => valid = false
      }
    } else if option_value(arg, "max-queued-bytes") is Some(text) {
      match parse_i32(text) {
        Some(value) =>
          config = {
            ..config,
            transport: { ..config.transport, max_queued_bytes: value, },
          }
        None => valid = false
      }
    } else if option_value(arg, "max-queued-events") is Some(text) {
      match parse_i32(text) {
        Some(value) =>
          config = {
            ..config,
            transport: { ..config.transport, max_queued_events: value, },
          }
        None => valid = false
      }
    } else if option_value(arg, "max-local-streams") is Some(text) {
      match parse_i32(text) {
        Some(value) =>
          config = {
            ..config,
            transport: { ..config.transport, max_local_streams: value, },
          }
        None => valid = false
      }
    } else if option_value(arg, "max-active-incoming-streams") is Some(text) {
      match parse_i32(text) {
        Some(value) =>
          config = {
            ..config,
            transport: {
              ..config.transport,
              max_active_incoming_streams: value,
            },
          }
        None => valid = false
      }
    } else if option_value(arg, "max-active-outgoing-streams") is Some(text) {
      match parse_i32(text) {
        Some(value) =>
          config = {
            ..config,
            transport: {
              ..config.transport,
              max_active_outgoing_streams: value,
            },
          }
        None => valid = false
      }
    } else if option_value(arg, "max-peer-bidi-streams") is Some(text) {
      match parse_i32(text) {
        Some(value) =>
          config = {
            ..config,
            transport: { ..config.transport, max_peer_bidi_streams: value, },
          }
        None => valid = false
      }
    } else if option_value(arg, "max-peer-unidi-streams") is Some(text) {
      match parse_i32(text) {
        Some(value) =>
          config = {
            ..config,
            transport: { ..config.transport, max_peer_unidi_streams: value, },
          }
        None => valid = false
      }
    } else if option_value(arg, "handshake-timeout-ms") is Some(text) {
      match parse_i32(text) {
        Some(value) =>
          config = {
            ..config,
            transport: { ..config.transport, handshake_timeout_ms: value, },
          }
        None => valid = false
      }
    } else if option_value(arg, "idle-timeout-ms") is Some(text) {
      match parse_i32(text) {
        Some(value) =>
          config = {
            ..config,
            transport: { ..config.transport, idle_timeout_ms: value, },
          }
        None => valid = false
      }
    } else if option_value(arg, "close-timeout-ms") is Some(text) {
      match parse_i32(text) {
        Some(value) =>
          config = {
            ..config,
            transport: { ..config.transport, close_timeout_ms: value, },
          }
        None => valid = false
      }
    } else if option_value(arg, "listen-tls-cert") is Some(text) {
      listen_tls_flag_seen = true
      if text.is_empty() {
        eprintln("relay_server: --listen-tls-cert requires a non-empty path")
        valid = false
      } else {
        tls_certs.push(text)
      }
    } else if option_value(arg, "listen-tls-key") is Some(text) {
      listen_tls_flag_seen = true
      if text.is_empty() {
        eprintln("relay_server: --listen-tls-key requires a non-empty path")
        valid = false
      } else {
        tls_keys.push(text)
      }
    } else if option_value(arg, "listen-tls-generate") is Some(text) {
      listen_tls_flag_seen = true
      for piece in text.split(",") {
        let host = trim_host(piece.to_owned())
        if host.is_empty() {
          valid = false
        } else {
          tls_generate_hosts.push(host)
        }
      }
    } else if option_value(arg, "web-http-listen") is Some(text) {
      web_http_listen_text = Some(text)
    } else {
      valid = false
    }
    index += 1
  }
  let mut tls_source : @native_transport.ServerTls? = None
  if valid {
    if listen_tls_flag_seen {
      if !tls_certs.is_empty() || !tls_keys.is_empty() {
        if tls_certs.length() != 1 || tls_keys.length() != 1 {
          eprintln(
            "relay_server: provide exactly one --listen-tls-cert and one --listen-tls-key",
          )
          valid = false
        } else if !tls_generate_hosts.is_empty() {
          eprintln(
            "relay_server: --listen-tls-generate cannot be combined with --listen-tls-cert/--listen-tls-key",
          )
          valid = false
        } else {
          tls_source = Some(
            @native_transport.ServerTls::files(tls_certs[0], tls_keys[0]),
          )
        }
      } else if !tls_generate_hosts.is_empty() {
        tls_source = Some(
          @native_transport.ServerTls::generate(tls_generate_hosts),
        )
      } else {
        eprintln(
          "relay_server: provide exactly one TLS source (--listen-tls-cert with --listen-tls-key, or --listen-tls-generate)",
        )
        valid = false
      }
    } else {
      eprintln(
        "relay_server: no TLS certificate source; use --listen-tls-cert with --listen-tls-key, or --listen-tls-generate=HOSTS",
      )
      valid = false
    }
  }
  let mut http_listen : (String, Int32)? = None
  if valid {
    match web_http_listen_text {
      Some(text) =>
        match parse_host_port(text) {
          Some((host, http_port_text)) =>
            match parse_i32(http_port_text) {
              Some(value) if value <= 65535 => http_listen = Some((host, value))
              _ => {
                eprintln(
                  "relay_server: invalid --web-http-listen port: \{text}",
                )
                valid = false
              }
            }
          None => {
            eprintln(
              "relay_server: invalid --web-http-listen value: \{text} (expected HOST:PORT or [IPv6]:PORT)",
            )
            valid = false
          }
        }
      None => ()
    }
  }
  if valid {
    match tls_source {
      Some(tls) =>
        tls.validate() catch {
          error => {
            match error {
              TransportError(message) => eprintln(message)
              _ => eprintln(error.to_repr())
            }
            valid = false
          }
        }
      None => ()
    }
  }
  if !valid {
    eprintln(usage())
    exit(2)
    return
  }
  let tls = match tls_source {
    Some(value) => value
    None => {
      eprintln(usage())
      exit(2)
      return
    }
  }
  try {
    let port = @string.parse_int(port_text)
    let clock = fn() { @native_transport.monotonic_now_ms() }
    let server = @native_relay.RelayServer::listen_tls(
      tls,
      bind_host,
      port,
      config~,
      clock~,
    )
    let actual_port = server.port()
    println("Listening on \{bind_host}:\{actual_port}")
    match http_listen {
      Some((http_host, http_port)) => {
        let fingerprint = server.certificate_sha256()
        let http = @native_transport.CertificateHttpServer::listen(
          http_host,
          http_port,
          fingerprint,
          clock~,
        )
        let http_host_text = if http_host.contains(":") {
          "[\{http_host}]"
        } else {
          http_host
        }
        println(
          "Serving certificate SHA-256 at http://\{http_host_text}:\{http.port()}/certificate.sha256",
        )
        flush_stdout()
        while true {
          server.poll(10)
          http.poll()
        }
      }
      None => {
        flush_stdout()
        server.run(on_failures=fn(failures) {
          for failure in failures {
            match failure {
              UnexpectedSessionError(connection_id, error) =>
                eprintln(
                  "relay failure: unexpected session error on connection \{connection_id}: \{error.message()}",
                )
              DriverFailed(connection_id, reason) =>
                eprintln(
                  "relay failure: connection \{connection_id} driver failed\{match reason { Some(value) => ": " + value.message(); None => "" }}",
                )
              DroppedDatagram(publisher, subscriber, error) =>
                eprintln(
                  "relay failure: dropped datagram from connection \{publisher} to \{subscriber}: \{error.message()}",
                )
              @relay_core.RelayFailure::.. => eprintln("relay failure")
            }
          }
        })
      }
    }
  } catch {
    error => {
      match error {
        @native_transport.TransportError(message) => eprintln(message)
        _ => eprintln(error.to_string())
      }
      exit(1)
    }
  }
}
