///|
extern "C" fn exit(status : Int32) -> Unit = "exit"

///|
extern "C" fn flush_stdout() -> Unit = "moq_relay_flush_stdout"

///|
fn usage() -> String {
  "usage: moq_relay CERT KEY [--bind=HOST] [--port=PORT]\n" +
  "  relay limits: --max-connections=N --max-tracks=N --max-namespaces=N\n" +
  "    --max-cache-bytes-per-track=N --max-cache-bytes-total=N\n" +
  "    --max-buffered-bytes-per-destination=N --max-buffered-bytes-total=N\n" +
  "    --max-buffered-bytes-per-connection=N\n" +
  "    --max-fetch-response-bytes=N\n" +
  "    --max-link-queued-bytes=N --max-request-wait-ms=N\n" +
  "    --max-pending-subscriptions=N --max-rendezvous-timeout-ms=N\n" +
  "    --max-upstream-fetch-jobs=N --max-filter-ranges=N\n" +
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
fn main {
  let args = @env.args()
  if args.length() < 3 {
    eprintln(usage())
    exit(2)
    return
  }
  let cert_path = args[1]
  let key_path = args[2]
  let mut bind_host = "0.0.0.0"
  let mut port_text = "4443"
  let mut config = @relay_core.RelayConfig::default()
  let mut valid = true
  let mut index = 3
  while index < args.length() {
    let arg = args[index]
    if arg.has_prefix("--bind=") {
      bind_host = arg[7:].to_owned()
    } else if arg.has_prefix("--port=") {
      port_text = arg[7:].to_owned()
    } else if option_value(arg, "max-connections") is Some(text) {
      match parse_u64(text) {
        Some(value) => config = { ..config, max_connections: value, }
        None => valid = false
      }
    } else if option_value(arg, "max-tracks") is Some(text) {
      match parse_u64(text) {
        Some(value) => config = { ..config, max_tracks: value, }
        None => valid = false
      }
    } else if option_value(arg, "max-namespaces") is Some(text) {
      match parse_u64(text) {
        Some(value) => config = { ..config, max_namespaces: value, }
        None => valid = false
      }
    } else if option_value(arg, "max-cache-bytes-per-track") is Some(text) {
      match parse_u64(text) {
        Some(value) => config = { ..config, max_cache_bytes_per_track: value, }
        None => valid = false
      }
    } else if option_value(arg, "max-cache-bytes-total") is Some(text) {
      match parse_u64(text) {
        Some(value) => config = { ..config, max_cache_bytes_total: value, }
        None => valid = false
      }
    } else if option_value(arg, "max-buffered-bytes-per-destination")
      is Some(text) {
      match parse_u64(text) {
        Some(value) =>
          config = { ..config, max_buffered_bytes_per_destination: value, }
        None => valid = false
      }
    } else if option_value(arg, "max-buffered-bytes-total") is Some(text) {
      match parse_u64(text) {
        Some(value) => config = { ..config, max_buffered_bytes_total: value, }
        None => valid = false
      }
    } else if option_value(arg, "max-buffered-bytes-per-connection")
      is Some(text) {
      match parse_u64(text) {
        Some(value) =>
          config = { ..config, max_buffered_bytes_per_connection: value, }
        None => valid = false
      }
    } else if option_value(arg, "max-fetch-response-bytes") is Some(text) {
      match parse_u64(text) {
        Some(value) => config = { ..config, max_fetch_response_bytes: value, }
        None => valid = false
      }
    } else if option_value(arg, "max-session-buffered-bytes") is Some(text) {
      match parse_u64(text) {
        Some(value) =>
          config = {
            ..config,
            session_config: {
              ..config.session_config,
              max_session_buffered_bytes: value,
            },
          }
        None => valid = false
      }
    } else if option_value(arg, "pending-overflow") is Some(text) {
      if text == "backpressure" {
        config = {
          ..config,
          driver_config: {
            ..config.driver_config,
            pending_overflow: Backpressure,
          },
        }
      } else if text == "fail-session" {
        config = {
          ..config,
          driver_config: {
            ..config.driver_config,
            pending_overflow: FailSession,
          },
        }
      } else {
        valid = false
      }
    } else if option_value(arg, "max-link-queued-bytes") is Some(text) {
      match parse_u64(text) {
        Some(value) => config = { ..config, max_link_queued_bytes: value, }
        None => valid = false
      }
    } else if option_value(arg, "max-request-wait-ms") is Some(text) {
      match parse_u64(text) {
        Some(value) => config = { ..config, max_request_wait_ms: value, }
        None => valid = false
      }
    } else if option_value(arg, "max-pending-subscriptions") is Some(text) {
      match parse_u64(text) {
        Some(value) => config = { ..config, max_pending_subscriptions: value, }
        None => valid = false
      }
    } else if option_value(arg, "max-rendezvous-timeout-ms") is Some(text) {
      match parse_u64(text) {
        Some(value) => config = { ..config, max_rendezvous_timeout_ms: value, }
        None => valid = false
      }
    } else if option_value(arg, "max-upstream-fetch-jobs") is Some(text) {
      match parse_u64(text) {
        Some(value) => config = { ..config, max_upstream_fetch_jobs: value, }
        None => valid = false
      }
    } else if option_value(arg, "max-filter-ranges") is Some(text) {
      match parse_u64(text) {
        Some(value) => config = { ..config, max_filter_ranges: value, }
        None => valid = false
      }
    } else if option_value(arg, "goaway-timeout-ms") is Some(text) {
      match parse_u64(text) {
        Some(value) => config = { ..config, goaway_timeout_ms: value, }
        None => valid = false
      }
    } else if option_value(arg, "publish-done-retry-ms") is Some(text) {
      match parse_u64(text) {
        Some(value) => config = { ..config, publish_done_retry_ms: value, }
        None => valid = false
      }
    } else if option_value(arg, "publish-done-retry-max-ms") is Some(text) {
      match parse_u64(text) {
        Some(value) => config = { ..config, publish_done_retry_max_ms: value, }
        None => valid = false
      }
    } else if option_value(arg, "max-queued-bytes") is Some(text) {
      match parse_i32(text) {
        Some(value) =>
          config = {
            ..config,
            transport_config: {
              ..config.transport_config,
              max_queued_bytes: value,
            },
          }
        None => valid = false
      }
    } else if option_value(arg, "max-queued-events") is Some(text) {
      match parse_i32(text) {
        Some(value) =>
          config = {
            ..config,
            transport_config: {
              ..config.transport_config,
              max_queued_events: value,
            },
          }
        None => valid = false
      }
    } else if option_value(arg, "max-local-streams") is Some(text) {
      match parse_i32(text) {
        Some(value) =>
          config = {
            ..config,
            transport_config: {
              ..config.transport_config,
              max_local_streams: value,
            },
          }
        None => valid = false
      }
    } else if option_value(arg, "max-active-incoming-streams") is Some(text) {
      match parse_i32(text) {
        Some(value) =>
          config = {
            ..config,
            transport_config: {
              ..config.transport_config,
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
            transport_config: {
              ..config.transport_config,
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
            transport_config: {
              ..config.transport_config,
              max_peer_bidi_streams: value,
            },
          }
        None => valid = false
      }
    } else if option_value(arg, "max-peer-unidi-streams") is Some(text) {
      match parse_i32(text) {
        Some(value) =>
          config = {
            ..config,
            transport_config: {
              ..config.transport_config,
              max_peer_unidi_streams: value,
            },
          }
        None => valid = false
      }
    } else if option_value(arg, "handshake-timeout-ms") is Some(text) {
      match parse_i32(text) {
        Some(value) =>
          config = {
            ..config,
            transport_config: {
              ..config.transport_config,
              handshake_timeout_ms: value,
            },
          }
        None => valid = false
      }
    } else if option_value(arg, "idle-timeout-ms") is Some(text) {
      match parse_i32(text) {
        Some(value) =>
          config = {
            ..config,
            transport_config: {
              ..config.transport_config,
              idle_timeout_ms: value,
            },
          }
        None => valid = false
      }
    } else if option_value(arg, "close-timeout-ms") is Some(text) {
      match parse_i32(text) {
        Some(value) =>
          config = {
            ..config,
            transport_config: {
              ..config.transport_config,
              close_timeout_ms: value,
            },
          }
        None => valid = false
      }
    } else {
      valid = false
    }
    index += 1
  }
  if !valid {
    eprintln(usage())
    exit(2)
    return
  }
  try {
    let port = @string.parse_int(port_text)
    let server = @relay.RelayServer::listen(
      cert_path,
      key_path,
      bind_host,
      port,
      config~,
    )
    let actual_port = server.port()
    println("Listening on \{bind_host}:\{actual_port}")
    flush_stdout()
    server.run()
  } catch {
    error => {
      match error {
        @transport.TransportError(message) => eprintln(message)
        _ => eprintln(error.to_string())
      }
      exit(1)
    }
  }
}
