///|
extern "C" fn exit(status : Int32) -> Unit = "exit"

///|
fn probe_usage() -> String {
  "usage: track_probe publish HOST PORT PATH NAMESPACE TRACK GROUPS OBJECTS_PER_GROUP [--datagrams] [TLS] [--object-bytes=BYTES] [--hold-open] [--wait-for-start] [--no-wait-forward] [--wait-for-fetch] [--fetch-after-groups=N] [--fetch-wait-ms=N]\n       track_probe subscribe HOST PORT PATH NAMESPACE TRACK GROUPS OBJECTS_PER_GROUP [--datagrams] [TLS] [--object-bytes=BYTES]\n       track_probe lifecycle HOST PORT PATH [TLS]\n       track_probe namespace HOST PORT PATH [TLS]\n       track_probe datagram-smoke HOST PORT PATH [TLS]\n       track_probe fetch HOST PORT PATH NAMESPACE TRACK START_GROUP START_OBJECT END_GROUP END_OBJECT OBJECTS_PER_GROUP [TLS]\n       track_probe late-join HOST PORT PATH NAMESPACE TRACK [TLS]\n       [TLS]: [--tls-disable-verify] | [--tls-root=PATH]... [--tls-system-roots=true|false (requires --tls-root)] | [--tls-fingerprint=HEX]..."
}

///|
fn main {
  let args = @env.args()
  if @interop_runner.interop_client_mode(args) {
    @interop_runner.run_interop_client(args)
    return
  }
  guard args.length() >= 2 else {
    eprintln(probe_usage())
    exit(2)
    return
  }
  let trust_options = @interop_runner.TrustOptions::new()
  let mut tls_arg_count = 0
  let mut datagrams = false
  let mut hold_open = false
  let mut wait_for_start = false
  let mut no_wait_forward = false
  let mut wait_for_fetch = false
  let mut object_bytes_text : String? = None
  let mut fetch_after_groups_text : String? = None
  let mut fetch_wait_ms_text : String? = None
  for arg in args {
    if arg == "--tls-disable-verify" {
      trust_options.set_disable_verify()
      tls_arg_count += 1
    } else {
      let is_trust_option = trust_options.parse_arg(arg) catch {
        error => {
          match error {
            TransportError(message) => eprintln(message)
            _ => eprintln(error.to_repr())
          }
          exit(2)
          return
        }
      }
      if is_trust_option {
        tls_arg_count += 1
      } else if arg == "--datagrams" {
        datagrams = true
      } else if arg == "--hold-open" {
        hold_open = true
      } else if arg == "--wait-for-start" {
        wait_for_start = true
      } else if arg == "--no-wait-forward" {
        no_wait_forward = true
      } else if arg == "--wait-for-fetch" {
        wait_for_fetch = true
      } else if arg.has_prefix("--object-bytes=") {
        object_bytes_text = Some(arg[15:].to_owned())
      } else if arg.has_prefix("--fetch-after-groups=") {
        fetch_after_groups_text = Some(arg[21:].to_owned())
      } else if arg.has_prefix("--fetch-wait-ms=") {
        fetch_wait_ms_text = Some(arg[16:].to_owned())
      }
    }
  }
  let expected_args = match args[1] {
    "publish" =>
      9 +
      tls_arg_count +
      (if datagrams { 1 } else { 0 }) +
      (if hold_open { 1 } else { 0 }) +
      (if wait_for_start { 1 } else { 0 }) +
      (if no_wait_forward { 1 } else { 0 }) +
      (if wait_for_fetch { 1 } else { 0 }) +
      (if object_bytes_text is Some(_) { 1 } else { 0 }) +
      (if fetch_after_groups_text is Some(_) { 1 } else { 0 }) +
      (if fetch_wait_ms_text is Some(_) { 1 } else { 0 })
    "subscribe" =>
      9 +
      tls_arg_count +
      (if datagrams { 1 } else { 0 }) +
      (if object_bytes_text is Some(_) { 1 } else { 0 })
    "lifecycle" => 5 + tls_arg_count
    "namespace" => 5 + tls_arg_count
    "datagram-smoke" => 5 + tls_arg_count
    "fetch" => 12 + tls_arg_count
    "late-join" => 7 + tls_arg_count
    _ => 0
  }
  guard args.length() == expected_args else {
    eprintln(probe_usage())
    exit(2)
    return
  }
  let trust = trust_options.resolve() catch {
    error => {
      match error {
        TransportError(message) => eprintln(message)
        _ => eprintln(error.to_repr())
      }
      exit(2)
      return
    }
  }
  try {
    let port = @string.parse_int(args[3])
    guard args[4].is_empty() ||
      args[4].has_prefix("/") ||
      args[4].has_prefix("?") else {
      fail("PATH must be empty or start with / or ?")
    }
    let object_bytes = match object_bytes_text {
      Some(text) => @string.parse_int(text)
      None => 0
    }
    guard object_bytes >= 0 else { fail("--object-bytes must not be negative") }
    let fetch_after_groups = match fetch_after_groups_text {
      Some(text) => @string.parse_int(text)
      None => 0
    }
    guard fetch_after_groups >= 0 else {
      fail("--fetch-after-groups must not be negative")
    }
    let fetch_wait_ms = match fetch_wait_ms_text {
      Some(text) => @string.parse_int(text)
      None => 10000
    }
    guard fetch_wait_ms >= 0 else {
      fail("--fetch-wait-ms must not be negative")
    }
    match args[1] {
      "lifecycle" => run_lifecycle(args[2], port, args[4], trust)
      "namespace" => run_namespace(args[2], port, args[4], trust)
      "datagram-smoke" => run_datagram_smoke(args[2], port, args[4], trust)
      "late-join" =>
        run_late_join(args[2], port, args[4], args[5], args[6], trust)
      "fetch" =>
        run_fetch(
          args[2],
          port,
          args[4],
          args[5],
          args[6],
          @string.parse_int(args[7]).to_uint64(),
          @string.parse_int(args[8]).to_uint64(),
          @string.parse_int(args[9]).to_uint64(),
          @string.parse_int(args[10]).to_uint64(),
          @string.parse_int(args[11]),
          trust,
        )
      "publish" => {
        let group_count = @string.parse_int(args[7])
        let objects_per_group = @string.parse_int(args[8])
        guard group_count > 0 && objects_per_group > 0 else {
          fail("GROUPS and OBJECTS_PER_GROUP must be positive")
        }
        run_publisher(
          args[2],
          port,
          args[4],
          args[5],
          args[6],
          group_count,
          objects_per_group,
          object_bytes,
          datagrams,
          trust,
          hold_open,
          wait_for_start,
          no_wait_forward,
          wait_for_fetch,
          fetch_after_groups,
          fetch_wait_ms.to_uint64(),
        )
      }
      "subscribe" => {
        let group_count = @string.parse_int(args[7])
        let objects_per_group = @string.parse_int(args[8])
        guard group_count > 0 && objects_per_group > 0 else {
          fail("GROUPS and OBJECTS_PER_GROUP must be positive")
        }
        run_subscriber(
          args[2],
          port,
          args[4],
          args[5],
          args[6],
          group_count,
          objects_per_group,
          object_bytes,
          datagrams,
          trust,
        )
      }
      _ => {
        eprintln(probe_usage())
        exit(2)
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
