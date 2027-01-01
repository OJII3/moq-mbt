///|
extern "C" fn exit(status : Int32) -> Unit = "exit"

///|
let interop_test_cases : Array[String] = [
  "setup-only", "announce-only", "publish-namespace-done", "subscribe-namespace-lifecycle",
  "publish-namespace-multi-publisher-retention", "subscribe-error", "rendezvous-timeout",
  "announce-subscribe", "subscribe-before-announce", "data-subgroup-basic", "publish-track-only",
  "publish-track-subscribe", "moq-test-subgroup-per-group-eog", "moq-test-subgroup-per-group-no-eog",
  "moq-test-subgroup-per-group-nonzero-start", "moq-test-subgroup-per-object", "moq-test-subgroup-per-object-sparse-ids",
  "moq-test-two-subgroups-eog", "moq-test-two-subgroups-no-eog", "moq-test-datagram",
  "moq-test-datagram-nonzero-start", "moq-test-datagram-sparse-ids", "moq-test-datagram-eog",
  "moq-test-extensions", "moq-test-extensions-integer-only", "moq-test-extensions-variable-only",
  "moq-test-object-fragmentation", "moq-test-object-large-id", "moq-test-increments",
  "moq-test-forward-zero", "publish-namespace-done-track", "subscribe-cancel-live",
  "fetch", "fetch-descending", "fetch-error-recovery", "join", "namespace-discovery",
]

///|
priv struct InteropEndpoint {
  host : String
  port : Int32
  path : String
  webtransport : Bool
}

///|
priv struct InteropOptions {
  relay_url : String?
  test_case : String?
  trust : @native_transport.Trust
  verbose : Bool
  list : Bool
  help : Bool
}

///|
priv struct InteropSession {
  role : String
  initial_dcid : String?
  alpn : String?
  transport : String
  moqt_version : String
  webtransport_protocol : String?
}

///|
priv struct InteropContext {
  endpoint : InteropEndpoint
  trust : @native_transport.Trust
  verbose : Bool
  sessions : Array[InteropSession]
}

///|
fn InteropContext::new(
  endpoint : InteropEndpoint,
  trust : @native_transport.Trust,
  verbose : Bool,
) -> InteropContext {
  { endpoint, trust, verbose, sessions: [], }
}

///|
fn InteropContext::connect(
  self : InteropContext,
  role : String,
) -> LifecyclePeer raise {
  if self.verbose {
    eprintln(
      "connecting \{role} to \{self.endpoint.host}:\{self.endpoint.port}",
    )
  }
  let peer = interop_peer(self.endpoint, self.trust)
  let dcid : String? = try {
    match peer.client.initial_destination_connection_id() {
      Some(value) => Some(@primitives.hex_encode(value))
      None => None
    }
  } catch {
    _ => None
  }
  let alpn : String? = try {
    match peer.client.negotiated_alpn() {
      Some(bytes) => interop_optional_value(@utf8.decode_lossy(bytes))
      None => None
    }
  } catch {
    _ => None
  }
  let webtransport_protocol = peer.client.negotiated_protocol()
  let transport = if self.endpoint.webtransport {
    "webtransport-h3"
  } else {
    "quic"
  }
  let moqt_version = match webtransport_protocol {
    Some(protocol) => protocol
    None =>
      match alpn {
        Some(value) =>
          match @protocol.version_from_alpn(value) {
            Some(version) => @protocol.alpn_for(version)
            None => @protocol.alpn_for(Draft22)
          }
        None => @protocol.alpn_for(Draft22)
      }
  }
  if self.verbose {
    let alpn_text = match alpn {
      Some(value) => value
      None => "unavailable"
    }
    eprintln(
      "\{role}: connected (transport \{transport}, ALPN \{alpn_text}, MoQT \{moqt_version})",
    )
  }
  self.sessions.push({
    role,
    initial_dcid: dcid,
    alpn,
    transport,
    moqt_version,
    webtransport_protocol,
  })
  peer
}

///|
fn interop_optional_value(value : String) -> String? {
  if value.is_empty() {
    None
  } else {
    Some(value)
  }
}

///|
fn interop_env_nonempty(name : String) -> String? {
  match @env.get_env_var(name) {
    Some(value) => interop_optional_value(value)
    None => None
  }
}

///|
fn interop_env_truthy(name : String) -> Bool {
  match interop_env_nonempty(name) {
    Some(value) => {
      let lower = value.to_lower()
      lower == "1" || lower == "true" || lower == "yes"
    }
    None => false
  }
}

///|
#warnings("-missing_doc")
pub fn interop_client_mode(args : Array[String]) -> Bool {
  if args.length() > 1 {
    match args[1] {
      "--list"
      | "-l"
      | "-r"
      | "--relay"
      | "-t"
      | "--test"
      | "--tls-disable-verify"
      | "-v"
      | "--verbose"
      | "--help"
      | "-h" => return true
      _ => ()
    }
    if args[1].has_prefix("--relay=") ||
      args[1].has_prefix("--test=") ||
      args[1].has_prefix("--tls-root=") ||
      args[1].has_prefix("--tls-fingerprint=") ||
      args[1].has_prefix("--tls-system-roots=") {
      return true
    }
  }
  args.length() == 1 &&
  (
    interop_env_nonempty("RELAY_URL") is Some(_) ||
    interop_env_nonempty("TESTCASE") is Some(_)
  )
}

///|
fn parse_interop_options(
  args : Array[String],
) -> InteropOptions raise @native_transport.TransportError {
  let mut relay_url = interop_env_nonempty("RELAY_URL")
  let mut test_case = interop_env_nonempty("TESTCASE")
  let trust_options = TrustOptions::from_env()
  let mut verbose = interop_env_truthy("VERBOSE")
  let mut list = false
  let mut help = false
  let mut index = 1
  while index < args.length() {
    let arg = args[index]
    match arg {
      "--list" | "-l" => list = true
      "--tls-disable-verify" => trust_options.set_disable_verify()
      "--verbose" | "-v" => verbose = true
      "--help" | "-h" => help = true
      "-r" | "--relay" => {
        index += 1
        if index >= args.length() {
          raise TransportError("missing value for \{arg}")
        }
        relay_url = interop_optional_value(args[index])
      }
      "-t" | "--test" => {
        index += 1
        if index >= args.length() {
          raise TransportError("missing value for \{arg}")
        }
        test_case = interop_optional_value(args[index])
      }
      _ if arg.has_prefix("--relay=") =>
        relay_url = interop_optional_value(arg[8:].to_owned())
      _ if arg.has_prefix("--test=") =>
        test_case = interop_optional_value(arg[7:].to_owned())
      _ =>
        if !trust_options.parse_arg(arg) {
          raise TransportError("unknown option: \{arg}")
        }
    }
    index += 1
  }
  let trust = trust_options.resolve()
  { relay_url, test_case, trust, verbose, list, help, }
}

///|
fn interop_string_slice(text : String, start : Int32, end : Int32) -> String {
  let bytes = @utf8.encode(text)
  let out : Array[Byte] = []
  let mut index = if start < 0 { 0 } else { start }
  let limit = if end < bytes.length() { end } else { bytes.length() }
  while index < limit {
    out.push(bytes[index])
    index += 1
  }
  @utf8.decode_lossy(Bytes::from_array(out))
}

///|
fn parse_interop_port(text : String) -> Int32 raise {
  guard !text.is_empty() else { fail("relay URL is missing its port") }
  let value = @string.parse_int(text) catch {
    _ => fail("relay URL has an invalid port")
  }
  guard value > 0 && value <= 65535 else {
    fail("relay URL has an invalid host or port")
  }
  value
}

///|
fn parse_interop_authority(authority : String) -> (String, Int32) raise {
  guard !authority.is_empty() else { fail("relay URL is missing its host") }
  let mut host = ""
  let mut port = 443
  if authority.has_prefix("[") {
    let ipv6_parts = authority[1:]
      .split("]:")
      .map(fn(part) { part.to_owned() })
      .collect()
    if ipv6_parts.length() == 1 {
      guard authority.has_suffix("]") else {
        fail("IPv6 relay URLs must enclose the host in brackets")
      }
      host = interop_string_slice(authority, 1, authority.length() - 1)
    } else if ipv6_parts.length() == 2 && !ipv6_parts[0].is_empty() {
      host = ipv6_parts[0]
      port = parse_interop_port(ipv6_parts[1])
    } else {
      fail("IPv6 relay URLs must enclose the host in brackets")
    }
  } else {
    let host_parts = authority
      .split(":")
      .map(fn(part) { part.to_owned() })
      .collect()
    guard host_parts.length() <= 2 else {
      fail("IPv6 relay URLs must enclose the host in brackets")
    }
    host = host_parts[0]
    if host_parts.length() == 2 {
      port = parse_interop_port(host_parts[1])
    }
  }
  guard !host.is_empty() else { fail("relay URL is missing its host") }
  (host, port)
}

///|
fn interop_scheme_separator(url : String) -> Int32 {
  let bytes = @utf8.encode(url)
  let mut index = 0
  while index + 2 < bytes.length() {
    if bytes[index].to_int() == 0x3a &&
      bytes[index + 1].to_int() == 0x2f &&
      bytes[index + 2].to_int() == 0x2f {
      return index
    }
    index += 1
  }
  -1
}

///|
fn interop_first_path_delimiter(text : String) -> Int32 {
  let bytes = @utf8.encode(text)
  let mut index = 0
  while index < bytes.length() {
    let code = bytes[index].to_int()
    if code == 0x2f || code == 0x3f || code == 0x23 {
      return index
    }
    index += 1
  }
  -1
}

///|
fn parse_interop_endpoint(url : String) -> InteropEndpoint raise {
  let separator = interop_scheme_separator(url)
  guard separator > 0 else {
    fail("the native interop client requires a moqt:// or https:// relay URL")
  }
  let scheme = interop_string_slice(url, 0, separator).to_lower()
  let webtransport = if scheme == "moqt" {
    false
  } else if scheme == "https" {
    true
  } else {
    fail("the native interop client requires a moqt:// or https:// relay URL")
  }
  let rest = interop_string_slice(url, separator + 3, url.length())
  let split_index = interop_first_path_delimiter(rest)
  let authority = if split_index < 0 {
    rest
  } else {
    interop_string_slice(rest, 0, split_index)
  }
  if authority.contains("@") {
    fail("relay URLs must not include userinfo")
  }
  let raw_path = if split_index < 0 {
    ""
  } else {
    rest[split_index:].to_owned()
  }
  if raw_path.contains("#") {
    fail("relay URLs must not include a fragment")
  }
  let (host, port) = parse_interop_authority(authority)
  let path = if raw_path.is_empty() {
    if webtransport {
      "/"
    } else {
      ""
    }
  } else if raw_path.has_prefix("?") {
    "/" + raw_path
  } else {
    raw_path
  }
  { host, port, path, webtransport, }
}

///|
fn interop_peer(
  endpoint : InteropEndpoint,
  trust : @native_transport.Trust,
) -> LifecyclePeer raise {
  let (client, driver) = setup_client(
    endpoint.host,
    endpoint.port,
    endpoint.path,
    trust,
    timeout_ms=2000UL,
    webtransport=endpoint.webtransport,
  )
  let operations = driver.operations()
  { client, operations, driver, closed_streams: {}, }
}

///|
fn run_interop_test(test_case : String, context : InteropContext) -> Unit raise {
  match test_case {
    "setup-only" => interop_setup_only(context)
    "announce-only" => interop_announce_only(context)
    "publish-namespace-done" => interop_publish_namespace_done(context)
    "subscribe-namespace-lifecycle" =>
      interop_subscribe_namespace_lifecycle(context)
    "publish-namespace-multi-publisher-retention" =>
      interop_publish_namespace_multi_publisher_retention(context)
    "subscribe-error" => interop_subscribe_error(context)
    "rendezvous-timeout" => interop_rendezvous_timeout(context)
    "announce-subscribe" => interop_announce_subscribe(context)
    "subscribe-before-announce" => interop_subscribe_before_announce(context)
    "data-subgroup-basic" => interop_data_subgroup_basic(context)
    "publish-track-only" => interop_publish_track_only(context)
    "publish-track-subscribe" => interop_publish_track_subscribe(context)
    "moq-test-subgroup-per-group-eog"
    | "moq-test-subgroup-per-group-no-eog"
    | "moq-test-subgroup-per-group-nonzero-start"
    | "moq-test-subgroup-per-object"
    | "moq-test-subgroup-per-object-sparse-ids"
    | "moq-test-two-subgroups-eog"
    | "moq-test-two-subgroups-no-eog"
    | "moq-test-datagram"
    | "moq-test-datagram-nonzero-start"
    | "moq-test-datagram-sparse-ids"
    | "moq-test-datagram-eog"
    | "moq-test-extensions"
    | "moq-test-extensions-integer-only"
    | "moq-test-extensions-variable-only"
    | "moq-test-object-fragmentation"
    | "moq-test-object-large-id"
    | "moq-test-increments"
    | "moq-test-forward-zero" => interop_run_moq_test_case(context, test_case)
    "publish-namespace-done-track" =>
      interop_publish_namespace_done_track(context)
    "subscribe-cancel-live" => interop_subscribe_cancel_live(context)
    "fetch" | "fetch-descending" | "fetch-error-recovery" | "join" =>
      interop_run_history_scenario(context, test_case)
    "namespace-discovery" => interop_namespace_discovery(context)
    _ => fail("unsupported test case")
  }
}

///|
fn interop_yaml_quote(value : String) -> String {
  let escaped : Array[Byte] = [b'"']
  for byte in @utf8.encode(value) {
    let code = byte.to_int()
    if code == 0x22 {
      escaped.push(b'\\')
      escaped.push(b'"')
    } else if code == 0x5c {
      escaped.push(b'\\')
      escaped.push(b'\\')
    } else if code == 0x0a {
      escaped.push(b'\\')
      escaped.push(b'n')
    } else if code == 0x0d {
      escaped.push(b'\\')
      escaped.push(b'r')
    } else if code == 0x09 {
      escaped.push(b'\\')
      escaped.push(b't')
    } else if code < 0x20 {
      escaped.push(b' ')
    } else {
      escaped.push(byte)
    }
  }
  escaped.push(b'"')
  @utf8.decode_lossy(Bytes::from_array(escaped))
}

///|
fn interop_test_spec_revision(test_case : String) -> Int32? {
  match test_case {
    "subscribe-namespace-lifecycle"
    | "publish-namespace-multi-publisher-retention" => Some(1)
    "data-subgroup-basic" => Some(2)
    _ => None
  }
}

///|
fn print_interop_tap_point(
  index : Int32,
  test_case : String,
  passed : Bool,
  skipped : Bool,
  duration_ms : UInt64,
  sessions : Array[InteropSession],
  message : String,
) -> Unit {
  let status = if passed { "ok" } else { "not ok" }
  if skipped {
    println("\{status} \{index} - \{test_case} # SKIP unsupported")
    return
  }
  println("\{status} \{index} - \{test_case}")
  println("  ---")
  println("  duration_ms: \{duration_ms}")
  println(
    "  implementation_version: \{interop_yaml_quote(@protocol.implementation_version)}",
  )
  match interop_test_spec_revision(test_case) {
    Some(revision) => println("  test_spec_revision: \{revision}")
    None => ()
  }
  if !sessions.is_empty() {
    println("  sessions:")
    for session in sessions {
      println("    \{session.role}:")
      println("      moqt_version: \"\{session.moqt_version}\"")
      println("      transport: \"\{session.transport}\"")
      match session.alpn {
        Some(value) => println("      alpn: \{interop_yaml_quote(value)}")
        None => ()
      }
      match session.webtransport_protocol {
        Some(value) => println("      webtransport_protocol: \"\{value}\"")
        None => ()
      }
      match session.initial_dcid {
        Some(value) =>
          println("      quic_initial_destination_connection_id: \"\{value}\"")
        None => ()
      }
    }
  }
  if !passed && !message.is_empty() {
    println("  message: \{interop_yaml_quote(message)}")
  }
  println("  ...")
}

///|
#warnings("-missing_doc")
pub fn run_interop_client(args : Array[String]) -> Unit {
  let options = parse_interop_options(args) catch {
    error => {
      match error {
        TransportError(message) => eprintln(message)
        _ => eprintln(error.to_repr())
      }
      exit(2)
      return
    }
  }
  if options.help {
    println(
      "usage: track_probe [--relay URL] [--test NAME] [--tls-root=PATH]... [--tls-fingerprint=HEX]... [--tls-system-roots=true|false (requires --tls-root)] [--tls-disable-verify] [--verbose] [--list]",
    )
    return
  }
  if options.list {
    for test_case in interop_test_cases {
      println(test_case)
    }
    return
  }
  let relay_url = match options.relay_url {
    Some(url) => url
    None => {
      eprintln("RELAY_URL or --relay is required")
      exit(1)
      return
    }
  }
  let endpoint = parse_interop_endpoint(relay_url) catch {
    error => {
      eprintln(error.to_string())
      exit(1)
      return
    }
  }
  let test_cases = match options.test_case {
    Some(test_case) => [test_case]
    None => interop_test_cases
  }
  println("TAP version 14")
  println(
    "# \{@protocol.implementation_name(@protocol.native_probe_product_name)} Draft 22 native client",
  )
  println("# Relay: \{relay_url}")
  if endpoint.webtransport {
    println("# Offered: h3")
    println("# WebTransport protocol: \{@protocol.alpn_for(Draft22)}")
  } else {
    println("# Offered: \{@protocol.alpn_for(Draft22)}")
  }
  println("1..\{test_cases.length()}")
  let mut failures = 0
  let mut unsupported = false
  for (index, test_case) in test_cases.iter2() {
    if !interop_test_cases.contains(test_case) {
      print_interop_tap_point(index + 1, test_case, true, true, 0UL, [], "")
      unsupported = true
    } else {
      let context = InteropContext::new(
        endpoint,
        options.trust,
        options.verbose,
      )
      let started = @env.now()
      let mut message = ""
      let passed = try {
        run_interop_test(test_case, context)
        true
      } catch {
        error => {
          message = error.to_string()
          eprintln("\{test_case}: \{message}")
          false
        }
      }
      let duration_ms = @env.now() - started
      print_interop_tap_point(
        index + 1,
        test_case,
        passed,
        false,
        duration_ms,
        context.sessions,
        message,
      )
      if !passed {
        failures += 1
      }
    }
  }
  if failures > 0 {
    exit(1)
  }
  if unsupported {
    exit(127)
  }
}
