///|
extern "C" fn exit(status : Int32) -> Unit = "exit"

///|
fn probe(
  host : String,
  port : Int32,
  path : String,
  trust : @native_transport.Trust,
) -> Unit raise {
  let authority = if host.contains(":") {
    "[\{host}]:\{port}"
  } else {
    "\{host}:\{port}"
  }
  let client = @native_transport.Connection::connect_with_trust(
    host,
    port,
    trust~,
  )
  let mut close_code = 0L
  defer client.close(error_code=close_code)
  let connect_deadline = @env.now() + 10000
  let mut connected = false
  while !connected {
    if @env.now() >= connect_deadline {
      fail("timed out waiting for the QUIC handshake")
    }
    match client.next_event(100) {
      Connected => connected = true
      PeerClosed(code) => fail("peer closed while connecting (code \{code})")
      TransportClosed(status) =>
        fail("QUIC failed while connecting (status \{status})")
      TransportFailed(error) =>
        fail("transport failed while connecting: \{error.message()}")
      AllocationFailed => fail("transport allocation failed")
      Timeout => ()
      _ => ()
    }
  }
  let negotiated : Bytes? = client.negotiated_alpn() catch {
    error => fail("could not read the negotiated ALPN: \{(error.to_repr())}")
  }
  let version = match negotiated {
    Some(alpn) =>
      match @protocol.version_from_alpn_bytes(alpn) {
        Some(value) => value
        None => fail("unsupported MoQT ALPN: \{@utf8.decode_lossy(alpn)}")
      }
    None => fail("transport did not report a negotiated ALPN")
  }
  let handshake = match
    @session.ClientHandshake::new(version, {
      options: [
        { kind: @protocol.setup_option_path, value: Data(@utf8.encode(path)), },
        {
          kind: @protocol.setup_option_authority,
          value: Data(@utf8.encode(authority)),
        },
        {
          kind: @protocol.setup_option_moqt_implementation,
          value: Data(
            @protocol.implementation_name_bytes(
              @protocol.native_probe_product_name,
            ),
          ),
        },
      ],
    }) {
    Ok(handshake) => handshake
    Err(error) => fail("failed to create client handshake: \{error.to_repr()}")
  }
  let mut outbound_stream : @session.StreamId? = None
  let mut setup_received = false
  let mut setup_acknowledged = false
  let deadline = @env.now() + 10000
  println(
    "QUIC connected: ALPN \{@protocol.alpn_for(version)}, DATAGRAM negotiated",
  )
  let stream = client.open_uni()
  outbound_stream = Some(StreamId(stream))
  client.send(stream, handshake.outbound_setup())
  while @env.now() < deadline {
    match client.next_event(100) {
      Connected => ()
      StreamStarted(_, _)
      | StreamDataCommitted(_)
      | Datagram(_)
      | DatagramSendCapabilityChanged(_) => ()
      DatagramSendStateChanged(_, _) => ()
      StreamData(stream, bytes) if !setup_received =>
        match handshake.receive(stream, bytes) {
          Ok(Pending) => ()
          Ok(Ready(setup, trailing)) => {
            println(
              "MoQT Draft 22 SETUP received (\{setup.options.length()} options)",
            )
            if !trailing.is_empty() {
              println("\{trailing.length()} bytes follow SETUP")
            }
            setup_received = true
          }
          Err(error) => {
            close_code = error.close_code().reinterpret_as_int64()
            fail("invalid peer SETUP: \{error.to_repr()}")
          }
          Ok(@session.HandshakeProgress::..) => ()
        }
      StreamData(_, _) => ()
      SendCompleted(stream, canceled) =>
        if outbound_stream == Some(stream) {
          if canceled {
            fail("client SETUP send was canceled")
          }
          setup_acknowledged = true
        }
      StreamFinished(_)
      | StreamClosed(_)
      | StreamDropped(_, _)
      | StreamReset(_, _)
      | SendStopped(_, _) => {
        close_code = handshake
          .control_closed()
          .close_code()
          .reinterpret_as_int64()
        fail("peer control stream ended")
      }
      PeerClosed(code) =>
        fail("peer closed before SETUP (application code \{code})")
      LocalClosed(code) =>
        fail(
          "connection closed locally before SETUP (application code \{code})",
        )
      TransportClosed(status) =>
        fail("QUIC failed before SETUP (MsQuic status \{status})")
      AllocationFailed => fail("transport allocation failed")
      TransportFailed(error) => fail("transport failed: \{error.message()}")
      ShutdownComplete => fail("connection shut down before SETUP")
      Timeout => ()
      @native_transport.Event::.. => fail("unsupported transport event")
    }
    if setup_received && setup_acknowledged {
      println("Client SETUP acknowledged")
      return
    }
  }
  fail("timed out waiting for peer SETUP")
}

///|
fn parse_trust_bool(
  text : String,
) -> Bool raise @native_transport.TransportError {
  let lower = text.to_lower()
  if lower == "1" || lower == "true" || lower == "yes" || lower == "on" {
    true
  } else if lower == "0" || lower == "false" || lower == "no" || lower == "off" {
    false
  } else {
    raise TransportError(
      "invalid --tls-system-roots value: \{text} (expected true or false)",
    )
  }
}

///|
fn resolve_trust(
  disable_verify : Bool,
  roots : Array[String],
  fingerprints : Array[String],
  system_roots : Bool?,
) -> @native_transport.Trust raise @native_transport.TransportError {
  if system_roots is Some(_) && roots.is_empty() {
    raise TransportError("--tls-system-roots requires at least one --tls-root")
  }
  if disable_verify {
    if !roots.is_empty() || !fingerprints.is_empty() || system_roots is Some(_) {
      raise TransportError(
        "--tls-disable-verify cannot be combined with --tls-root, --tls-fingerprint, or --tls-system-roots",
      )
    }
    return Insecure
  }
  if !fingerprints.is_empty() {
    if !roots.is_empty() {
      raise TransportError(
        "--tls-fingerprint cannot be combined with --tls-root",
      )
    }
    return @native_transport.Trust::fingerprints_from_hex(fingerprints)
  }
  if roots.is_empty() {
    return System
  }
  let trust = @native_transport.Trust::roots(
    roots,
    system=system_roots == Some(true),
  )
  trust.validate()
  trust
}

///|
fn main {
  let args = @env.args()
  if args.length() < 4 {
    eprintln(
      "usage: setup_probe HOST PORT PATH [--tls-disable-verify] [--tls-root=PATH]... [--tls-fingerprint=HEX]... [--tls-system-roots=true|false (requires --tls-root)]",
    )
    exit(2)
    return
  }
  let port = @string.parse_int(args[2]) catch {
    _ => {
      eprintln("invalid PORT: \{args[2]}")
      exit(2)
      return
    }
  }
  if !(args[3].is_empty() || args[3].has_prefix("/") || args[3].has_prefix("?")) {
    eprintln("PATH must be empty or start with / or ?")
    exit(2)
    return
  }
  let trust = try {
    let mut disable_verify = false
    let roots : Array[String] = []
    let fingerprints : Array[String] = []
    let mut system_roots : Bool? = None
    for index in 4..<args.length() {
      let arg = args[index]
      if arg == "--tls-disable-verify" {
        disable_verify = true
      } else if arg.has_prefix("--tls-root=") {
        roots.push(arg[11:].to_owned())
      } else if arg.has_prefix("--tls-fingerprint=") {
        fingerprints.push(arg[18:].to_owned())
      } else if arg.has_prefix("--tls-system-roots=") {
        system_roots = Some(parse_trust_bool(arg[19:].to_owned()))
      } else {
        raise @native_transport.TransportError("unknown option: \{arg}")
      }
    }
    resolve_trust(disable_verify, roots, fingerprints, system_roots)
  } catch {
    error => {
      match error {
        TransportError(message) => eprintln(message)
        _ => eprintln(error.to_repr())
      }
      exit(2)
      return
    }
  }
  probe(args[1], port, args[3], trust) catch {
    error => {
      match error {
        @native_transport.TransportError(message) => eprintln(message)
        _ => eprintln(error.to_string())
      }
      exit(1)
    }
  }
}
