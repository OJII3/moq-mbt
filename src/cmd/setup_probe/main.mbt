///|
extern "C" fn exit(status : Int32) -> Unit = "exit"

///|
fn probe(
  host : String,
  port : Int32,
  path : String,
  insecure : Bool,
) -> Unit raise {
  let authority = if host.contains(":") {
    "[\{host}]:\{port}"
  } else {
    "\{host}:\{port}"
  }
  let client = @transport.Connection::connect(host, port, insecure~)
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
      Closed(code) => fail("peer closed while connecting (code \{code})")
      TransportClosed(status) =>
        fail("QUIC failed while connecting (status \{status})")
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
    None => client.offered_version()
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
          value: Data(@protocol.implementation_name_bytes("moq-mbt")),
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
      | DatagramStateChanged(_) => ()
      DatagramSendStateChanged(_, _) => ()
      Data(stream, bytes) if !setup_received =>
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
      // This probe processes only the initial SETUP, then waits for its own
      // reliable send to be acknowledged before shutting down the connection.
      Data(_, _) => ()
      SendComplete(stream, canceled) =>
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
      Closed(code) =>
        fail("peer closed before SETUP (application code \{code})")
      TransportClosed(status) =>
        fail("QUIC failed before SETUP (MsQuic status \{status})")
      AllocationFailed => fail("transport allocation failed")
      Timeout => ()
      @transport.Event::.. => fail("unsupported transport event")
    }
    if setup_received && setup_acknowledged {
      println("Client SETUP acknowledged")
      return
    }
  }
  fail("timed out waiting for peer SETUP")
}

///|
fn main {
  let args = @env.args()
  guard args.length() == 4 || (args.length() == 5 && args[4] == "--insecure") else {
    eprintln("usage: setup_probe HOST PORT PATH [--insecure]")
    exit(2)
    return
  }
  try {
    let port = @string.parse_int(args[2])
    guard args[3].is_empty() ||
      args[3].has_prefix("/") ||
      args[3].has_prefix("?") else {
      fail("PATH must be empty or start with / or ?")
    }
    probe(args[1], port, args[3], args.length() == 5)
  } catch {
    error => {
      eprintln(error.to_string())
      exit(1)
    }
  }
}
