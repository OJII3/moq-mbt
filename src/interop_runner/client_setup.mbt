///|
/// Return a copy of `setup` without the Native-only PATH and AUTHORITY
/// options. WebTransport carries them in the CONNECT URL instead.
fn setup_for_webtransport(setup : @protocol.Setup) -> @protocol.Setup {
  @session.setup_for_webtransport(setup)
}

///|
#warnings("-missing_doc")
pub fn take_driver_events(
  driver : @native_transport.QuicSessionDriver[ProbeClient],
) -> (Array[@session.SessionNotice], Array[(@session.StreamPurpose, Int64)]) {
  (
    driver.take_notices(),
    driver
    .take_opened_streams()
    .map(fn(entry) { (entry.0, entry.1.to_int64()) }),
  )
}

///|
#warnings("-missing_doc")
pub fn drive_probe_transport_event(
  driver : @native_transport.QuicSessionDriver[ProbeClient],
  event : @native_transport.Event,
) -> (Array[@session.SessionNotice], Array[(@session.StreamPurpose, Int64)]) {
  let notices : Array[@session.SessionNotice] = []
  let opened : Array[(@session.StreamPurpose, Int64)] = []
  fn drain() {
    for notice in driver.take_notices() {
      notices.push(notice)
    }
    for (purpose, stream) in driver.take_opened_streams() {
      opened.push((purpose, stream.to_int64()))
    }
  }

  let result = driver.handle_transport_event(event)
  drain()
  match result {
    Backpressure => {
      let mut progress = true
      while driver.backpressured() &&
            !driver.failed() &&
            !driver.is_closed() &&
            progress {
        let before = notices.length() + opened.length()
        driver.pump()
        drain()
        progress = notices.length() + opened.length() > before
      }
    }
    _ => ()
  }
  (notices, opened)
}

///|
#warnings("-missing_doc")
pub fn[A] drive_session_result_with_context(
  result : Result[A, @driver.SessionOperationError],
  driver : @native_transport.QuicSessionDriver[ProbeClient],
  context : String,
) -> (A, Array[@session.SessionNotice], Array[(@session.StreamPurpose, Int64)]) raise {
  match result {
    Ok(value) => {
      let (notices, opened) = take_driver_events(driver)
      (value, notices, opened)
    }
    Err(error) => fail("\{context}: \{error.message()}")
  }
}

///|
#warnings("-missing_doc")
pub fn[A] drive_session_result(
  result : Result[A, @driver.SessionOperationError],
  driver : @native_transport.QuicSessionDriver[ProbeClient],
) -> (A, Array[@session.SessionNotice], Array[(@session.StreamPurpose, Int64)]) raise {
  drive_session_result_with_context(result, driver, "session operation failed")
}

///|
#warnings("-missing_doc")
pub fn setup_client(
  host : String,
  port : Int32,
  path : String,
  trust : @native_transport.Trust,
  timeout_ms~ : UInt64 = 10000UL,
  webtransport~ : Bool = false,
) -> (ProbeClient, @native_transport.QuicSessionDriver[ProbeClient]) raise {
  let authority = if host.contains(":") {
    "[\{host}]:\{port}"
  } else {
    "\{host}:\{port}"
  }
  let client : ProbeClient = if webtransport {
    {
      inner: WebTransport(
        @native_transport.WebTransportConnection::connect_with_trust(
          host,
          port,
          path~,
          trust~,
        ),
      ),
    }
  } else {
    {
      inner: Raw(
        @native_transport.Connection::connect_with_trust(host, port, trust~),
      ),
    }
  }
  let mut handed_off = false
  defer (if !handed_off { client.close() })
  let connect_deadline = @env.now() + timeout_ms
  let mut connected = false
  while !connected {
    if @env.now() >= connect_deadline {
      fail("timed out waiting for the QUIC handshake")
    }
    let event = client.next_event(100)
    match event {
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
      if webtransport {
        match client.negotiated_protocol() {
          Some(protocol) =>
            match @protocol.version_from_alpn(protocol) {
              Some(value) => value
              None => fail("unsupported WebTransport protocol: \{protocol}")
            }
          None => fail("WebTransport did not negotiate a MoQT protocol")
        }
      } else {
        match @protocol.version_from_alpn_bytes(alpn) {
          Some(value) => value
          None => fail("unsupported MoQT ALPN: \{@utf8.decode_lossy(alpn)}")
        }
      }
    None => fail("transport did not report a negotiated ALPN")
  }
  let setup = @protocol.Setup::{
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
  }
  let session_setup = if webtransport {
    setup_for_webtransport(setup)
  } else {
    setup
  }
  let session = match @session.Session::new(Client, version, session_setup) {
    Ok(session) => session
    Err(error) => fail("failed to create client session: \{error.to_repr()}")
  }
  let driver = @native_transport.QuicSessionDriver::new(client, session)
  let operations = driver.operations()
  let capability = client.datagram_send_capability()
  ignore(
    drive_probe_transport_event(
      driver,
      DatagramSendCapabilityChanged({
        enabled: capability.enabled,
        max_length: capability.max_length,
      }),
    ),
  )
  let mut setup_stream : Int64? = None
  let (_, start_notices, start_opened) = drive_session_result(
    operations.start(),
    driver,
  )
  ignore(start_notices)
  for (purpose, stream) in start_opened {
    if purpose is Control {
      setup_stream = Some(stream)
    }
  }
  let mut setup_received = false
  let mut setup_acknowledged = false
  let deadline = @env.now() + timeout_ms
  while @env.now() < deadline {
    let event = client.next_event(100)
    match event {
      Connected => ()
      StreamData(_, _) => {
        let (notices, _) = drive_probe_transport_event(driver, event)
        for notice in notices {
          match notice {
            Control(HandshakeCompleteNotice(setup)) => {
              eprintln(
                "MoQT Draft 22 SETUP complete (\{setup.options.length()} options)",
              )
              setup_received = true
            }
            _ => ()
          }
        }
      }
      SendCompleted(stream, canceled) => {
        let (notices, _) = drive_probe_transport_event(driver, event)
        ignore(notices)
        if setup_stream == Some(stream.to_int64()) {
          if canceled {
            fail("client SETUP send was canceled")
          }
          setup_acknowledged = true
        }
      }
      StreamStarted(_, _)
      | Datagram(_)
      | StreamDataCommitted(_)
      | DatagramSendCapabilityChanged(_)
      | DatagramSendStateChanged(_, _) => {
        let (notices, _) = drive_probe_transport_event(driver, event)
        ignore(notices)
      }
      StreamFinished(_)
      | StreamClosed(_)
      | StreamDropped(_, _)
      | StreamReset(_, _)
      | SendStopped(_, _) => fail("peer control stream ended during SETUP")
      PeerClosed(code) => {
        let (notices, _) = drive_probe_transport_event(driver, event)
        ignore(notices)
        fail("peer closed during SETUP (application code \{code})")
      }
      LocalClosed(code) => {
        let (notices, _) = drive_probe_transport_event(driver, event)
        ignore(notices)
        fail(
          "connection closed locally during SETUP (application code \{code})",
        )
      }
      TransportClosed(status) => {
        let (notices, _) = drive_probe_transport_event(driver, event)
        ignore(notices)
        fail("QUIC failed during SETUP (MsQuic status \{status})")
      }
      AllocationFailed => fail("transport allocation failed")
      TransportFailed(error) => {
        let (notices, _) = drive_probe_transport_event(driver, event)
        ignore(notices)
        fail("transport failed during SETUP: \{error.message()}")
      }
      ShutdownComplete => {
        let (notices, _) = drive_probe_transport_event(driver, event)
        ignore(notices)
        fail("connection shut down during SETUP")
      }
      Timeout => {
        let (notices, _) = drive_probe_transport_event(driver, event)
        ignore(notices)
      }
      @native_transport.Event::.. => {
        let (notices, _) = drive_probe_transport_event(driver, event)
        ignore(notices)
      }
    }
    if setup_received && setup_acknowledged {
      handed_off = true
      return (client, driver)
    }
  }
  fail("timed out waiting for peer SETUP")
}
