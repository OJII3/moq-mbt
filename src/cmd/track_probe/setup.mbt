///|
fn probe_payload(group_id : UInt64, object_id : UInt64) -> Bytes {
  @interop_fixture.object_payload(group_id, object_id, 0)
}

///|
fn probe_properties() -> Bytes {
  @interop_fixture.object_properties()
}

///|
/// Build the expected payload for one Object. A zero size keeps the small
/// identity string used by the existing scenarios; a positive size produces a
/// deterministic pattern that still carries the Group and Object identity.
fn probe_object_payload(
  group_id : UInt64,
  object_id : UInt64,
  object_bytes : Int32,
) -> Bytes {
  @interop_fixture.object_payload(group_id, object_id, object_bytes)
}

///|
fn take_driver_events(
  driver : @transport.QuicSessionDriver[@transport.Connection],
) -> (Array[@session.SessionNotice], Array[(@session.StreamPurpose, Int64)]) {
  (
    driver.take_notices(),
    driver
    .take_opened_streams()
    .map(fn(entry) { (entry.0, entry.1.to_int64()) }),
  )
}

///|
/// Deliver one transport event through the driver and resolve driver-reported
/// backpressure by draining output and pumping. The event is consumed before
/// backpressure is resolved, so the caller must not deliver it again.
fn drive_probe_transport_event(
  driver : @transport.QuicSessionDriver[@transport.Connection],
  event : @transport.Event,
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
fn[A] drive_session_result_with_context(
  result : Result[A, @driver.SessionOperationError],
  driver : @transport.QuicSessionDriver[@transport.Connection],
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
fn[A] drive_session_result(
  result : Result[A, @driver.SessionOperationError],
  driver : @transport.QuicSessionDriver[@transport.Connection],
) -> (A, Array[@session.SessionNotice], Array[(@session.StreamPurpose, Int64)]) raise {
  drive_session_result_with_context(result, driver, "session operation failed")
}

///|
fn setup_client(
  host : String,
  port : Int32,
  path : String,
  insecure : Bool,
  timeout_ms~ : UInt64 = 10000UL,
) -> (
  @transport.Connection,
  @transport.QuicSessionDriver[@transport.Connection],
) raise {
  let authority = if host.contains(":") {
    "[\{host}]:\{port}"
  } else {
    "\{host}:\{port}"
  }
  let client = @transport.Connection::connect(host, port, insecure~)
  let mut handed_off = false
  defer (if !handed_off { client.close() })
  // Wait for the QUIC handshake so the session version can be selected from
  // the ALPN negotiated by the transport.
  let connect_deadline = @env.now() + timeout_ms
  let mut connected = false
  while !connected {
    if @env.now() >= connect_deadline {
      fail("timed out waiting for the QUIC handshake")
    }
    let event = client.next_event(100)
    match event {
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
  let session = match
    @session.Session::new(Client, version, {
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
    Ok(session) => session
    Err(error) => fail("failed to create client session: \{error.to_repr()}")
  }
  let driver = @transport.QuicSessionDriver::new(client, session)
  let operations = driver.operations()
  let capability = client.datagram_send_capability()
  ignore(
    drive_probe_transport_event(
      driver,
      DatagramStateChanged({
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
      Data(_, _) => {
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
      SendComplete(stream, canceled) => {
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
      | DatagramStateChanged(_)
      | DatagramSendStateChanged(_, _) => {
        let (notices, _) = drive_probe_transport_event(driver, event)
        ignore(notices)
      }
      StreamFinished(_)
      | StreamClosed(_)
      | StreamDropped(_, _)
      | StreamReset(_, _)
      | SendStopped(_, _) => fail("peer control stream ended during SETUP")
      Closed(code) => {
        let (notices, _) = drive_probe_transport_event(driver, event)
        ignore(notices)
        fail("peer closed during SETUP (application code \{code})")
      }
      TransportClosed(status) => {
        let (notices, _) = drive_probe_transport_event(driver, event)
        ignore(notices)
        fail("QUIC failed during SETUP (MsQuic status \{status})")
      }
      AllocationFailed => fail("transport allocation failed")
      Timeout => {
        let (notices, _) = drive_probe_transport_event(driver, event)
        ignore(notices)
      }
      @transport.Event::.. => {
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
