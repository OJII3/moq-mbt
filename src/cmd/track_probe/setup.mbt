///|
fn probe_payload(group_id : UInt64, object_id : UInt64) -> Bytes {
  @utf8.encode("group-\{group_id}-object-\{object_id}")
}

///|
fn probe_properties() -> Bytes {
  b"\x02\x2a"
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
  if object_bytes <= 0 {
    return probe_payload(group_id, object_id)
  }
  let seed = @utf8.encode("group-\{group_id}-object-\{object_id}|")
  let payload : Array[Byte] = Array::make(object_bytes, b'.')
  for index in 0..<object_bytes {
    payload[index] = seed[index % seed.length()]
  }
  Bytes::from_array(payload)
}

///|
fn take_driver_events(
  driver : @transport.QuicSessionDriver,
) -> (
  Array[@session.SessionNotice],
  Array[(@session.ClientStreamPurpose, Int64)],
) {
  (
    driver.take_notices(),
    driver
    .take_opened_streams()
    .map(fn(entry) { (entry.0, entry.1.to_int64()) }),
  )
}

///|
fn drive_session_actions(
  initial : Array[@session.SessionAction],
  driver : @transport.QuicSessionDriver,
) -> (
  Array[@session.SessionNotice],
  Array[(@session.ClientStreamPurpose, Int64)],
) raise {
  match driver.dispatch(initial) {
    Accepted => ()
    result => fail("driver rejected actions: \{result.to_repr()}")
  }
  match driver.failure() {
    Some(error) => fail("client session error: \{error.to_repr()}")
    None => ()
  }
  take_driver_events(driver)
}

///|
fn drive_session_result(
  result : Result[Array[@session.SessionAction], @session.ClientSessionError],
  driver : @transport.QuicSessionDriver,
) -> (
  Array[@session.SessionNotice],
  Array[(@session.ClientStreamPurpose, Int64)],
) raise {
  match result {
    Ok(actions) => drive_session_actions(actions, driver)
    Err(error) => fail("client session error: \{error.to_repr()}")
  }
}

///|
fn setup_client(
  host : String,
  port : Int32,
  path : String,
  insecure : Bool,
  timeout_ms~ : UInt64 = 10000UL,
) -> (@transport.Client, @transport.QuicSessionDriver) raise {
  let authority = if host.contains(":") {
    "[\{host}]:\{port}"
  } else {
    "\{host}:\{port}"
  }
  let session = @session.ClientSession::new(Draft22, {
    options: [
      { kind: 1, value: Data(@utf8.encode(path)), },
      { kind: 5, value: Data(@utf8.encode(authority)), },
      { kind: 7, value: Data(@utf8.encode("moq-mbt/\{moq_mbt_version}")), },
    ],
  }).unwrap()
  let client = @transport.Client::connect(host, port, insecure~)
  let driver = @transport.QuicSessionDriver::new(client, session)
  let capability = client.datagram_send_capability()
  driver.receive(
    DatagramSendCapabilityChanged(
      enabled=capability.enabled,
      max_length=capability.max_length,
    ),
  )
  let mut setup_stream : Int64? = None
  let mut setup_received = false
  let mut setup_acknowledged = false
  let deadline = @env.now() + timeout_ms
  while @env.now() < deadline {
    let event = client.next_event(100)
    match event {
      Connected => {
        let (notices, opened) = drive_session_actions(
          session.start().unwrap(),
          driver,
        )
        ignore(notices)
        for (purpose, stream) in opened {
          if purpose is Control {
            setup_stream = Some(stream)
          }
        }
      }
      Data(_, _) => {
        driver.handle_transport_event(event)
        let (notices, _) = take_driver_events(driver)
        for notice in notices {
          match notice {
            HandshakeComplete(setup) => {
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
        driver.handle_transport_event(event)
        let (notices, _) = take_driver_events(driver)
        ignore(notices)
        if setup_stream == Some(stream) {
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
        driver.handle_transport_event(event)
        let (notices, _) = take_driver_events(driver)
        ignore(notices)
      }
      StreamFinished(_)
      | StreamClosed(_)
      | StreamReset(_, _)
      | SendStopped(_, _) => fail("peer control stream ended during SETUP")
      Closed(code) => {
        driver.handle_transport_event(event)
        let (notices, _) = take_driver_events(driver)
        ignore(notices)
        fail("peer closed during SETUP (application code \{code})")
      }
      TransportClosed(status) => {
        driver.handle_transport_event(event)
        let (notices, _) = take_driver_events(driver)
        ignore(notices)
        fail("QUIC failed during SETUP (MsQuic status \{status})")
      }
      QueueOverflow => fail("transport event buffer overflow")
      Timeout => {
        driver.handle_transport_event(event)
        let (notices, _) = take_driver_events(driver)
        ignore(notices)
      }
    }
    if setup_received && setup_acknowledged {
      return (client, driver)
    }
  }
  client.close()
  fail("timed out waiting for peer SETUP")
}
