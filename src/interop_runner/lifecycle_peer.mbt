///|
#warnings("-missing_doc")
pub(all) struct LifecyclePeer {
  client : ProbeClient
  operations : @driver.SessionOperations
  driver : @native_transport.QuicSessionDriver[ProbeClient]
  closed_streams : Map[Int64, Bool]
}

///|
#warnings("-missing_doc")
pub fn lifecycle_request_stream(
  opened : Array[(@session.StreamPurpose, Int64)],
  request_id : UInt64,
) -> Int64 raise {
  for (purpose, stream) in opened {
    match purpose {
      Request(opened_id) if opened_id.to_uint64() == request_id => return stream
      _ => ()
    }
  }
  fail("request stream was not opened")
}

///|
#warnings("-missing_doc")
pub fn lifecycle_poll(
  peer : LifecyclePeer,
  timeout_ms : Int32,
) -> Array[@session.SessionNotice] raise {
  let event = peer.client.next_event(timeout_ms)
  match event {
    AllocationFailed => fail("transport allocation failed")
    Connected => return []
    StreamClosed(stream) => {
      peer.closed_streams[stream.to_int64()] = true
      return []
    }
    StreamDropped(stream, _) => {
      peer.closed_streams[stream.to_int64()] = true
      return []
    }
    DatagramSendStateChanged(_, send_state) if !send_state.is_final() =>
      return []
    _ => ()
  }
  let (notices, _) = drive_probe_transport_event(peer.driver, event)
  notices
}
