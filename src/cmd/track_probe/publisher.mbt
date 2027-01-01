///|
priv struct PublisherProbeState {
  track : @protocol.TrackName
  publish_stream : Int64
  mut done_stream : Int64?
  group_count : UInt64
  objects_per_group : Int32
  object_bytes : Int32
  object_stream_groups : Map[Int64, UInt64]
  finished_object_streams : Map[Int64, Bool]
  mut finished_stream_count : UInt64
  mut publish_accepted : Bool
  mut peer_ready : Bool
  mut forward_enabled : Bool
  mut forward_state_known : Bool
  wait_for_start : Bool
  wait_for_forward : Bool
  wait_for_fetch : Bool
  fetch_after_groups : Int32
  mut fetch_served : Bool
  mut waiting_for_fetch : Bool
  mut fetch_wait_deadline : UInt64
  fetch_wait_ms : UInt64
  datagrams : Bool
  mut datagram_send_count : UInt64
  mut datagram_send_final_count : UInt64
  mut next_group_index : Int32
  mut publish_done_sent : Bool
}

///|
extern "C" fn ffi_wait_for_start() -> Int32 = "getchar"

///|
fn start_probe_group(
  operations : @driver.SessionOperations,
  driver : @native_transport.QuicSessionDriver[@interop_runner.ProbeClient],
  state : PublisherProbeState,
  group_index : Int32,
) -> Array[@session.SessionNotice] raise {
  let notices : Array[@session.SessionNotice] = []
  let group_id = group_index.to_uint64()
  let (writer, open_notices, opened) = match
    operations.open_object_group(
      StreamId(state.publish_stream),
      group_id,
      end_of_group=true,
      has_properties=true,
    ) {
    Ok(writer) => {
      let (notices, opened) = @interop_runner.take_driver_events(driver)
      (writer, notices, opened)
    }
    Err(Session(SubscriptionNotAccepted)) => {
      eprintln("Publishing paused by the relay; waiting for forwarding")
      state.peer_ready = false
      return notices
    }
    Err(error) => fail("could not open group \{group_id}: \{error.message()}")
  }
  for notice in open_notices {
    notices.push(notice)
  }
  let mut object_stream : Int64? = None
  for (purpose, opened_stream) in opened {
    match purpose {
      Object(_) => object_stream = Some(opened_stream)
      _ => ()
    }
  }
  let object_stream = object_stream.unwrap()
  state.object_stream_groups[object_stream] = group_id
  for object_index in 0..<state.objects_per_group {
    if state.object_bytes <= 0 {
      let frame = @protocol.SubgroupFrame::{
        object_id: object_index.to_uint64(),
        status: Normal,
        properties: probe_properties(),
        payload: probe_payload(group_id, object_index.to_uint64()),
      }
      let (_, object_notices, _) = @interop_runner.drive_session_result(
        writer.send_frame(frame),
        driver,
      )
      for notice in object_notices {
        notices.push(notice)
      }
    } else {
      let object_id = object_index.to_uint64()
      let payload = probe_object_payload(
        group_id,
        object_id,
        state.object_bytes,
      )
      let (object, header_notices, _) = match
        writer.begin_object(
          payload.length().to_uint64(),
          properties=probe_properties(),
        ) {
        Ok(object) => {
          let (notices, opened) = @interop_runner.take_driver_events(driver)
          (object, notices, opened)
        }
        Err(error) =>
          fail(
            "could not begin group \{group_id} object \{object_id}: \{error.message()}",
          )
      }
      for notice in header_notices {
        notices.push(notice)
      }
      let chunk_bytes = 64 * 1024
      let mut offset = 0
      while offset < payload.length() {
        let end = if offset + chunk_bytes < payload.length() {
          offset + chunk_bytes
        } else {
          payload.length()
        }
        let (_, write_notices, _) = @interop_runner.drive_session_result(
          object.write(payload[offset:end].to_owned()),
          driver,
        )
        for notice in write_notices {
          notices.push(notice)
        }
        offset = end
      }
      let (_, object_finish_notices, _) = @interop_runner.drive_session_result(
        object.finish(),
        driver,
      )
      for notice in object_finish_notices {
        notices.push(notice)
      }
    }
  }
  let (_, finish_notices, _) = @interop_runner.drive_session_result(
    writer.finish(),
    driver,
  )
  for notice in finish_notices {
    notices.push(notice)
  }
  state.next_group_index = group_index + 1
  println("Sent group \{group_id} (\{state.objects_per_group} Objects)")
  notices
}

///|
fn probe_datagrams(group_count : UInt64) -> Array[@protocol.ObjectDatagram] {
  [
    {
      track_alias: 1UL,
      group_id: group_count,
      object_id: 0UL,
      publisher_priority: None,
      end_of_group: false,
      properties: b"",
      status: Normal,
      payload: @interop_fixture.object_datagram_payload(),
    },
    {
      track_alias: 1UL,
      group_id: group_count,
      object_id: 1UL,
      publisher_priority: None,
      end_of_group: true,
      properties: b"",
      status: Normal,
      payload: @interop_fixture.last_in_group_datagram_payload(),
    },
    {
      track_alias: 1UL,
      group_id: group_count + 1UL,
      object_id: 0UL,
      publisher_priority: None,
      end_of_group: false,
      properties: b"",
      status: EndOfGroup,
      payload: b"",
    },
    {
      track_alias: 1UL,
      group_id: group_count + 2UL,
      object_id: 0UL,
      publisher_priority: None,
      end_of_group: false,
      properties: b"",
      status: EndOfTrack,
      payload: b"",
    },
  ]
}

///|
fn update_enables_forwarding(notice : @session.SessionNotice) -> Bool {
  match notice {
    Subscribe(PeerSubscriptionUpdateRequestedNotice(_, _, effective_parameters)) =>
      @protocol.forward_requested(effective_parameters)
    _ => false
  }
}

///|
fn serve_publisher_fetch(
  operations : @driver.SessionOperations,
  driver : @native_transport.QuicSessionDriver[@interop_runner.ProbeClient],
  state : PublisherProbeState,
  request : @session.InboundRequest,
  track : @protocol.TrackName,
  start : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
) -> Unit raise {
  let request_id = request.request_id()
  guard track == state.track else {
    fail("relay FETCH requested an unexpected track")
  }
  guard start.group <= end.group else {
    fail("relay FETCH requested an invalid group range")
  }
  eprintln(
    "Relay FETCH range: group \{start.group} object \{start.object} through group \{end.group} object \{end.object}",
  )
  let last_group = if state.fetch_after_groups > 0 {
    (state.fetch_after_groups - 1).to_uint64()
  } else {
    end.group
  }
  guard start.group <= last_group else {
    fail("relay FETCH requested groups before the retained range")
  }
  let fetch_end_object = if state.fetch_after_groups > 0 || end.object == 0UL {
    state.objects_per_group.to_uint64()
  } else {
    end.object
  }
  let response_end = @protocol.FetchLocation::{
    group: last_group,
    object: if fetch_end_object == 0UL {
      0UL
    } else {
      fetch_end_object - 1UL
    },
  }
  ignore(
    @interop_runner.drive_session_result(
      operations.accept_fetch(request, {
        end_of_track: 0,
        end_location: response_end,
        parameters: [],
        track_properties: b"",
      }),
      driver,
    ),
  )
  let mut group = start.group
  while group <= last_group {
    let first_object = if group == start.group { start.object } else { 0UL }
    let end_object = if group == last_group {
      fetch_end_object
    } else {
      state.objects_per_group.to_uint64()
    }
    let mut object = first_object
    while object < end_object {
      ignore(
        @interop_runner.drive_session_result(
          operations.send_fetch_object(request_id, {
            group_id: group,
            subgroup_id: Some(0UL),
            object_id: object,
            publisher_priority: 128,
            datagram_forwarding: false,
            properties: probe_properties(),
            payload: probe_object_payload(group, object, state.object_bytes),
          }),
          driver,
        ),
      )
      object = object + 1UL
    }
    group = group + 1UL
  }
  ignore(
    @interop_runner.drive_session_result(
      operations.finish_fetch(request_id),
      driver,
    ),
  )
  state.fetch_served = true
  eprintln("Served relay FETCH request")
}

///|
fn handle_publisher_notices(
  operations : @driver.SessionOperations,
  notices : Array[@session.SessionNotice],
  driver : @native_transport.QuicSessionDriver[@interop_runner.ProbeClient],
  state : PublisherProbeState,
) -> Unit raise {
  for notice in notices {
    match notice {
      Publish(LocalPublishAcceptedNotice(_, _, _)) => {
        eprintln("PUBLISH request accepted")
        state.publish_accepted = true
      }
      Publish(LocalPublishRejectedNotice(_, error)) =>
        fail("PUBLISH rejected (\{error.code})")
      Subscribe(PeerSubscriptionUpdateRequestedNotice(update, _, _)) => {
        let request_id = update.request_id()
        let update_id = update.update_id()
        let stream = update.stream()
        eprintln(
          "PUBLISH update requested (request \{request_id}, update \{update_id}, stream \{stream})",
        )
        let forwarding = update_enables_forwarding(notice)
        state.forward_state_known = true
        state.forward_enabled = forwarding
        state.peer_ready = forwarding
        eprintln(
          if forwarding {
            "PUBLISH subscriber forwarding enabled"
          } else {
            "PUBLISH subscriber forwarding paused"
          },
        )
        let response = @protocol.RequestOkMessage::{
          parameters: [],
          properties: [],
        }
        let (_, update_notices, _) = @interop_runner.drive_session_result(
          operations.accept_subscription_update(update, response),
          driver,
        )
        for update_notice in update_notices {
          match update_notice {
            Subscribe(PeerSubscriptionUpdateAcceptedNotice(accepted_update, _)) =>
              eprintln(
                "PUBLISH subscription update accepted (request \{accepted_update.update_id()})",
              )
            _ => ()
          }
        }
      }
      Fetch(PeerFetchRequestedNotice(request, track, bounds, _)) => {
        let range = match bounds {
          Resolved(start, end) => Some((start, end))
          Unresolved => None
          @session.PeerFetchBounds::.. => None
        }
        match range {
          Some((start, end)) =>
            serve_publisher_fetch(
              operations, driver, state, request, track, start, end,
            )
          None => {
            let error = @protocol.RequestErrorMessage::{
              code: 0x11UL,
              retry_interval: 0UL,
              reason: b"",
              redirect: b"",
            }
            ignore(
              @interop_runner.drive_session_result(
                operations.reject_fetch(request, error),
                driver,
              ),
            )
          }
        }
      }
      Control(ControlGoAwayReceivedNotice(uri, timeout_ms)) =>
        eprintln(
          "session GOAWAY received (URI \{uri.length()} bytes, timeout \{timeout_ms} ms)",
        )
      Lifecycle(
        RequestGoAwayReceivedNotice(request_id, stream, uri, timeout_ms),
      ) =>
        eprintln(
          "request GOAWAY received (request \{request_id}, stream \{stream}, URI \{uri.length()} bytes, timeout \{timeout_ms} ms)",
        )
      Lifecycle(SessionEndedNotice(end)) =>
        fail("session ended: \{end.to_repr()}")
      Stream(ObjectStreamSendFinishedNotice(stream)) =>
        match state.object_stream_groups.get(stream.to_int64()) {
          Some(group_id) => {
            guard state.finished_object_streams.get(stream.to_int64()) is None else {
              fail("object stream finished more than once")
            }
            state.finished_object_streams[stream.to_int64()] = true
            state.finished_stream_count = state.finished_stream_count + 1UL
            println("Group stream finished (group \{group_id})")
          }
          None => fail("unknown object stream finished")
        }
      Publish(PublishDoneNotice(_, done)) => {
        guard done.stream_count == state.group_count else {
          fail(
            "PUBLISH_DONE reported \{done.stream_count} streams; expected \{state.group_count}",
          )
        }
        println("PUBLISH_DONE sent (\{done.stream_count} object streams)")
      }
      _ => ()
    }
  }
}

///|
fn apply_queued_events_before_publishing(
  client : @interop_runner.ProbeClient,
  driver : @native_transport.QuicSessionDriver[@interop_runner.ProbeClient],
  operations : @driver.SessionOperations,
  state : PublisherProbeState,
) -> Unit raise {
  while true {
    let event = client.next_event(0)
    match event {
      Timeout => break
      DatagramSendStateChanged(id, send_state) => {
        println("Datagram send \{id.to_int64()} state: \{send_state.to_repr()}")
        if send_state.is_final() && state.datagrams {
          state.datagram_send_final_count = state.datagram_send_final_count +
            1UL
        }
      }
      AllocationFailed => fail("transport allocation failed")
      _ => ()
    }
    let (notices, _) = @interop_runner.drive_probe_transport_event(
      driver, event,
    )
    handle_publisher_notices(operations, notices, driver, state)
    match event {
      SendCompleted(_, canceled) =>
        if canceled {
          fail("publisher send was canceled")
        }
      _ => ()
    }
  }
}

///|
fn run_publisher(
  host : String,
  port : Int32,
  path : String,
  namespace_field : String,
  track_name : String,
  group_count : Int32,
  objects_per_group : Int32,
  object_bytes : Int32,
  datagrams : Bool,
  trust : @native_transport.Trust,
  hold_open : Bool,
  wait_for_start : Bool,
  no_wait_forward : Bool,
  wait_for_fetch : Bool,
  fetch_after_groups : Int32,
  fetch_wait_ms : UInt64,
) -> Unit raise {
  let track = @protocol.TrackName::{
    namespace_fields: [@utf8.encode(namespace_field)],
    name: @utf8.encode(track_name),
  }
  let (client, driver) = @interop_runner.setup_client(host, port, path, trust)
  defer client.close()
  let operations = driver.operations()
  let wait_for_forward = !wait_for_start && !no_wait_forward
  let (request_id, notices, opened) = @interop_runner.drive_session_result(
    operations.publish_track(track, 1),
    driver,
  )
  eprintln("PUBLISH request sent")
  let mut request_stream : Int64? = None
  for (purpose, stream) in opened {
    match purpose {
      Request(opened_request_id) if opened_request_id == request_id =>
        request_stream = Some(stream)
      _ => ()
    }
  }
  let state = PublisherProbeState::{
    track,
    publish_stream: request_stream.unwrap(),
    done_stream: None,
    group_count: group_count.to_uint64(),
    objects_per_group,
    object_bytes,
    datagrams,
    object_stream_groups: {},
    finished_object_streams: {},
    finished_stream_count: 0UL,
    publish_accepted: false,
    peer_ready: !wait_for_start,
    forward_enabled: true,
    forward_state_known: false,
    wait_for_start,
    wait_for_forward,
    wait_for_fetch,
    fetch_after_groups,
    fetch_served: false,
    waiting_for_fetch: false,
    fetch_wait_deadline: 0UL,
    fetch_wait_ms,
    datagram_send_count: 0UL,
    datagram_send_final_count: 0UL,
    next_group_index: 0,
    publish_done_sent: false,
  }
  handle_publisher_notices(operations, notices, driver, state)
  let datagrams = probe_datagrams(state.group_count)
  let datagram_count = datagrams.length().to_uint64()
  let mut waiting_for_start = false
  let deadline = @env.now() + 60000
  while @env.now() < deadline {
    let event = client.next_event(10)
    match event {
      DatagramSendStateChanged(id, send_state) => {
        println("Datagram send \{id.to_int64()} state: \{send_state.to_repr()}")
        if send_state.is_final() && state.datagrams {
          state.datagram_send_final_count = state.datagram_send_final_count +
            1UL
        }
      }
      AllocationFailed => fail("transport allocation failed")
      _ => ()
    }
    let (notices, _) = @interop_runner.drive_probe_transport_event(
      driver, event,
    )
    handle_publisher_notices(operations, notices, driver, state)
    match event {
      SendCompleted(stream, canceled) => {
        if canceled {
          fail("publisher send was canceled")
        }
        if state.done_stream == Some(stream.to_int64()) &&
          !driver.has_pending_sends(stream) &&
          (
            !state.datagrams ||
            (
              state.datagram_send_count == datagram_count &&
              state.datagram_send_final_count == state.datagram_send_count
            )
          ) {
          println("PUBLISH_DONE send completed")
          if hold_open {
            println("Holding publisher connection open for peer verification")
            let deadline = @env.now() + 120000UL
            while @env.now() < deadline {
              match client.next_event(100) {
                PeerClosed(_) | TransportClosed(_) | AllocationFailed => return
                _ => ()
              }
            }
            fail("timed out waiting for peer verification to close")
          }
          return
        }
      }
      _ => ()
    }
    if state.publish_accepted && state.wait_for_start && !waiting_for_start {
      waiting_for_start = true
      eprintln("PUBLISH accepted; waiting for subscriber readiness")
      ignore(ffi_wait_for_start())
      eprintln("Publisher released by subscriber readiness")
      apply_queued_events_before_publishing(client, driver, operations, state)
      state.peer_ready = state.forward_enabled
      continue
    }
    if state.publish_accepted &&
      state.peer_ready &&
      (!state.wait_for_forward || state.forward_state_known) &&
      state.datagrams &&
      state.datagram_send_count < datagram_count {
      while state.peer_ready && state.datagram_send_count < datagram_count {
        let index = state.datagram_send_count.to_int()
        match
          operations.send_object_datagram(
            StreamId(state.publish_stream),
            datagrams[index],
          ) {
          Ok(_) => {
            let (notices, _) = @interop_runner.take_driver_events(driver)
            handle_publisher_notices(operations, notices, driver, state)
            state.datagram_send_count = state.datagram_send_count + 1UL
          }
          Err(Session(SubscriptionNotAccepted)) => {
            state.peer_ready = false
            break
          }
          Err(error) =>
            fail("could not send an Object Datagram: \{error.message()}")
        }
      }
      if state.datagram_send_count == datagram_count {
        println("Sent four Object Datagrams (best effort)")
      }
    }
    let fetch_gate = state.fetch_after_groups > 0 &&
      state.next_group_index >= state.fetch_after_groups &&
      !state.fetch_served
    if fetch_gate && !state.waiting_for_fetch {
      state.waiting_for_fetch = true
      state.fetch_wait_deadline = @env.now() + state.fetch_wait_ms
      eprintln("Waiting for relay FETCH before sending the remaining groups")
    }
    if state.waiting_for_fetch &&
      !state.fetch_served &&
      @env.now() >= state.fetch_wait_deadline {
      state.fetch_served = true
      eprintln(
        "Relay served the retained range locally; continuing after the cache window",
      )
    }
    if state.publish_accepted &&
      state.peer_ready &&
      (!state.wait_for_forward || state.forward_state_known) &&
      state.next_group_index < state.group_count.to_int() &&
      !fetch_gate &&
      client.has_stream_capacity() {
      let notices = start_probe_group(
        operations,
        driver,
        state,
        state.next_group_index,
      )
      handle_publisher_notices(operations, notices, driver, state)
    } else if state.publish_accepted &&
      state.peer_ready &&
      (!state.wait_for_forward || state.forward_state_known) &&
      state.next_group_index < state.group_count.to_int() &&
      !fetch_gate {
      eprintln("Waiting for capacity to open the next object stream")
    }
    if !state.publish_done_sent &&
      state.finished_stream_count == state.group_count &&
      (!state.wait_for_fetch || state.fetch_served) &&
      (
        !state.datagrams ||
        (
          state.datagram_send_count == datagram_count &&
          state.datagram_send_final_count == state.datagram_send_count
        )
      ) {
      state.publish_done_sent = true
      state.done_stream = Some(state.publish_stream)
      let (_, notices, _) = @interop_runner.drive_session_result(
        operations.publish_done(StreamId(state.publish_stream), 2, b""),
        driver,
      )
      handle_publisher_notices(operations, notices, driver, state)
    }
  }
  fail("timed out waiting for a subscriber (PUBLISH request \{request_id})")
}
