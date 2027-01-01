///|
priv struct SubscriberProbeState {
  request_id : UInt64
  group_count : UInt64
  objects_per_group : UInt64
  object_bytes : Int32
  expect_datagram : Bool
  next_object_ids : Map[UInt64, UInt64]
  finished_groups : Map[UInt64, Bool]
  eot_groups : Map[UInt64, Bool]
  mut track_alias : UInt64?
  mut received_objects : UInt64
  mut received_sample_datagram : Bool
  mut publish_done_received : Bool
}

///|
fn SubscriberProbeState::end_of_track_final_location(
  self : SubscriberProbeState,
) -> (UInt64, UInt64) {
  if self.expect_datagram {
    (self.group_count, 1UL)
  } else {
    (self.group_count - 1UL, self.objects_per_group - 1UL)
  }
}

///|
fn handle_subscriber_notices(
  notices : Array[@session.SessionNotice],
  state : SubscriberProbeState,
) -> Bool raise {
  let mut finished = false
  for notice in notices {
    match notice {
      Subscribe(LocalSubscribeEstablishedNotice(_, track_alias)) => {
        state.track_alias = Some(track_alias.to_uint64())
        eprintln("SUBSCRIBE_OK received")
        println("Subscription accepted (track alias \{track_alias})")
      }
      Subscribe(LocalSubscribeRejectedNotice(_, error)) =>
        fail("SUBSCRIBE rejected (\{error.code})")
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
      Object(ObjectReceivedNotice(_, _, _, header, frames)) => {
        let (final_group, final_object) = state.end_of_track_final_location()
        for index in 0..<frames.length() {
          if @interop_runner.stream_frame_is_end_of_track(
              frames,
              index,
              header.group_id,
              final_group,
              final_object,
            ) {
            state.eot_groups[header.group_id] = true
            continue
          }
          let frame = frames[index]
          guard header.group_id < state.group_count else {
            fail("received unexpected group \{header.group_id}")
          }
          let expected_object_id = state.next_object_ids
            .get(header.group_id)
            .unwrap_or(0UL)
          guard frame.object_id == expected_object_id else {
            fail(
              "unexpected object order in group \{header.group_id}: got \{frame.object_id}, expected \{expected_object_id}",
            )
          }
          let expected_payload = probe_object_payload(
            header.group_id,
            frame.object_id,
            state.object_bytes,
          )
          guard frame.properties == probe_properties() else {
            fail(
              "properties mismatch for group \{header.group_id}, object \{frame.object_id}",
            )
          }
          guard frame.payload == expected_payload else {
            fail(
              "payload mismatch for group \{header.group_id}, object \{frame.object_id}",
            )
          }
          state.next_object_ids[header.group_id] = expected_object_id + 1UL
          state.received_objects = state.received_objects + 1UL
          println(
            "Received Object (group \{header.group_id}, object \{frame.object_id}, \{frame.payload.length()} bytes)",
          )
        }
      }
      Datagram(ObjectDatagramReceivedNotice(request_id, _, datagram)) => {
        guard request_id.to_uint64() == state.request_id else {
          fail("Object Datagram arrived on an unexpected subscription")
        }
        guard state.track_alias is Some(track_alias) &&
          datagram.track_alias == track_alias else {
          fail("Object Datagram Alias did not match SUBSCRIBE_OK")
        }
        let (final_group, final_object) = state.end_of_track_final_location()
        if @interop_runner.datagram_is_end_of_track(
            datagram, final_group, final_object,
          ) {
          println("Received Object Datagram (EndOfTrack status)")
        } else {
          guard state.expect_datagram else {
            fail("received unexpected Object Datagram")
          }
          let normal_datagram_payload = @interop_fixture.object_datagram_payload()
          let last_datagram_payload = @interop_fixture.last_in_group_datagram_payload()
          match (datagram.status, datagram.end_of_group, datagram.payload) {
            (Normal, false, payload) if payload == normal_datagram_payload => {
              guard datagram.group_id == state.group_count &&
                datagram.object_id == 0UL else {
                fail("normal Object Datagram fields did not match")
              }
              state.received_sample_datagram = true
              println("Received Object Datagram (normal payload)")
            }
            (Normal, true, payload) if payload == last_datagram_payload => {
              guard datagram.group_id == state.group_count &&
                datagram.object_id == 1UL else {
                fail("end-of-group Object Datagram fields did not match")
              }
              println("Received Object Datagram (last object in Group)")
            }
            (EndOfGroup, false, b"") => {
              guard datagram.group_id == state.group_count + 1UL &&
                datagram.object_id == 0UL else {
                fail("EndOfGroup Object Datagram fields did not match")
              }
              println("Received Object Datagram (EndOfGroup status)")
            }
            _ => fail("Object Datagram status or payload did not match")
          }
        }
        if state.publish_done_received && state.received_sample_datagram {
          finished = true
        }
      }
      Object(GroupFinishedNotice(_, group_id)) =>
        if group_id >= state.group_count {
          guard state.eot_groups.get(group_id) is Some(_) else {
            fail("finished unexpected group \{group_id}")
          }
        } else if state.finished_groups.get(group_id) is Some(_) {
          guard state.eot_groups.get(group_id) is Some(_) else {
            fail("group \{group_id} finished more than once")
          }
        } else {
          let next_object_id = state.next_object_ids
            .get(group_id)
            .unwrap_or(0UL)
          if state.eot_groups.get(group_id) is Some(_) &&
            next_object_id < state.objects_per_group {
            ()
          } else {
            guard next_object_id == state.objects_per_group else {
              fail(
                "group \{group_id} ended after \{next_object_id} Objects; expected \{state.objects_per_group}",
              )
            }
            state.finished_groups[group_id] = true
            println("Group finished (group \{group_id})")
          }
        }
      Object(ObjectStreamResetNotice(_, stream)) =>
        fail("object stream \{stream} was reset")
      Publish(PublishDoneNotice(_, done)) => {
        guard done.stream_count == state.group_count else {
          fail(
            "PUBLISH_DONE reported \{done.stream_count} streams; expected \{state.group_count}",
          )
        }
        let expected_object_count = state.group_count * state.objects_per_group
        guard state.received_objects == expected_object_count else {
          fail(
            "received \{state.received_objects} Objects; expected \{expected_object_count}",
          )
        }
        guard state.finished_groups.length().to_uint64() == state.group_count else {
          fail("PUBLISH_DONE arrived before all groups finished")
        }
        state.publish_done_received = true
        println(
          "Verified \{state.received_objects} Objects across \{state.group_count} groups; PUBLISH_DONE received",
        )
        finished = !state.expect_datagram || state.received_sample_datagram
      }
      _ => ()
    }
  }
  finished
}

///|
fn run_subscriber(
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
) -> Unit raise {
  let track = @protocol.TrackName::{
    namespace_fields: [@utf8.encode(namespace_field)],
    name: @utf8.encode(track_name),
  }
  let (client, driver) = @interop_runner.setup_client(host, port, path, trust)
  defer client.close()
  let operations = driver.operations()
  let (request_id, notices, opened) = @interop_runner.drive_session_result(
    operations.subscribe_track(track, parameters=[RendezvousTimeout(10000UL)]),
    driver,
  )
  let request_id = request_id.to_uint64()
  eprintln("SUBSCRIBE request sent")
  let state = SubscriberProbeState::{
    request_id,
    group_count: group_count.to_uint64(),
    objects_per_group: objects_per_group.to_uint64(),
    object_bytes,
    expect_datagram: datagrams,
    next_object_ids: {},
    finished_groups: {},
    eot_groups: {},
    track_alias: None,
    received_objects: 0UL,
    received_sample_datagram: false,
    publish_done_received: false,
  }
  ignore(handle_subscriber_notices(notices, state))
  let mut request_stream : Int64? = None
  for (purpose, stream) in opened {
    match purpose {
      Request(opened_request_id) if opened_request_id.to_uint64() == request_id =>
        request_stream = Some(stream)
      _ => ()
    }
  }
  let request_stream = request_stream.unwrap()
  let deadline = @env.now() + 30000
  while @env.now() < deadline {
    let event = client.next_event(100)
    match event {
      AllocationFailed => fail("transport allocation failed")
      _ => ()
    }
    let (notices, _) = @interop_runner.drive_probe_transport_event(
      driver, event,
    )
    if handle_subscriber_notices(notices, state) {
      return
    }
    match event {
      SendCompleted(stream, canceled) =>
        if canceled && stream.to_int64() == request_stream {
          fail("SUBSCRIBE send was canceled")
        }
      _ => ()
    }
  }
  fail(
    "timed out waiting for PUBLISH_DONE after \{state.received_objects} Objects",
  )
}
