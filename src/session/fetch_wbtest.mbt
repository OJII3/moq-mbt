///|
fn fetch_parameters(
  start : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
) -> Array[@protocol.MessageParameter] {
  let filter = if end.object == 0UL {
    @protocol.AbsoluteGroupRange(start.group, start.object, end.group)
  } else {
    AbsoluteRange(start.group, start.object, end.group, end.object - 1UL)
  }
  [LocationFilter(filter)]
}

///|
fn fetch_message(
  request_id : UInt64,
  track : @protocol.TrackName,
  start : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
) -> @protocol.FetchMessage {
  { request_id, track, parameters: fetch_parameters(start, end), }
}

///|
test "Standalone FETCH accepts data before its response and finishes after FIN" {
  let client = client_session_ready()
  let track = client_track(b"archive")
  let start = @protocol.FetchLocation::{ group: 2UL, object: 1UL, }
  let end_location = @protocol.FetchLocation::{ group: 3UL, object: 0UL, }
  let (request_id, actions) = client
    .fetch_track(track, start, end_location, [])
    .unwrap()
  assert_eq(request_id, RequestId(0UL))
  assert_eq(actions, [OpenStream(Bidirectional, Request(0UL))])
  let fetch = fetch_message(request_id.to_uint64(), track, start, end_location)
  assert_eq(
    client.receive(StreamOpened(Request(request_id), StreamId(20))),
    Ok([SendChunk(StreamId(20), @protocol.encode_fetch(fetch).unwrap())]),
  )

  let object = @protocol.FetchObject::{
    group_id: 2UL,
    subgroup_id: Some(0UL),
    object_id: 1UL,
    publisher_priority: 0,
    datagram_forwarding: false,
    properties: b"",
    payload: b"historical",
  }
  let data = @protocol.encode_fetch_header({
      request_id: request_id.to_uint64(),
    }) +
    @protocol.FetchDataEncoder::new(Ascending)
    .encode(FetchDataObject(object))
    .unwrap()
  assert_eq(
    client.receive(InboundStreamStarted(StreamId(30), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    client.receive(StreamData(StreamId(30), data[:1].to_owned())),
    Ok([]),
  )
  assert_eq(
    client.receive(StreamData(StreamId(30), data[1:2].to_owned())),
    Ok([]),
  )
  assert_eq(
    client.receive(StreamData(StreamId(30), data[2:].to_owned())),
    Ok([]),
  )
  assert_eq(client.take_notices(), [
    Fetch(FetchObjectReceivedNotice(request_id, object)),
  ])

  assert_eq(client.receive(InboundStreamFinished(StreamId(30))), Ok([]))

  let response = @protocol.FetchOkMessage::{
    end_of_track: 0,
    end_location,
    parameters: [],
    track_properties: b"",
  }
  assert_eq(
    client.receive(
      StreamData(StreamId(20), @protocol.encode_fetch_ok(response).unwrap()),
    ),
    Ok([SendFin(StreamId(20), b"")]),
  )
  assert_eq(client.take_notices(), [
    Fetch(LocalFetchAcceptedNotice(request_id, 20)),
    Fetch(LocalFetchResponseAcceptedNotice(request_id, 20, response)),
    Fetch(LocalFetchFinishedNotice(request_id)),
  ])
}

///|
test "peer Standalone FETCH is accepted and served on one data stream" {
  let server = client_session_ready()
  let track = client_track(b"archive")
  let start = @protocol.FetchLocation::{ group: 1UL, object: 0UL, }
  let end_location = @protocol.FetchLocation::{ group: 1UL, object: 3UL, }
  let fetch = fetch_message(1UL, track, start, end_location)
  assert_eq(
    server.receive(InboundStreamStarted(StreamId(20), Bidirectional)),
    Ok([]),
  )
  assert_eq(
    server.receive(
      StreamData(StreamId(20), @protocol.encode_fetch(fetch).unwrap()),
    ),
    Ok([]),
  )
  assert_eq(server.take_notices(), [
    Fetch(
      PeerFetchRequestedNotice(
        InboundRequest::new(1UL, 20),
        track,
        Resolved(start, end_location),
        fetch_parameters(start, end_location),
      ),
    ),
  ])

  let response = @protocol.FetchOkMessage::{
    end_of_track: 0,
    end_location: {
      group: end_location.group,
      object: end_location.object - 1UL,
    },
    parameters: [],
    track_properties: b"",
  }
  assert_eq(
    server.accept_fetch(InboundRequest::new(1UL, 20), response),
    Ok([
      SendChunk(StreamId(20), @protocol.encode_fetch_ok(response).unwrap()),
      OpenStream(Unidirectional, FetchData(1UL)),
    ]),
  )
  assert_eq(server.take_notices(), [
    Fetch(PeerFetchAcceptedNotice(InboundRequest::new(1UL, 20))),
  ])

  assert_eq(
    server.receive(StreamOpened(FetchData(1UL), StreamId(30))),
    Ok([
      SendChunk(
        StreamId(30),
        @protocol.encode_fetch_header({ request_id: 1UL, }),
      ),
    ]),
  )
  let object = @protocol.FetchObject::{
    group_id: 1UL,
    subgroup_id: Some(0UL),
    object_id: 0UL,
    publisher_priority: 0,
    datagram_forwarding: false,
    properties: b"",
    payload: b"object",
  }
  assert_eq(
    server.send_fetch_object(1UL, object),
    Ok([
      SendChunk(
        StreamId(30),
        @protocol.FetchDataEncoder::new(Ascending)
        .encode(FetchDataObject(object))
        .unwrap(),
      ),
    ]),
  )
  assert_eq(server.finish_fetch(1UL), Ok([SendFin(StreamId(30), b"")]))
}

///|
test "empty successful FETCH requires an empty data stream and request errors fail once" {
  let client = client_session_ready()
  let track = client_track(b"archive")
  let start = @protocol.FetchLocation::{ group: 0UL, object: 0UL, }
  let end_location = @protocol.FetchLocation::{ group: 0UL, object: 1UL, }
  let (request_id, _) = client
    .fetch_track(track, start, end_location, [])
    .unwrap()
  ignore(client.receive(StreamOpened(Request(request_id), StreamId(20))))
  ignore(client.take_notices())
  assert_eq(
    client.receive(InboundStreamStarted(StreamId(30), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    client.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_fetch_header({ request_id: request_id.to_uint64(), }),
      ),
    ),
    Ok([]),
  )
  assert_eq(client.receive(InboundStreamFinished(StreamId(30))), Ok([]))
  let response = @protocol.FetchOkMessage::{
    end_of_track: 1,
    end_location: { group: 0UL, object: 0UL, },
    parameters: [],
    track_properties: b"",
  }
  assert_eq(
    client.receive(
      StreamData(StreamId(20), @protocol.encode_fetch_ok(response).unwrap()),
    ),
    Ok([SendFin(StreamId(20), b"")]),
  )
  assert_eq(client.take_notices(), [
    Fetch(LocalFetchAcceptedNotice(request_id, 20)),
    Fetch(LocalFetchResponseAcceptedNotice(request_id, 20, response)),
    Fetch(LocalFetchEndOfTrackNotice(request_id)),
    Fetch(LocalFetchFinishedNotice(request_id)),
  ])

  let (failed_id, _) = client
    .fetch_track(track, start, end_location, [])
    .unwrap()
  ignore(client.receive(StreamOpened(Request(failed_id), StreamId(21))))
  ignore(client.take_notices())
  let error = @protocol.RequestErrorMessage::{
    code: 0x10UL,
    retry_interval: 0UL,
    reason: b"missing",
    redirect: b"",
  }
  assert_eq(
    client.receive(
      StreamData(StreamId(21), @protocol.encode_request_error(error).unwrap()),
    ),
    Ok([SendFin(StreamId(21), b"")]),
  )
  assert_eq(client.take_notices(), [
    Fetch(LocalFetchFailedNotice(failed_id, error)),
  ])

  assert_eq(client.receive(StreamData(StreamId(21), b"late")), Ok([]))
}

///|
test "FETCH priority updates are acknowledged, and rejected updates reset data" {
  let server = client_session_ready()
  let track = client_track(b"archive")
  let start = @protocol.FetchLocation::{ group: 0UL, object: 0UL, }
  let end_location = @protocol.FetchLocation::{ group: 0UL, object: 4UL, }
  let fetch = fetch_message(1UL, track, start, end_location)
  ignore(server.receive(InboundStreamStarted(StreamId(20), Bidirectional)))
  ignore(server.take_notices())
  ignore(
    server.receive(
      StreamData(StreamId(20), @protocol.encode_fetch(fetch).unwrap()),
    ),
  )
  ignore(server.take_notices())
  ignore(
    server
    .accept_fetch(InboundRequest::new(1UL, 20), {
      end_of_track: 0,
      end_location: { group: 0UL, object: 3UL, },
      parameters: [],
      track_properties: b"",
    })
    .unwrap(),
  )
  ignore(server.take_notices())
  ignore(server.receive(StreamOpened(FetchData(1UL), StreamId(30))))
  ignore(server.take_notices())

  let priority = @protocol.SubscriberPriority(2)
  let update = @protocol.RequestUpdateMessage::{
    request_id: 3UL,
    parameters: [priority],
  }
  assert_eq(
    server.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_request_update(update, FetchRequestStream).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(server.take_notices(), [
    Fetch(
      PeerFetchUpdateRequestedNotice(InboundRequestUpdate::new(1UL, 3UL, 20), [
        priority,
      ]),
    ),
  ])

  assert_eq(
    server.accept_fetch_update(InboundRequestUpdate::new(1UL, 3UL, 20)),
    Ok([
      SendChunk(
        StreamId(20),
        @protocol.encode_request_ok(
          { parameters: [], properties: b"", },
          RequestUpdate,
        ).unwrap(),
      ),
    ]),
  )

  let rejected_update = @protocol.RequestUpdateMessage::{
    request_id: 5UL,
    parameters: [priority],
  }
  assert_eq(
    server.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_request_update(rejected_update, FetchRequestStream).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(server.take_notices(), [
    Fetch(
      PeerFetchUpdateRequestedNotice(InboundRequestUpdate::new(1UL, 5UL, 20), [
        priority,
      ]),
    ),
  ])

  let error = @protocol.RequestErrorMessage::{
    code: 0x10UL,
    retry_interval: 0UL,
    reason: b"denied",
    redirect: b"",
  }
  assert_eq(
    server.reject_fetch_update(InboundRequestUpdate::new(1UL, 5UL, 20), error),
    Ok([
      SendChunk(StreamId(20), @protocol.encode_request_error(error).unwrap()),
      AbortSend(StreamId(30), error.code),
      SendFin(StreamId(20), b""),
    ]),
  )
  assert_eq(server.take_notices(), [
    Fetch(
      PeerFetchUpdateRejectedNotice(
        InboundRequestUpdate::new(1UL, 5UL, 20),
        error,
      ),
    ),
  ])
}

///|
test "FETCH response batch keeps rejected update actions and processes leftover frames after GOAWAY" {
  let server = client_session_ready()
  let track = client_track(b"archive")
  let start = @protocol.FetchLocation::{ group: 0UL, object: 0UL, }
  let end_location = @protocol.FetchLocation::{ group: 0UL, object: 4UL, }
  let fetch = fetch_message(1UL, track, start, end_location)
  ignore(server.receive(InboundStreamStarted(StreamId(20), Bidirectional)))
  ignore(server.take_notices())
  ignore(
    server.receive(
      StreamData(StreamId(20), @protocol.encode_fetch(fetch).unwrap()),
    ),
  )
  ignore(server.take_notices())
  ignore(
    server
    .accept_fetch(InboundRequest::new(1UL, 20), {
      end_of_track: 0,
      end_location: { group: 0UL, object: 3UL, },
      parameters: [],
      track_properties: b"",
    })
    .unwrap(),
  )
  ignore(server.take_notices())
  ignore(server.receive(StreamOpened(FetchData(1UL), StreamId(30))))
  ignore(server.take_notices())
  ignore(server.send_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap())
  ignore(server.take_notices())

  let first_update = @protocol.RequestUpdateMessage::{
    request_id: 3UL,
    parameters: [],
  }
  let second_update = @protocol.RequestUpdateMessage::{
    request_id: 5UL,
    parameters: [],
  }
  let batch = @protocol.encode_goaway({ uri: b"", timeout_ms: 0UL, }).unwrap() +
    @protocol.encode_request_update(first_update, FetchRequestStream).unwrap() +
    @protocol.encode_request_update(second_update, FetchRequestStream).unwrap()
  let error = @protocol.RequestErrorMessage::{
    code: 6UL,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  let error_bytes = @protocol.encode_request_error(error).unwrap()
  assert_eq(
    server.receive(StreamData(StreamId(20), batch)),
    Ok([
      SendChunk(StreamId(20), error_bytes),
      SendChunk(StreamId(20), error_bytes),
    ]),
  )
  assert_eq(server.take_notices(), [
    Lifecycle(RequestGoAwayReceivedNotice(1UL, StreamId(20), b"", 0UL)),
  ])
}

///|
test "cancel before stream-open ignores a late FETCH data header and bytes" {
  let client = client_session_ready()
  let track = client_track(b"archive")
  let start = @protocol.FetchLocation::{ group: 0UL, object: 0UL, }
  let end_location = @protocol.FetchLocation::{ group: 1UL, object: 0UL, }
  let (request_id, _) = client
    .fetch_track(track, start, end_location, [])
    .unwrap()
  assert_eq(client.cancel_fetch(request_id), Ok([]))
  assert_eq(client.take_notices(), [
    Fetch(LocalFetchCancelledNotice(request_id, 1UL)),
  ])

  assert_eq(
    client.receive(StreamOpened(Request(request_id), StreamId(20))),
    Ok([AbortSend(StreamId(20), 1UL), StopReceiving(StreamId(20), 1UL)]),
  )
  assert_eq(
    client.receive(InboundStreamStarted(StreamId(30), Unidirectional)),
    Ok([]),
  )
  assert_eq(
    client.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_fetch_header({ request_id: request_id.to_uint64(), }) +
        b"late bytes",
      ),
    ),
    Ok([]),
  )
  assert_eq(client.receive(InboundStreamFinished(StreamId(30))), Ok([]))
  assert_eq(client.cancel_request(request_id), Ok([]))
}

///|
test "FETCH data reset and GOAWAY each terminate pending requests once" {
  let client = client_session_ready()
  let track = client_track(b"archive")
  let start = @protocol.FetchLocation::{ group: 0UL, object: 0UL, }
  let end_location = @protocol.FetchLocation::{ group: 1UL, object: 0UL, }
  let (reset_id, _) = client
    .fetch_track(track, start, end_location, [])
    .unwrap()
  ignore(client.receive(StreamOpened(Request(reset_id), StreamId(20))))
  ignore(client.take_notices())
  ignore(client.receive(InboundStreamStarted(StreamId(30), Unidirectional)))
  ignore(client.take_notices())
  ignore(
    client.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_fetch_header({ request_id: reset_id.to_uint64(), }),
      ),
    ),
  )
  ignore(client.take_notices())
  assert_eq(
    client.receive(StreamReset(StreamId(30), 7UL)),
    Ok([SendFin(StreamId(20), b"")]),
  )
  assert_eq(client.take_notices(), [
    Fetch(LocalFetchResetNotice(reset_id, 30, 7UL)),
  ])

  assert_eq(client.receive(StreamReset(StreamId(30), 7UL)), Ok([]))

  let (goaway_id, _) = client
    .fetch_track(track, start, end_location, [])
    .unwrap()
  ignore(client.receive(StreamOpened(Request(goaway_id), StreamId(21))))
  ignore(client.take_notices())
  assert_eq(
    client.receive(
      StreamData(StreamId(11), client_goaway_control(0UL, 0UL, b"")),
    ),
    Ok([]),
  )
  assert_eq(client.take_notices(), [
    Control(
      ControlMessageReceivedNotice(GoAway({ uri: b"", timeout_ms: 0UL, })),
    ),
    Control(ControlGoAwayReceivedNotice(b"", 0UL)),
  ])
}

///|
test "concurrent FETCH requests route independent data streams and local updates" {
  let client = client_session_ready()
  let track = client_track(b"archive")
  let start = @protocol.FetchLocation::{ group: 0UL, object: 0UL, }
  let end_location = @protocol.FetchLocation::{ group: 4UL, object: 0UL, }
  let (first_id, _) = client
    .fetch_track(track, start, end_location, [])
    .unwrap()
  let (second_id, _) = client
    .fetch_track(track, start, end_location, [])
    .unwrap()
  ignore(client.receive(StreamOpened(Request(first_id), StreamId(20))))
  ignore(client.take_notices())
  ignore(client.receive(StreamOpened(Request(second_id), StreamId(22))))
  ignore(client.take_notices())

  let first_object = @protocol.FetchObject::{
    group_id: 1UL,
    subgroup_id: Some(0UL),
    object_id: 0UL,
    publisher_priority: 1,
    datagram_forwarding: false,
    properties: b"",
    payload: b"first",
  }
  let second_object = @protocol.FetchObject::{
    group_id: 2UL,
    subgroup_id: Some(0UL),
    object_id: 0UL,
    publisher_priority: 1,
    datagram_forwarding: false,
    properties: b"",
    payload: b"second",
  }
  ignore(client.receive(InboundStreamStarted(StreamId(30), Unidirectional)))
  ignore(client.take_notices())
  ignore(client.receive(InboundStreamStarted(StreamId(32), Unidirectional)))
  ignore(client.take_notices())
  assert_eq(
    client.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_fetch_header({ request_id: first_id.to_uint64(), }) +
        @protocol.FetchDataEncoder::new(Ascending)
        .encode(FetchDataObject(first_object))
        .unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(client.take_notices(), [
    Fetch(FetchObjectReceivedNotice(first_id, first_object)),
  ])

  assert_eq(
    client.receive(
      StreamData(
        StreamId(32),
        @protocol.encode_fetch_header({ request_id: second_id.to_uint64(), }) +
        @protocol.FetchDataEncoder::new(Ascending)
        .encode(FetchDataObject(second_object))
        .unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(client.take_notices(), [
    Fetch(FetchObjectReceivedNotice(second_id, second_object)),
  ])

  let response = @protocol.FetchOkMessage::{
    end_of_track: 0,
    end_location,
    parameters: [],
    track_properties: b"",
  }
  ignore(
    client.receive(
      StreamData(StreamId(20), @protocol.encode_fetch_ok(response).unwrap()),
    ),
  )
  ignore(client.take_notices())
  ignore(
    client.receive(
      StreamData(StreamId(22), @protocol.encode_fetch_ok(response).unwrap()),
    ),
  )
  ignore(client.take_notices())

  let priority = @protocol.SubscriberPriority(1)
  let authorization = @protocol.AuthorizationToken(UseValue(7, b"x"))
  assert_eq(
    client.update_fetch(first_id, [authorization, priority]),
    Ok(
      (
        4UL,
        [
          SendChunk(
            StreamId(20),
            @protocol.encode_request_update(
              { request_id: 4UL, parameters: [authorization, priority], },
              FetchRequestStream,
            ).unwrap(),
          ),
        ],
      ),
    ),
  )
  let update_ok = @protocol.RequestOkMessage::{
    parameters: [],
    properties: b"",
  }
  assert_eq(
    client.receive(
      StreamData(
        StreamId(20),
        @protocol.encode_request_ok(update_ok, FetchUpdate).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(client.take_notices(), [
    Fetch(LocalFetchUpdateAcceptedNotice(first_id, 4UL, update_ok)),
  ])
}

///|
test "peer FETCH can be rejected before opening its data stream" {
  let server = client_session_ready()
  let track = client_track(b"archive")
  let start = @protocol.FetchLocation::{ group: 0UL, object: 0UL, }
  let end_location = @protocol.FetchLocation::{ group: 0UL, object: 1UL, }
  let fetch = fetch_message(1UL, track, start, end_location)
  ignore(server.receive(InboundStreamStarted(StreamId(20), Bidirectional)))
  ignore(server.take_notices())
  ignore(
    server.receive(
      StreamData(StreamId(20), @protocol.encode_fetch(fetch).unwrap()),
    ),
  )
  ignore(server.take_notices())
  let error = @protocol.RequestErrorMessage::{
    code: 0x10UL,
    retry_interval: 0UL,
    reason: b"unavailable",
    redirect: b"",
  }
  assert_eq(
    server.reject_fetch(InboundRequest::new(1UL, 20), error),
    Ok([SendFin(StreamId(20), @protocol.encode_request_error(error).unwrap())]),
  )
  assert_eq(server.take_notices(), [
    Fetch(PeerFetchRejectedNotice(InboundRequest::new(1UL, 20), error)),
  ])
}

///|
test "completed, failed, and peer FETCH close request stream local send once" {
  let client = client_session_ready()
  let track = client_track(b"archive")
  let start = @protocol.FetchLocation::{ group: 0UL, object: 0UL, }
  let end_location = @protocol.FetchLocation::{ group: 1UL, object: 0UL, }

  let (completed_id, _) = client
    .fetch_track(track, start, end_location, [])
    .unwrap()
  ignore(client.receive(StreamOpened(Request(completed_id), StreamId(20))))
  ignore(client.take_notices())
  let response = @protocol.FetchOkMessage::{
    end_of_track: 0,
    end_location,
    parameters: [],
    track_properties: b"",
  }
  assert_eq(
    client.receive(
      StreamData(StreamId(20), @protocol.encode_fetch_ok(response).unwrap()),
    ),
    Ok([]),
  )
  assert_eq(client.take_notices(), [
    Fetch(LocalFetchAcceptedNotice(completed_id, 20)),
    Fetch(LocalFetchResponseAcceptedNotice(completed_id, 20, response)),
  ])

  ignore(client.receive(InboundStreamStarted(StreamId(30), Unidirectional)))
  ignore(client.take_notices())
  assert_eq(
    client.receive(
      StreamData(
        StreamId(30),
        @protocol.encode_fetch_header({ request_id: completed_id.to_uint64(), }),
      ),
    ),
    Ok([]),
  )
  assert_eq(
    client.receive(InboundStreamFinished(StreamId(30))),
    Ok([SendFin(StreamId(20), b"")]),
  )
  assert_eq(client.take_notices(), [
    Fetch(LocalFetchFinishedNotice(completed_id)),
  ])

  assert_eq(client.receive(InboundStreamFinished(StreamId(20))), Ok([]))
  assert_eq(client.cancel_fetch(completed_id), Ok([]))
  assert_eq(client.receive(SendCompleted(StreamId(20), Sent)), Ok([]))
  assert_eq(client.take_notices(), [Stream(StreamSendFinishedNotice(20, Sent))])

  let (failed_id, _) = client
    .fetch_track(track, start, end_location, [])
    .unwrap()
  ignore(client.receive(StreamOpened(Request(failed_id), StreamId(22))))
  ignore(client.take_notices())
  let error = @protocol.RequestErrorMessage::{
    code: 0x10UL,
    retry_interval: 0UL,
    reason: b"not found",
    redirect: b"",
  }
  assert_eq(
    client.receive(
      StreamData(StreamId(22), @protocol.encode_request_error(error).unwrap()),
    ),
    Ok([SendFin(StreamId(22), b"")]),
  )
  assert_eq(client.take_notices(), [
    Fetch(LocalFetchFailedNotice(failed_id, error)),
  ])

  assert_eq(client.receive(InboundStreamFinished(StreamId(22))), Ok([]))
  assert_eq(client.cancel_fetch(failed_id), Ok([]))

  let (cancelled_id, _) = client
    .fetch_track(track, start, end_location, [])
    .unwrap()
  ignore(client.receive(StreamOpened(Request(cancelled_id), StreamId(24))))
  ignore(client.take_notices())
  assert_eq(
    client.cancel_fetch(cancelled_id),
    Ok([AbortSend(StreamId(24), 1UL), StopReceiving(StreamId(24), 1UL)]),
  )
  assert_eq(client.take_notices(), [
    Fetch(LocalFetchCancelledNotice(cancelled_id, 1UL)),
  ])

  assert_eq(client.receive(SendCompleted(StreamId(24), Sent)), Ok([]))

  let server = client_session_ready()
  let peer_fetch = fetch_message(1UL, track, start, end_location)
  ignore(server.receive(InboundStreamStarted(StreamId(40), Bidirectional)))
  ignore(server.take_notices())
  ignore(
    server.receive(
      StreamData(StreamId(40), @protocol.encode_fetch(peer_fetch).unwrap()),
    ),
  )
  ignore(server.take_notices())
  ignore(server.accept_fetch(InboundRequest::new(1UL, 40), response).unwrap())
  ignore(server.take_notices())
  ignore(server.receive(StreamOpened(FetchData(1UL), StreamId(50))))
  ignore(server.take_notices())
  assert_eq(server.receive(SendCompleted(StreamId(50), Sent)), Ok([]))
  assert_eq(server.take_notices(), [Stream(StreamSendFinishedNotice(50, Sent))])

  assert_eq(server.finish_fetch(1UL), Ok([SendFin(StreamId(50), b"")]))
  assert_eq(
    server.receive(SendCompleted(StreamId(50), Sent)),
    Ok([SendFin(StreamId(40), b"")]),
  )
  assert_eq(server.take_notices(), [
    Stream(StreamSendFinishedNotice(50, Sent)),
    Fetch(PeerFetchFinishedNotice(RequestId(1UL))),
  ])

  assert_eq(server.receive(SendCompleted(StreamId(40), Sent)), Ok([]))
  assert_eq(server.take_notices(), [Stream(StreamSendFinishedNotice(40, Sent))])
}

///|
fn accepted_peer_fetch_before_data_stream() -> Session raise {
  let server = client_session_ready()
  let track = client_track(b"archive")
  let start = @protocol.FetchLocation::{ group: 1UL, object: 0UL, }
  let end_location = @protocol.FetchLocation::{ group: 1UL, object: 3UL, }
  let fetch = fetch_message(1UL, track, start, end_location)
  assert_eq(
    server.receive(InboundStreamStarted(StreamId(20), Bidirectional)),
    Ok([]),
  )
  assert_eq(
    server.receive(
      StreamData(StreamId(20), @protocol.encode_fetch(fetch).unwrap()),
    ),
    Ok([]),
  )
  ignore(server.take_notices())
  let response = @protocol.FetchOkMessage::{
    end_of_track: 0,
    end_location: { group: 1UL, object: 2UL, },
    parameters: [],
    track_properties: b"",
  }
  assert_eq(
    server.accept_fetch(InboundRequest::new(1UL, 20), response),
    Ok([
      SendChunk(StreamId(20), @protocol.encode_fetch_ok(response).unwrap()),
      OpenStream(Unidirectional, FetchData(1UL)),
    ]),
  )
  ignore(server.take_notices())
  server
}

///|
test "terminal standalone peer FETCH aborts a late data stream open" {
  let reset = accepted_peer_fetch_before_data_stream()
  assert_eq(
    reset.receive(StreamReset(StreamId(20), 7UL)),
    Ok([AbortSend(StreamId(20), 7UL)]),
  )
  assert_eq(reset.take_notices(), [
    Fetch(PeerFetchCancelledNotice(InboundRequest::new(1UL, 20), 7UL)),
  ])
  assert_eq(
    reset.receive(StreamOpened(FetchData(1UL), StreamId(30))),
    Ok([AbortSend(StreamId(30), 7UL)]),
  )
  assert_eq(reset.state(), Active)

  let cancelled = accepted_peer_fetch_before_data_stream()
  assert_eq(
    cancelled.cancel_request(RequestId(1UL)),
    Ok([AbortSend(StreamId(20), 1UL), StopReceiving(StreamId(20), 1UL)]),
  )
  assert_eq(cancelled.take_notices(), [
    Fetch(PeerFetchCancelledNotice(InboundRequest::new(1UL, 20), 1UL)),
  ])
  assert_eq(
    cancelled.receive(StreamOpened(FetchData(1UL), StreamId(30))),
    Ok([AbortSend(StreamId(30), 1UL)]),
  )
  assert_eq(cancelled.state(), Active)
}

///|
test "FETCH inclusive end at max object does not include the next group" {
  let server = client_session_ready()
  let track = client_track(b"archive")
  let start = @protocol.FetchLocation::{ group: 1UL, object: 0UL, }
  let end_location = @protocol.FetchLocation::{ group: 2UL, object: 0UL, }
  let fetch = fetch_message(1UL, track, start, end_location)
  ignore(server.receive(InboundStreamStarted(StreamId(20), Bidirectional)))
  ignore(server.take_notices())
  assert_eq(
    server.receive(
      StreamData(StreamId(20), @protocol.encode_fetch(fetch).unwrap()),
    ),
    Ok([]),
  )
  ignore(server.take_notices())
  let response = @protocol.FetchOkMessage::{
    end_of_track: 0,
    end_location: { group: 1UL, object: 0xffffffffffffffffUL, },
    parameters: [],
    track_properties: b"",
  }
  assert_true(
    server.accept_fetch(InboundRequest::new(1UL, 20), response) is Ok(_),
  )
  ignore(server.take_notices())
  ignore(server.receive(StreamOpened(FetchData(1UL), StreamId(30))).unwrap())
  ignore(server.take_notices())
  let object = @protocol.FetchObject::{
    group_id: 1UL,
    subgroup_id: Some(0UL),
    object_id: 0UL,
    publisher_priority: 0,
    datagram_forwarding: false,
    properties: b"",
    payload: b"in",
  }
  assert_true(server.send_fetch_object(1UL, object) is Ok(_))
  assert_eq(
    server.send_fetch_object(1UL, { ..object, group_id: 2UL, }),
    Err(InvalidFetchRange),
  )
}

///|
test "peer standalone FETCH sends a range end marker and finishes" {
  let server = client_session_ready()
  let track = client_track(b"archive")
  let start = @protocol.FetchLocation::{ group: 1UL, object: 0UL, }
  let end_location = @protocol.FetchLocation::{ group: 1UL, object: 3UL, }
  let fetch = fetch_message(1UL, track, start, end_location)
  assert_eq(
    server.receive(InboundStreamStarted(StreamId(20), Bidirectional)),
    Ok([]),
  )
  assert_eq(
    server.receive(
      StreamData(StreamId(20), @protocol.encode_fetch(fetch).unwrap()),
    ),
    Ok([]),
  )
  ignore(server.take_notices())
  let response = @protocol.FetchOkMessage::{
    end_of_track: 0,
    end_location: { group: 1UL, object: 2UL, },
    parameters: [],
    track_properties: b"",
  }
  ignore(server.accept_fetch(InboundRequest::new(1UL, 20), response).unwrap())
  ignore(server.take_notices())
  assert_eq(
    server.receive(StreamOpened(FetchData(1UL), StreamId(30))),
    Ok([
      SendChunk(
        StreamId(30),
        @protocol.encode_fetch_header({ request_id: 1UL, }),
      ),
    ]),
  )
  let marker = @protocol.FetchRangeEnd::{
    group_id: 1UL,
    object_id: 2UL,
    kind: EndOfNonExistentRange,
  }
  assert_eq(
    server.send_fetch_range_end(RequestId(1UL), marker),
    Ok([
      SendChunk(
        StreamId(30),
        @protocol.FetchDataEncoder::new(Ascending)
        .encode(FetchDataRangeEnd(marker))
        .unwrap(),
      ),
    ]),
  )
  assert_eq(
    server.send_fetch_range_end(RequestId(1UL), { ..marker, group_id: 2UL, }),
    Err(InvalidFetchRange),
  )
  assert_eq(
    server.finish_fetch(RequestId(1UL)),
    Ok([SendFin(StreamId(30), b"")]),
  )
  assert_eq(
    server.send_fetch_range_end(RequestId(1UL), marker),
    Err(UnknownStream),
  )
}

///|
test "FETCH_OK End Location must not precede the Start Location" {
  let server = client_session_ready()
  let track = client_track(b"archive")
  let start = @protocol.FetchLocation::{ group: 0UL, object: 2UL, }
  let end_location = @protocol.FetchLocation::{ group: 0UL, object: 4UL, }
  let fetch = fetch_message(1UL, track, start, end_location)
  ignore(server.receive(InboundStreamStarted(StreamId(20), Bidirectional)))
  ignore(server.take_notices())
  ignore(
    server.receive(
      StreamData(StreamId(20), @protocol.encode_fetch(fetch).unwrap()),
    ),
  )
  ignore(server.take_notices())
  assert_eq(
    server.accept_fetch(InboundRequest::new(1UL, 20), {
      end_of_track: 0,
      end_location: { group: 0UL, object: 1UL, },
      parameters: [],
      track_properties: b"",
    }),
    Err(InvalidFetchRange),
  )
  assert_true(
    server.accept_fetch(InboundRequest::new(1UL, 20), {
      end_of_track: 0,
      end_location: { group: 0UL, object: 2UL, },
      parameters: [],
      track_properties: b"",
    })
    is Ok(_),
  )
}

///|
test "client rejects a FETCH_OK End Location smaller than the Start Location" {
  let client = client_session_ready()
  let track = client_track(b"archive")
  let start = @protocol.FetchLocation::{ group: 0UL, object: 2UL, }
  let end_location = @protocol.FetchLocation::{ group: 0UL, object: 4UL, }
  let (request_id, _) = client
    .fetch_track(track, start, end_location, [])
    .unwrap()
  ignore(client.receive(StreamOpened(Request(request_id), StreamId(20))))
  ignore(client.take_notices())
  let response = @protocol.FetchOkMessage::{
    end_of_track: 0,
    end_location: { group: 0UL, object: 1UL, },
    parameters: [],
    track_properties: b"",
  }
  assert_eq(
    client.receive(
      StreamData(StreamId(20), @protocol.encode_fetch_ok(response).unwrap()),
    ),
    Ok([CloseConnection(3UL, b"")]),
  )
}

///|
test "FETCH data stream FIN prevents another stream for the same request" {
  let client = client_session_ready()
  let track = client_track(b"archive")
  let (request_id, _) = client
    .fetch_track(
      track,
      { group: 0UL, object: 0UL, },
      { group: 1UL, object: 0UL, },
      [],
    )
    .unwrap()
  ignore(client.receive(StreamOpened(Request(request_id), StreamId(20))))
  ignore(client.take_notices())
  ignore(client.receive(InboundStreamStarted(StreamId(30), Unidirectional)))
  ignore(client.take_notices())
  let header = @protocol.encode_fetch_header({
    request_id: request_id.to_uint64(),
  })
  assert_eq(client.receive(StreamData(StreamId(30), header)), Ok([]))
  assert_eq(client.receive(InboundStreamFinished(StreamId(30))), Ok([]))

  ignore(client.receive(InboundStreamStarted(StreamId(32), Unidirectional)))
  ignore(client.take_notices())
  ignore(client.receive(StreamData(StreamId(32), header)))
  ignore(client.take_notices())
  assert_eq(client.state(), Closed)
}

///|
fn peer_fetch_publisher(largest : (UInt64, UInt64)?) -> Session raise {
  let publisher = publisher_announced()
  match largest {
    Some((group_id, object_id)) =>
      ignore(
        publisher
        .set_largest_published_location(RequestId(0UL), group_id, object_id)
        .unwrap(),
      )
    None => ()
  }
  publisher
}

///|
fn peer_fetch_parameters(
  filter : @protocol.LocationFilter,
) -> Array[@protocol.MessageParameter] {
  [LocationFilter(filter)]
}

///|
fn start_peer_fetch_stream(publisher : Session, stream : Int64) -> Unit {
  ignore(
    publisher
    .receive(InboundStreamStarted(StreamId(stream), Bidirectional))
    .unwrap(),
  )
  ignore(publisher.take_notices())
}

///|
fn receive_peer_fetch(
  publisher : Session,
  request_id : UInt64,
  stream : Int64,
  filter : @protocol.LocationFilter,
) -> Array[SessionNotice] raise {
  let fetch = @protocol.FetchMessage::{
    request_id,
    track: publisher_track(),
    parameters: peer_fetch_parameters(filter),
  }
  assert_eq(
    publisher.receive(
      StreamData(StreamId(stream), @protocol.encode_fetch(fetch).unwrap()),
    ),
    Ok([]),
  )
  publisher.take_notices()
}

///|
test "peer FETCH RelativeStart resolves against the largest published location" {
  let publisher = peer_fetch_publisher(Some((2UL, 3UL)))
  start_peer_fetch_stream(publisher, 60)
  let notices = receive_peer_fetch(publisher, 1UL, 60, RelativeStart(1UL))
  assert_eq(notices, [
    Fetch(
      PeerFetchRequestedNotice(
        InboundRequest::new(1UL, 60),
        publisher_track(),
        Resolved({ group: 2UL, object: 0UL, }, { group: 2UL, object: 4UL, }),
        peer_fetch_parameters(RelativeStart(1UL)),
      ),
    ),
  ])
  start_peer_fetch_stream(publisher, 62)
  let notices = receive_peer_fetch(publisher, 3UL, 62, RelativeStart(2UL))
  assert_eq(notices, [
    Fetch(
      PeerFetchRequestedNotice(
        InboundRequest::new(3UL, 62),
        publisher_track(),
        Resolved({ group: 1UL, object: 0UL, }, { group: 2UL, object: 4UL, }),
        peer_fetch_parameters(RelativeStart(2UL)),
      ),
    ),
  ])
}

///|
test "peer FETCH RelativeStart(0) and NextObject reject as invalid ranges" {
  let publisher = peer_fetch_publisher(Some((2UL, 3UL)))
  let error = @protocol.RequestErrorMessage::{
    code: 0x11UL,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  let error_bytes = @protocol.encode_request_error(error).unwrap()
  start_peer_fetch_stream(publisher, 60)
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(60),
        @protocol.encode_fetch({
          request_id: 1UL,
          track: publisher_track(),
          parameters: peer_fetch_parameters(RelativeStart(0UL)),
        }).unwrap(),
      ),
    ),
    Ok([SendFin(StreamId(60), error_bytes)]),
  )
  assert_eq(publisher.take_notices(), [
    Fetch(PeerFetchRejectedNotice(InboundRequest::new(1UL, 60), error)),
  ])
  start_peer_fetch_stream(publisher, 62)
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(62),
        @protocol.encode_fetch({
          request_id: 3UL,
          track: publisher_track(),
          parameters: peer_fetch_parameters(NextObject),
        }).unwrap(),
      ),
    ),
    Ok([SendFin(StreamId(62), error_bytes)]),
  )
  assert_eq(publisher.take_notices(), [
    Fetch(PeerFetchRejectedNotice(InboundRequest::new(3UL, 62), error)),
  ])
}

///|
test "peer FETCH relative filters reject without a largest published location" {
  let publisher = peer_fetch_publisher(None)
  let error = @protocol.RequestErrorMessage::{
    code: 0x11UL,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  let error_bytes = @protocol.encode_request_error(error).unwrap()
  start_peer_fetch_stream(publisher, 60)
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(60),
        @protocol.encode_fetch({
          request_id: 1UL,
          track: publisher_track(),
          parameters: peer_fetch_parameters(RelativeStart(1UL)),
        }).unwrap(),
      ),
    ),
    Ok([SendFin(StreamId(60), error_bytes)]),
  )
  assert_eq(publisher.take_notices(), [
    Fetch(PeerFetchRejectedNotice(InboundRequest::new(1UL, 60), error)),
  ])
  start_peer_fetch_stream(publisher, 62)
  assert_eq(
    publisher.receive(
      StreamData(
        StreamId(62),
        @protocol.encode_fetch({
          request_id: 3UL,
          track: publisher_track(),
          parameters: peer_fetch_parameters(NextObject),
        }).unwrap(),
      ),
    ),
    Ok([SendFin(StreamId(62), error_bytes)]),
  )
  assert_eq(publisher.take_notices(), [
    Fetch(PeerFetchRejectedNotice(InboundRequest::new(3UL, 62), error)),
  ])
}

///|
test "peer FETCH relative filters stay open without a local publisher" {
  let client = client_session_ready()
  let track = client_track(b"relay")
  let parameters = peer_fetch_parameters(RelativeStart(1UL))
  ignore(client.receive(InboundStreamStarted(StreamId(60), Bidirectional)))
  ignore(client.take_notices())
  assert_eq(
    client.receive(
      StreamData(
        StreamId(60),
        @protocol.encode_fetch({ request_id: 1UL, track, parameters, }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(client.take_notices(), [
    Fetch(
      PeerFetchRequestedNotice(
        InboundRequest::new(1UL, 60),
        track,
        Unresolved,
        parameters,
      ),
    ),
  ])
  let next_parameters = peer_fetch_parameters(NextObject)
  ignore(client.receive(InboundStreamStarted(StreamId(62), Bidirectional)))
  ignore(client.take_notices())
  assert_eq(
    client.receive(
      StreamData(
        StreamId(62),
        @protocol.encode_fetch({
          request_id: 3UL,
          track,
          parameters: next_parameters,
        }).unwrap(),
      ),
    ),
    Ok([]),
  )
  assert_eq(client.take_notices(), [
    Fetch(
      PeerFetchRequestedNotice(
        InboundRequest::new(3UL, 62),
        track,
        Unresolved,
        next_parameters,
      ),
    ),
  ])
}

///|
test "inbound FETCH updates queue FIFO and honor MAX_REQUEST_UPDATES" {
  let server = client_session_ready(config={
    ..SessionConfig::default(),
    max_request_updates: 2UL,
  })
  let track = client_track(b"archive")
  let start = @protocol.FetchLocation::{ group: 0UL, object: 0UL, }
  let end_location = @protocol.FetchLocation::{ group: 0UL, object: 4UL, }
  let fetch = fetch_message(1UL, track, start, end_location)
  ignore(server.receive(InboundStreamStarted(StreamId(20), Bidirectional)))
  ignore(server.take_notices())
  ignore(
    server.receive(
      StreamData(StreamId(20), @protocol.encode_fetch(fetch).unwrap()),
    ),
  )
  ignore(server.take_notices())
  ignore(
    server
    .accept_fetch(InboundRequest::new(1UL, 20), {
      end_of_track: 0,
      end_location: { group: 0UL, object: 3UL, },
      parameters: [],
      track_properties: b"",
    })
    .unwrap(),
  )
  ignore(server.take_notices())
  ignore(server.receive(StreamOpened(FetchData(1UL), StreamId(30))))
  ignore(server.take_notices())
  let p1 = @protocol.SubscriberPriority(1)
  let p2 = @protocol.SubscriberPriority(2)
  let p3 = @protocol.SubscriberPriority(3)
  let u1 = @protocol.encode_request_update(
    { request_id: 3UL, parameters: [p1], },
    FetchRequestStream,
  ).unwrap()
  let u2 = @protocol.encode_request_update(
    { request_id: 5UL, parameters: [p2], },
    FetchRequestStream,
  ).unwrap()
  let u3 = @protocol.encode_request_update(
    { request_id: 7UL, parameters: [p3], },
    FetchRequestStream,
  ).unwrap()
  assert_eq(server.receive(StreamData(StreamId(20), u1)), Ok([]))
  ignore(server.take_notices())
  assert_eq(server.receive(StreamData(StreamId(20), u2)), Ok([]))
  ignore(server.take_notices())
  let accepted = server
    .accept_fetch_update(InboundRequestUpdate::new(1UL, 3UL, 20))
    .unwrap()
  assert_eq(accepted.length(), 1)
  ignore(server.take_notices())
  assert_eq(server.receive(StreamData(StreamId(20), u3)), Ok([]))
  ignore(server.take_notices())
  let u4 = @protocol.encode_request_update(
    { request_id: 9UL, parameters: [], },
    FetchRequestStream,
  ).unwrap()
  assert_eq(
    server.receive(StreamData(StreamId(20), u4)),
    Ok([CloseConnection(0x1BUL, b"")]),
  )
  assert_eq(server.take_notices(), [
    Lifecycle(SessionEndedNotice(Local(0x1BUL, b""))),
  ])
  assert_eq(server.state(), Closed)
}

///|
test "rejecting a queued FETCH update clears all pending peer update IDs" {
  let server = client_session_ready(config={
    ..SessionConfig::default(),
    max_request_updates: 2UL,
  })
  let track = client_track(b"archive")
  let start = @protocol.FetchLocation::{ group: 0UL, object: 0UL, }
  let end_location = @protocol.FetchLocation::{ group: 0UL, object: 4UL, }
  let fetch = fetch_message(1UL, track, start, end_location)
  ignore(server.receive(InboundStreamStarted(StreamId(20), Bidirectional)))
  ignore(server.take_notices())
  ignore(
    server.receive(
      StreamData(StreamId(20), @protocol.encode_fetch(fetch).unwrap()),
    ),
  )
  ignore(server.take_notices())
  ignore(
    server
    .accept_fetch(InboundRequest::new(1UL, 20), {
      end_of_track: 0,
      end_location: { group: 0UL, object: 3UL, },
      parameters: [],
      track_properties: b"",
    })
    .unwrap(),
  )
  ignore(server.take_notices())
  ignore(server.receive(StreamOpened(FetchData(1UL), StreamId(30))))
  ignore(server.take_notices())
  let u1 = @protocol.encode_request_update(
    { request_id: 3UL, parameters: [], },
    FetchRequestStream,
  ).unwrap()
  let u2 = @protocol.encode_request_update(
    { request_id: 5UL, parameters: [], },
    FetchRequestStream,
  ).unwrap()
  assert_eq(server.receive(StreamData(StreamId(20), u1)), Ok([]))
  ignore(server.take_notices())
  assert_eq(server.receive(StreamData(StreamId(20), u2)), Ok([]))
  ignore(server.take_notices())
  let error = @protocol.RequestErrorMessage::{
    code: 0x10UL,
    retry_interval: 0UL,
    reason: b"denied",
    redirect: b"",
  }
  let actions = server
    .reject_fetch_update(InboundRequestUpdate::new(1UL, 3UL, 20), error)
    .unwrap()
  assert_eq(
    actions[0],
    SendChunk(StreamId(20), @protocol.encode_request_error(error).unwrap()),
  )
  assert_true(actions.contains(AbortSend(StreamId(30), error.code)))
  assert_eq(server.state(), Active)
  assert_true(server.requests.peer_update_ids.is_empty())
  assert_eq(server.requests.peer_update_id_history, [
    RequestId(3UL),
    RequestId(5UL),
  ])
  ignore(server.receive(InboundStreamStarted(StreamId(22), Bidirectional)))
  ignore(server.take_notices())
  ignore(
    server.receive(
      StreamData(
        StreamId(22),
        @protocol.encode_fetch(fetch_message(7UL, track, start, end_location)).unwrap(),
      ),
    ),
  )
  ignore(server.take_notices())
  ignore(
    server
    .accept_fetch(InboundRequest::new(7UL, 22), {
      end_of_track: 0,
      end_location: { group: 0UL, object: 3UL, },
      parameters: [],
      track_properties: b"",
    })
    .unwrap(),
  )
  ignore(server.take_notices())
  ignore(server.receive(StreamOpened(FetchData(7UL), StreamId(32))))
  ignore(server.take_notices())
  let reuse = @protocol.encode_request_update(
    { request_id: 3UL, parameters: [], },
    FetchRequestStream,
  ).unwrap()
  assert_eq(
    server.receive(StreamData(StreamId(22), reuse)),
    Ok([CloseConnection(4UL, b"")]),
  )
}

///|
test "accepting a FETCH update with a stale update ID is a local state error" {
  let server = client_session_ready()
  let track = client_track(b"archive")
  let start = @protocol.FetchLocation::{ group: 0UL, object: 0UL, }
  let end_location = @protocol.FetchLocation::{ group: 0UL, object: 4UL, }
  let fetch = fetch_message(1UL, track, start, end_location)
  ignore(server.receive(InboundStreamStarted(StreamId(20), Bidirectional)))
  ignore(server.take_notices())
  ignore(
    server.receive(
      StreamData(StreamId(20), @protocol.encode_fetch(fetch).unwrap()),
    ),
  )
  ignore(server.take_notices())
  ignore(
    server
    .accept_fetch(InboundRequest::new(1UL, 20), {
      end_of_track: 0,
      end_location: { group: 0UL, object: 3UL, },
      parameters: [],
      track_properties: b"",
    })
    .unwrap(),
  )
  ignore(server.take_notices())
  ignore(server.receive(StreamOpened(FetchData(1UL), StreamId(30))))
  ignore(server.take_notices())
  assert_eq(
    server.accept_fetch_update(InboundRequestUpdate::new(1UL, 3UL, 20)),
    Err(RequestUpdatePending),
  )
  assert_eq(server.state(), Active)
  let u1 = @protocol.encode_request_update(
    { request_id: 3UL, parameters: [], },
    FetchRequestStream,
  ).unwrap()
  let u2 = @protocol.encode_request_update(
    { request_id: 5UL, parameters: [], },
    FetchRequestStream,
  ).unwrap()
  assert_eq(server.receive(StreamData(StreamId(20), u1)), Ok([]))
  ignore(server.take_notices())
  assert_eq(server.receive(StreamData(StreamId(20), u2)), Ok([]))
  ignore(server.take_notices())
  assert_eq(
    server.accept_fetch_update(InboundRequestUpdate::new(1UL, 5UL, 20)),
    Err(RequestUpdatePending),
  )
  assert_eq(server.state(), Active)
  let accepted = server
    .accept_fetch_update(InboundRequestUpdate::new(1UL, 3UL, 20))
    .unwrap()
  assert_eq(accepted.length(), 1)
  ignore(server.take_notices())
  assert_eq(
    server.accept_fetch_update(InboundRequestUpdate::new(1UL, 3UL, 20)),
    Err(RequestUpdatePending),
  )
  assert_eq(server.state(), Active)
}
