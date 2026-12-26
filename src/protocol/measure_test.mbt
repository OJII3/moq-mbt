///|
fn sample_track() -> @protocol.TrackName {
  { namespace_fields: [b"demo", b"camera"], name: b"video", }
}

///|
fn sample_namespace() -> @protocol.TrackNamespace {
  { fields: [b"demo", b"camera"], }
}

///|
fn range_filter(
  set_id : Byte?,
  property_type : UInt64?,
  ranges : Array[@protocol.PropertyRange],
) -> @protocol.RangeFilter {
  { set_id, property_type, ranges, }
}

///|
test "encoded_size matches encoded length for track names and namespaces" {
  let track = sample_track()
  let subscribe = @protocol.encode_subscribe({
    request_id: 130,
    track,
    parameters: [],
  }).unwrap()
  let expected_subscribe = @protocol.encode_vi64(3).length() +
    2 +
    @protocol.encode_vi64(130).length() +
    track.encoded_size().unwrap() +
    @protocol.parameters_encoded_size([]).unwrap()
  assert_eq(subscribe.length(), expected_subscribe)

  let ns = sample_namespace()
  let wire = @protocol.encode_namespace({ track_namespace: ns, }).unwrap()
  let expected_namespace = @protocol.encode_vi64(8).length() +
    2 +
    ns.encoded_size().unwrap()
  assert_eq(wire.length(), expected_namespace)

  let long_track = @protocol.TrackName::{
    namespace_fields: [Bytes::make(130, 0x61)],
    name: Bytes::make(300, 0x62),
  }
  let long_subscribe = @protocol.encode_subscribe({
    request_id: 1,
    track: long_track,
    parameters: [],
  }).unwrap()
  let expected_long = @protocol.encode_vi64(3).length() +
    2 +
    @protocol.encode_vi64(1).length() +
    long_track.encoded_size().unwrap() +
    @protocol.parameters_encoded_size([]).unwrap()
  assert_eq(long_subscribe.length(), expected_long)

  let long_namespace = @protocol.TrackNamespace::{
    fields: [Bytes::make(130, 0x61), b"x"],
  }
  let long_namespace_wire = @protocol.encode_namespace({
    track_namespace: long_namespace,
  }).unwrap()
  assert_eq(
    long_namespace_wire.length(),
    @protocol.encode_vi64(8).length() +
    2 +
    long_namespace.encoded_size().unwrap(),
  )
}

///|
test "parameters_encoded_size matches encoded length for every parameter kind" {
  let inner : Array[@protocol.MessageParameter] = [
    { kind: 0x0a, value: VarInt(130), },
    { kind: 0x20, value: Byte(3), },
    { kind: 0x21, value: LocationFilter(NextObject), },
    { kind: 0x22, value: Byte(1), },
    {
      kind: 0x25,
      value: RangeFilter(
        range_filter(Some(1), None, [{ start: 0, end: Some(5), }]),
      ),
    },
    { kind: 0x26, value: RangeFilter(range_filter(None, None, [])), },
    {
      kind: 0x27,
      value: RangeFilter(
        range_filter(Some(1), None, [{ start: 1, end: None, }]),
      ),
    },
    {
      kind: 0x28,
      value: RangeFilter(
        range_filter(Some(2), Some(4), [{ start: 0, end: Some(9), }]),
      ),
    },
  ]
  let parameters : Array[@protocol.MessageParameter] = [
    { kind: 0x02, value: VarInt(1), },
    { kind: 0x03, value: Data(b"token"), },
    { kind: 0x06, value: VarInt(130), },
    { kind: 0x10, value: Byte(1), },
    { kind: 0x20, value: Byte(9), },
    { kind: 0x21, value: LocationFilter(AbsoluteRange(1, 2, 3, 4)), },
    { kind: 0x23, value: FillParameters(inner), },
    {
      kind: 0x25,
      value: RangeFilter(
        range_filter(Some(1), None, [{ start: 0, end: Some(255), }]),
      ),
    },
    {
      kind: 0x26,
      value: RangeFilter(
        range_filter(Some(1), None, [{ start: 3, end: None, }]),
      ),
    },
    {
      kind: 0x27,
      value: RangeFilter(
        range_filter(Some(2), None, [{ start: 0, end: Some(1), }]),
      ),
    },
    {
      kind: 0x28,
      value: RangeFilter(
        range_filter(Some(3), Some(4), [{ start: 0, end: Some(7), }]),
      ),
    },
    {
      kind: 0x29,
      value: RangeFilter(
        range_filter(Some(4), Some(6), [{ start: 0, end: None, }]),
      ),
    },
    { kind: 0x32, value: VarInt(9), },
    { kind: 0x34, value: NamespacePrefix(sample_namespace()), },
  ]
  let message = @protocol.RequestUpdateMessage::{ request_id: 130, parameters, }
  let wire = @protocol.encode_request_update(message).unwrap()
  let expected = @protocol.encode_vi64(2).length() +
    2 +
    @protocol.encode_vi64(130).length() +
    @protocol.parameters_encoded_size(parameters).unwrap()
  assert_eq(wire.length(), expected)
}

///|
test "Setup::encoded_size matches encode_setup for known and unknown options" {
  let setup = @protocol.Setup::{
    options: [
      { kind: 1, value: Data(b"/moq?interop=1"), },
      { kind: 3, value: Data(b"token"), },
      { kind: 4, value: Integer(100), },
      { kind: 5, value: Data(b"example.test:443"), },
      { kind: 6, value: Integer(64), },
      { kind: 7, value: Data(@protocol.implementation_name_bytes("moq-mbt")), },
      { kind: 8, value: Integer(0), },
      { kind: 0x0a, value: Integer(7), },
      { kind: 0x0a, value: Integer(9), },
      { kind: 0x0b, value: Data(Bytes::make(130, 0x61)), },
    ],
  }
  let wire = @protocol.encode_setup(setup).unwrap()
  assert_eq(wire.length(), setup.encoded_size().unwrap())
}

///|
test "ControlMessage::encoded_size matches every control encoder" {
  let track = sample_track()
  let ns = sample_namespace()
  let subscribe = @protocol.SubscribeMessage::{
    request_id: 1,
    track,
    parameters: [{ kind: 0x02, value: VarInt(1), }],
  }
  let track_status = @protocol.SubscribeMessage::{
    request_id: 2,
    track,
    parameters: [{ kind: 0x03, value: Data(b"t"), }],
  }
  let publish = @protocol.PublishMessage::{
    request_id: 3,
    track,
    track_alias: 4,
    parameters: [],
    properties: b"",
  }
  let subscribe_ok = @protocol.SubscribeOkMessage::{
    track_alias: 4,
    parameters: [],
    properties: b"",
  }
  let request_ok = @protocol.RequestOkMessage::{
    parameters: [{ kind: 0x08, value: VarInt(5), }],
    properties: b"",
  }
  let request_update = @protocol.RequestUpdateMessage::{
    request_id: 5,
    parameters: [{ kind: 0x02, value: VarInt(1), }],
  }
  let fetch = @protocol.FetchMessage::{
    request_id: 6,
    track,
    parameters: [
      { kind: 0x03, value: Data(b"f"), },
      { kind: 0x21, value: LocationFilter(NextObject), },
    ],
  }
  let fetch_ok = @protocol.FetchOkMessage::{
    end_of_track: 0,
    end_location: { group: 1, object: 2, },
    parameters: [],
    track_properties: b"",
  }
  let goaway = @protocol.GoAwayMessage::{
    uri: b"https://example.test",
    timeout_ms: 10,
  }
  let request_error = @protocol.RequestErrorMessage::{
    code: 1,
    retry_interval: 2,
    reason: b"why",
    redirect: b"",
  }
  let publish_done = @protocol.PublishDoneMessage::{
    code: 0,
    stream_count: 1,
    reason: b"done",
  }
  let publish_namespace = @protocol.NamespaceRequestMessage::{
    request_id: 7,
    track_namespace: ns,
    parameters: [{ kind: 0x03, value: Data(b"a"), }],
  }
  let subscribe_namespace = @protocol.NamespaceRequestMessage::{
    request_id: 8,
    track_namespace: ns,
    parameters: [{ kind: 0x03, value: Data(b"b"), }],
  }
  let subscribe_tracks = @protocol.NamespaceRequestMessage::{
    request_id: 9,
    track_namespace: ns,
    parameters: [{ kind: 0x02, value: VarInt(1), }],
  }
  let namespace_suffix = @protocol.NamespaceSuffixMessage::{
    track_namespace: ns,
  }
  let publish_skipped = @protocol.PublishSkippedMessage::{
    track_namespace_suffix: ns,
    track_name: b"t",
  }
  let publish_state_notify = @protocol.PublishStateNotifyMessage::{
    parameters: [{ kind: 0x09, value: Location(1, 2), }],
  }
  let cases : Array[
    (@protocol.ControlMessage, Result[Bytes, @protocol.CodecError]),
  ] = [
    (Subscribe(subscribe), @protocol.encode_subscribe(subscribe)),
    (TrackStatus(track_status), @protocol.encode_track_status(track_status)),
    (Publish(publish), @protocol.encode_publish(publish)),
    (SubscribeOk(subscribe_ok), @protocol.encode_subscribe_ok(subscribe_ok)),
    (RequestOk(request_ok), @protocol.encode_request_ok(request_ok)),
    (
      RequestUpdate(request_update),
      @protocol.encode_request_update(request_update),
    ),
    (Fetch(fetch), @protocol.encode_fetch(fetch)),
    (FetchOk(fetch_ok), @protocol.encode_fetch_ok(fetch_ok)),
    (GoAway(goaway), @protocol.encode_goaway(goaway)),
    (RequestError(request_error), @protocol.encode_request_error(request_error)),
    (PublishDone(publish_done), @protocol.encode_publish_done(publish_done)),
    (
      PublishNamespace(publish_namespace),
      @protocol.encode_publish_namespace(publish_namespace),
    ),
    (
      SubscribeNamespace(subscribe_namespace),
      @protocol.encode_subscribe_namespace(subscribe_namespace),
    ),
    (
      SubscribeTracks(subscribe_tracks),
      @protocol.encode_subscribe_tracks(subscribe_tracks),
    ),
    (Namespace(namespace_suffix), @protocol.encode_namespace(namespace_suffix)),
    (
      NamespaceDone(namespace_suffix),
      @protocol.encode_namespace_done(namespace_suffix),
    ),
    (
      PublishSkipped(publish_skipped),
      @protocol.encode_publish_skipped(publish_skipped),
    ),
    (
      PublishStateNotify(publish_state_notify),
      @protocol.encode_publish_state_notify(publish_state_notify),
    ),
  ]
  for entry in cases {
    let (message, encoded) = entry
    assert_eq(message.encoded_size().unwrap(), encoded.unwrap().length())
  }
}

///|
test "message encoded_size helpers match their encoders" {
  let error = @protocol.RequestErrorMessage::{
    code: 0x34,
    retry_interval: 1,
    reason: b"redirect",
    redirect: b"https://example.test",
  }
  assert_eq(
    error.encoded_size().unwrap(),
    @protocol.encode_request_error(error).unwrap().length(),
  )

  let request_ok = @protocol.RequestOkMessage::{
    parameters: [{ kind: 0x09, value: Location(1, 2), }],
    properties: b"\x02\x2a",
  }
  assert_eq(
    request_ok.encoded_size(TrackStatus).unwrap(),
    @protocol.encode_request_ok_for(request_ok, TrackStatus).unwrap().length(),
  )
  let publish_ok = @protocol.RequestOkMessage::{
    parameters: [{ kind: 0x08, value: VarInt(5), }],
    properties: b"",
  }
  assert_eq(
    publish_ok.encoded_size(Publish).unwrap(),
    @protocol.encode_request_ok(publish_ok).unwrap().length(),
  )

  let fetch_ok = @protocol.FetchOkMessage::{
    end_of_track: 1,
    end_location: { group: 130, object: 2, },
    parameters: [],
    track_properties: b"",
  }
  assert_eq(
    fetch_ok.encoded_size().unwrap(),
    @protocol.encode_fetch_ok(fetch_ok).unwrap().length(),
  )

  let publish_done = @protocol.PublishDoneMessage::{
    code: 3,
    stream_count: 130,
    reason: b"finished",
  }
  assert_eq(
    publish_done.encoded_size().unwrap(),
    @protocol.encode_publish_done(publish_done).unwrap().length(),
  )
}

///|
test "encoded_size reports the same validation errors as encoders" {
  let bad_track = @protocol.TrackName::{
    namespace_fields: Array::make(33, b"x"),
    name: b"t",
  }
  assert_eq(bad_track.encoded_size(), Err(InvalidTrackName))
  assert_eq(
    @protocol.encode_subscribe({
      request_id: 1,
      track: bad_track,
      parameters: [],
    }),
    Err(InvalidTrackName),
  )

  let out_of_order : Array[@protocol.MessageParameter] = [
    { kind: 0x20, value: Byte(1), },
    { kind: 0x10, value: Byte(1), },
  ]
  assert_eq(
    @protocol.parameters_encoded_size(out_of_order),
    Err(OptionsOutOfOrder),
  )
  assert_eq(
    @protocol.encode_request_update({ request_id: 1, parameters: out_of_order, }),
    Err(OptionsOutOfOrder),
  )

  let duplicate : Array[@protocol.MessageParameter] = [
    { kind: 0x10, value: Byte(1), },
    { kind: 0x10, value: Byte(1), },
  ]
  assert_eq(
    @protocol.parameters_encoded_size(duplicate),
    Err(DuplicateParameter(0x10)),
  )
  assert_eq(
    @protocol.encode_request_update({ request_id: 1, parameters: duplicate, }),
    Err(DuplicateParameter(0x10)),
  )

  assert_eq(
    @protocol.Setup::{ options: [{ kind: 1, value: Integer(0), }], }.encoded_size(),
    Err(InvalidOptionValue(1)),
  )
  assert_eq(
    @protocol.encode_setup({ options: [{ kind: 1, value: Integer(0), }], }),
    Err(InvalidOptionValue(1)),
  )

  let bad_fetch_ok = @protocol.FetchOkMessage::{
    end_of_track: 2,
    end_location: { group: 0, object: 0, },
    parameters: [],
    track_properties: b"",
  }
  assert_eq(bad_fetch_ok.encoded_size(), Err(InvalidEndOfTrack))
  assert_eq(@protocol.encode_fetch_ok(bad_fetch_ok), Err(InvalidEndOfTrack))

  let bad_error = @protocol.RequestErrorMessage::{
    code: 1,
    retry_interval: 0,
    reason: b"",
    redirect: b"https://example.test",
  }
  assert_eq(bad_error.encoded_size(), Err(MalformedControlMessage))
  assert_eq(
    @protocol.encode_request_error(bad_error),
    Err(MalformedControlMessage),
  )
}
