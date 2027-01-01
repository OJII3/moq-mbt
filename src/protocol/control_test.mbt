///|
test "Draft 22 single-track request and response wire formats" {
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let subscribe = @protocol.SubscribeMessage::{
    request_id: 0,
    track,
    parameters: [],
  }
  let subscribe_wire = b"\x03\x00\x0e\x00\x01\x04demo\x05video\x00"
  assert_eq(@protocol.encode_subscribe(subscribe).unwrap(), subscribe_wire)
  assert_eq(
    @protocol.decode_control(subscribe_wire),
    Complete(Subscribe(subscribe), subscribe_wire.length()),
  )

  let publish = @protocol.PublishMessage::{
    request_id: 0,
    track,
    track_alias: 1,
    parameters: [],
    properties: b"",
  }
  let publish_wire = b"\x1d\x00\x0f\x00\x01\x04demo\x05video\x01\x00"
  assert_eq(@protocol.encode_publish(publish).unwrap(), publish_wire)
  assert_eq(
    @protocol.decode_control(publish_wire),
    Complete(Publish(publish), publish_wire.length()),
  )

  let subscribe_ok = @protocol.SubscribeOkMessage::{
    track_alias: 1,
    parameters: [],
    properties: b"",
  }
  let subscribe_ok_wire = b"\x04\x00\x02\x01\x00"
  assert_eq(
    @protocol.encode_subscribe_ok(subscribe_ok).unwrap(),
    subscribe_ok_wire,
  )
  assert_eq(
    @protocol.decode_control(subscribe_ok_wire),
    Complete(SubscribeOk(subscribe_ok), subscribe_ok_wire.length()),
  )
  assert_eq(
    @protocol.encode_request_ok({ parameters: [], properties: b"", }, Publish).unwrap(),
    b"\x07\x00\x01\x00",
  )
}

///|
test "Draft 22 TRACK_STATUS shares SUBSCRIBE fields without subscription state" {
  let track = @protocol.TrackName::{
    namespace_fields: [b"demo"],
    name: b"video",
  }
  let request = @protocol.SubscribeMessage::{
    request_id: 0,
    track,
    parameters: [],
  }
  let wire = b"\x0d\x00\x0e\x00\x01\x04demo\x05video\x00"
  assert_eq(@protocol.encode_track_status(request), Ok(wire))
  assert_eq(
    @protocol.decode_control_with_context(wire, RequestStream),
    Complete(TrackStatus(request), wire.length()),
  )
  assert_encode_cause(
    @protocol.encode_track_status({
      request_id: 2,
      track,
      parameters: [SubscriberPriority(1)],
    }),
    InvalidParameterScope(0x20),
  )
  let ok = @protocol.RequestOkMessage::{
    parameters: [Expires(60)],
    properties: b"",
  }
  let ok_wire = b"\x07\x00\x03\x01\x08\x3c"
  assert_eq(@protocol.encode_request_ok(ok, SubscribeTracks), Ok(ok_wire))
  assert_eq(
    @protocol.decode_control_with_context(
      ok_wire,
      RequestStreamFor(SubscribeTracks),
    ),
    Complete(RequestOk(ok), ok_wire.length()),
  )
}

///|
test "Draft 22 FETCH carries its range in LOCATION_FILTER" {
  let track = @protocol.TrackName::{ namespace_fields: [b"a"], name: b"x", }
  let group_range = @protocol.FetchMessage::{
    request_id: 0,
    track,
    parameters: [LocationFilter(AbsoluteGroupRange(1, 2, 3))],
  }
  let group_range_wire = b"\x16\x00\x0c\x00\x01\x01a\x01x\x01\x21\x03\x01\x02\x02"
  assert_eq(@protocol.encode_fetch(group_range), Ok(group_range_wire))
  assert_eq(
    @protocol.decode_control(group_range_wire),
    Complete(Fetch(group_range), group_range_wire.length()),
  )

  let absolute_range = @protocol.FetchMessage::{
    request_id: 4,
    track: { namespace_fields: [b"live"], name: b"video", },
    parameters: [LocationFilter(AbsoluteRange(1, 0, 2, 3))],
  }
  let absolute_range_wire = b"\x16\x00\x14\x04\x01\x04live\x05video\x01\x21\x04\x01\x00\x01\x03"
  assert_eq(@protocol.encode_fetch(absolute_range), Ok(absolute_range_wire))
  assert_eq(
    @protocol.decode_control(absolute_range_wire),
    Complete(Fetch(absolute_range), absolute_range_wire.length()),
  )

  let fetch_ok = @protocol.FetchOkMessage::{
    end_of_track: 1,
    end_location: { group: 3, object: 4, },
    parameters: [],
    track_properties: b"\x02\x2a",
  }
  let fetch_ok_wire = b"\x18\x00\x06\x01\x03\x04\x00\x02\x2a"
  assert_eq(@protocol.encode_fetch_ok(fetch_ok), Ok(fetch_ok_wire))
  assert_eq(
    @protocol.decode_control_with_context(fetch_ok_wire, FetchRequestStream),
    Complete(FetchOk(fetch_ok), fetch_ok_wire.length()),
  )
}

///|
test "FETCH validates parameter scope and Track Properties" {
  assert_encode_cause(
    @protocol.encode_fetch({
      request_id: 1,
      track: { namespace_fields: [], name: b"t", },
      parameters: [ObjectDeliveryTimeout(1)],
    }),
    InvalidParameterScope(0x02),
  )
  let fill_timeout = @protocol.FetchMessage::{
    request_id: 8,
    track: { namespace_fields: [], name: b"t", },
    parameters: [
      AuthorizationToken(UseValue(7, b"auth")),
      FillTimeout(0xffffffffffffffffUL),
      SubscriberPriority(255),
      LocationFilter(NextObject),
      GroupOrder(Descending),
    ],
  }
  let fill_timeout_wire = @protocol.encode_fetch(fill_timeout).unwrap()
  assert_eq(
    @protocol.decode_control(fill_timeout_wire),
    Complete(Fetch(fill_timeout), fill_timeout_wire.length()),
  )
  let unknown_parameter = b"\x16\x00\x08\x00\x01\x01t\x00\x01\x11\x00"
  assert_decode_cause(
    @protocol.decode_control(unknown_parameter),
    UnsupportedParameter(0x11),
  )
  assert_encode_cause(
    @protocol.encode_request_update(
      { request_id: 2, parameters: [GroupOrder(Ascending)], },
      FetchRequestStream,
    ),
    InvalidParameterScope(0x22),
  )
  let fetch_update = @protocol.encode_request_update(
    { request_id: 2, parameters: [SubscriberPriority(1)], },
    FetchRequestStream,
  ).unwrap()
  assert_eq(
    @protocol.decode_control_with_context(fetch_update, FetchRequestStream),
    Complete(
      RequestUpdate({ request_id: 2, parameters: [SubscriberPriority(1)], }),
      fetch_update.length(),
    ),
  )
  assert_encode_cause(
    @protocol.encode_fetch_ok({
      end_of_track: 2,
      end_location: { group: 1, object: 0, },
      parameters: [],
      track_properties: b"",
    }),
    InvalidEndOfTrack,
  )
  assert_encode_cause(
    @protocol.encode_fetch_ok({
      end_of_track: 0,
      end_location: { group: 1, object: 0, },
      parameters: [],
      track_properties: b"\x01",
    }),
    InvalidTrackProperties,
  )
  let invalid_fetch_ok = b"\x18\x00\x07\x00\x01\x00\x01\x09\x00\x00"
  assert_decode_cause(
    @protocol.decode_control(invalid_fetch_ok),
    InvalidParameterScope(0x09),
  )
}

///|
test "Draft 22 namespace and discovery message golden bytes" {
  let request = @protocol.NamespaceRequestMessage::{
    request_id: 1,
    track_namespace: { fields: [b"a", b"b"], },
    parameters: [],
  }
  let publish_wire = b"\x06\x00\x07\x01\x02\x01a\x01b\x00"
  assert_eq(@protocol.encode_publish_namespace(request), Ok(publish_wire))
  assert_eq(
    @protocol.decode_control(publish_wire),
    Complete(PublishNamespace(request), publish_wire.length()),
  )
  let subscribe_wire = b"\x50\x00\x07\x01\x02\x01a\x01b\x00"
  assert_eq(@protocol.encode_subscribe_namespace(request), Ok(subscribe_wire))
  assert_eq(
    @protocol.decode_control(subscribe_wire),
    Complete(SubscribeNamespace(request), subscribe_wire.length()),
  )
  let tracks_wire = b"\x51\x00\x07\x01\x02\x01a\x01b\x00"
  assert_eq(@protocol.encode_subscribe_tracks(request), Ok(tracks_wire))
  assert_eq(
    @protocol.decode_control(tracks_wire),
    Complete(SubscribeTracks(request), tracks_wire.length()),
  )
  for wire in [publish_wire, subscribe_wire, tracks_wire] {
    for split = 0; split < wire.length(); split = split + 1 {
      assert_true(
        @protocol.decode_control(wire[:split].to_owned()) is Incomplete(_),
      )
    }
  }
  let suffix = @protocol.NamespaceSuffixMessage::{
    track_namespace: { fields: [b"a"], },
  }
  let namespace_wire = b"\x08\x00\x03\x01\x01a"
  let done_wire = b"\x0e\x00\x03\x01\x01a"
  assert_eq(@protocol.encode_namespace(suffix), Ok(namespace_wire))
  assert_eq(@protocol.encode_namespace_done(suffix), Ok(done_wire))
  assert_eq(
    @protocol.decode_control(namespace_wire),
    Complete(Namespace(suffix), namespace_wire.length()),
  )
  assert_eq(
    @protocol.decode_control(done_wire),
    Complete(NamespaceDone(suffix), done_wire.length()),
  )
  let skipped = @protocol.PublishSkippedMessage::{
    track_namespace_suffix: { fields: [b"a"], },
    track_name: b"t",
  }
  let skipped_wire = b"\x0f\x00\x05\x01\x01a\x01t"
  assert_eq(@protocol.encode_publish_skipped(skipped), Ok(skipped_wire))
  assert_eq(
    @protocol.decode_control(skipped_wire),
    Complete(PublishSkipped(skipped), skipped_wire.length()),
  )
  let notify = @protocol.PublishStateNotifyMessage::{
    parameters: [LargestObject(5, 300)],
  }
  let notify_wire = b"\x22\x00\x05\x01\x09\x05\x81\x2c"
  assert_eq(@protocol.encode_publish_state_notify(notify), Ok(notify_wire))
  assert_eq(
    @protocol.decode_control(notify_wire),
    Complete(PublishStateNotify(notify), notify_wire.length()),
  )
}

///|
test "namespace tuple and prefix parameter validation" {
  let invalid = @protocol.NamespaceRequestMessage::{
    request_id: 0,
    track_namespace: { fields: [b""], },
    parameters: [],
  }
  assert_encode_cause(
    @protocol.encode_subscribe_namespace(invalid),
    InvalidTrackName,
  )
  let prefix = @protocol.RequestUpdateMessage::{
    request_id: 2,
    parameters: [TrackNamespacePrefix({ fields: [b"a"], })],
  }
  assert_eq(
    @protocol.encode_request_update(prefix, RequestStream),
    Ok(b"\x02\x00\x06\x02\x01\x34\x01\x01a"),
  )
  assert_encode_cause(
    @protocol.encode_subscribe_namespace({
      request_id: 1,
      track_namespace: { fields: [], },
      parameters: [ObjectDeliveryTimeout(1)],
    }),
    InvalidParameterScope(0x02),
  )
  assert_encode_cause(
    @protocol.encode_request_update(
      { request_id: 2, parameters: [TrackNamespacePrefix({ fields: [b""], })], },
      RequestStream,
    ),
    InvalidTrackName,
  )
  assert_eq(
    @protocol.encode_namespace({ track_namespace: { fields: [], }, }),
    Ok(b"\x08\x00\x01\x00"),
  )
  assert_true(
    @protocol.encode_namespace({
      track_namespace: { fields: Array::make(32, b"x"), },
    })
    is Ok(_),
  )
  assert_encode_cause(
    @protocol.encode_namespace({
      track_namespace: { fields: Array::make(33, b"x"), },
    }),
    InvalidTrackName,
  )
  assert_encode_cause(
    @protocol.join_track_namespace({ fields: Array::make(32, b"x"), }, {
      fields: [b"y"],
    }),
    InvalidTrackName,
  )
}

///|
test "control message parsing handles every split and trailing frames" {
  let message = @protocol.SubscribeMessage::{
    request_id: 0,
    track: { namespace_fields: [b"demo"], name: b"video", },
    parameters: [Forward(true), LocationFilter(AbsoluteStart(0, 0))],
  }
  let frame = @protocol.encode_subscribe(message).unwrap()
  for split = 0; split < frame.length(); split = split + 1 {
    assert_true(
      @protocol.decode_control(frame[:split].to_owned()) is Incomplete(_),
    )
  }
  assert_eq(
    @protocol.decode_control(frame + b"\x07\x00\x01\x00"),
    Complete(Subscribe(message), frame.length()),
  )
}

///|
test "Draft 22 REQUEST_UPDATE and GOAWAY wire formats" {
  let update = @protocol.RequestUpdateMessage::{
    request_id: 4,
    parameters: [SubscriberPriority(5)],
  }
  let update_wire = b"\x02\x00\x04\x04\x01\x20\x05"
  assert_eq(
    @protocol.encode_request_update(update, RequestStream),
    Ok(update_wire),
  )
  assert_eq(
    @protocol.decode_control(update_wire),
    Complete(RequestUpdate(update), update_wire.length()),
  )
  assert_decode_cause(
    @protocol.decode_control_with_context(update_wire, ControlStream),
    MalformedControlMessage,
  )

  let location = @protocol.RequestUpdateMessage::{
    request_id: 2,
    parameters: [LocationFilter(NextObject)],
  }
  let location_wire = b"\x02\x00\x04\x02\x01\x21\x05"
  assert_eq(
    @protocol.encode_request_update(location, RequestStream),
    Ok(location_wire),
  )
  assert_eq(
    @protocol.decode_control(location_wire),
    Complete(RequestUpdate(location), location_wire.length()),
  )

  let goaway = @protocol.GoAwayMessage::{ uri: b"https://m", timeout_ms: 5000, }
  let goaway_wire = b"\x10\x00\x0c\x09https://m\x93\x88"
  assert_eq(@protocol.encode_goaway(goaway), Ok(goaway_wire))
  for split = 0; split < goaway_wire.length(); split = split + 1 {
    assert_true(
      @protocol.decode_control_with_context(
        goaway_wire[:split].to_owned(),
        ControlStream,
      )
      is Incomplete(_),
    )
  }
  assert_eq(
    @protocol.decode_control_with_context(goaway_wire, ControlStream),
    Complete(GoAway(goaway), goaway_wire.length()),
  )
  assert_eq(
    @protocol.decode_control_with_context(goaway_wire, RequestStream),
    Complete(GoAway(goaway), goaway_wire.length()),
  )
  assert_decode_cause(
    @protocol.decode_control_with_context(
      b"\x10\x00\x0d\x09https://m\x93\x88\x00",
      ControlStream,
    ),
    MalformedControlMessage,
  )
}

///|
test "REQUEST_UPDATE validates parameter scope, order, and duplicates" {
  assert_decode_cause(
    @protocol.decode_control(b"\x02\x00\x04\x04\x01\x10\x02"),
    InvalidParameterValue(0x10),
  )
  assert_encode_cause(
    @protocol.encode_request_update(
      { request_id: 4, parameters: [SubscriberPriority(5), Forward(true)], },
      RequestStream,
    ),
    ParametersOutOfOrder,
  )
  let repeated_tokens = @protocol.RequestUpdateMessage::{
    request_id: 2,
    parameters: [
      AuthorizationToken(UseValue(7, b"a")),
      AuthorizationToken(UseValue(7, b"b")),
    ],
  }
  let repeated_tokens_wire = b"\x02\x00\x0c\x02\x02\x03\x03\x03\x07a\x00\x03\x03\x07b"
  assert_eq(
    @protocol.encode_request_update(repeated_tokens, RequestStream),
    Ok(repeated_tokens_wire),
  )
  assert_eq(
    @protocol.decode_control(repeated_tokens_wire),
    Complete(RequestUpdate(repeated_tokens), repeated_tokens_wire.length()),
  )
  assert_encode_cause(
    @protocol.encode_request_update(
      {
        request_id: 4,
        parameters: [LocationFilter(AbsoluteGroupRange(5, 0, 4))],
      },
      RequestStream,
    ),
    InvalidParameterValue(0x21),
  )
  let invalid : Array[(Bytes, @protocol.CodecError)] = [
    (b"\x02\x00\x04\x04\x01\x11\x00", UnsupportedParameter(0x11)),
    (b"\x02\x00\x04\x04\x01\x10\x02", InvalidParameterValue(0x10)),
    (b"\x02\x00\x06\x02\x02\x10\x01\x00\x00", DuplicateParameter(0x10)),
    (b"\x02\x00\x04\x02\x01\x21\x06", InvalidParameterValue(0x21)),
  ]
  for entry in invalid {
    let (wire, expected) = entry
    assert_decode_cause(@protocol.decode_control(wire), expected)
  }
}

///|
test "LOCATION_FILTER covers every form and rejects malformed shapes" {
  let max = 0xffffffffffffffffUL
  let filters : Array[@protocol.LocationFilter] = [
    Unfiltered,
    RelativeStart(0),
    RelativeStart(128),
    AbsoluteStart(200, 0),
    AbsoluteStart(7, 3),
    AbsoluteGroupRange(7, 3, 9),
    AbsoluteRange(7, 3, 9, 4),
    AbsoluteRange(max, max, max, max),
    NextObject,
  ]
  for filter in filters {
    let message = @protocol.RequestUpdateMessage::{
      request_id: 2,
      parameters: [LocationFilter(filter)],
    }
    let wire = @protocol.encode_request_update(message, RequestStream).unwrap()
    assert_eq(
      @protocol.decode_control(wire),
      Complete(RequestUpdate(message), wire.length()),
    )
  }
  assert_encode_cause(
    @protocol.encode_request_update(
      {
        request_id: 2,
        parameters: [LocationFilter(AbsoluteGroupRange(max, 0, 0))],
      },
      RequestStream,
    ),
    InvalidParameterValue(0x21),
  )
  let truncated_filter_fields = b"\x02\x00\x05\x02\x01\x21\x03\x01"
  let trailing_field_after_type_2 = b"\x02\x00\x07\x02\x01\x21\x02\x01\x00\x00"
  let trailing_field_after_type_5 = b"\x02\x00\x05\x02\x01\x21\x05\x00"
  let malformed : Array[Bytes] = [
    truncated_filter_fields, trailing_field_after_type_2, trailing_field_after_type_5,
  ]
  for wire in malformed {
    assert_decode_cause(@protocol.decode_control(wire), MalformedControlMessage)
  }
  assert_decode_cause(
    @protocol.decode_control(b"\x02\x00\x04\x02\x01\x21\x06"),
    InvalidParameterValue(0x21),
  )
}

///|
test "GROUP_ORDER rejects values outside 1 and 2" {
  let values : Array[Byte] = [0, 3]
  for value in values {
    let wire = b"\x03\x00\x07\x00\x00\x01v\x01\x22" + Bytes::from_array([value])
    assert_decode_cause(
      @protocol.decode_control(wire),
      InvalidParameterValue(0x22),
    )
  }
}

///|
test "GOAWAY validates URI length boundaries" {
  let uri = Bytes::make(8192, 0x61)
  let valid = @protocol.GoAwayMessage::{ uri, timeout_ms: 0, }
  let wire = @protocol.encode_goaway(valid).unwrap()
  assert_eq(
    @protocol.decode_control_with_context(wire, ControlStream),
    Complete(GoAway(valid), wire.length()),
  )
  assert_encode_cause(
    @protocol.encode_goaway({ uri: Bytes::make(8193, 0x61), timeout_ms: 0, }),
    InvalidGoAwayUri,
  )
  let uri_length_exceeds_payload = b"\x10\x00\x01\x02"
  let missing_timeout = b"\x10\x00\x01\x00"
  let trailing_byte = b"\x10\x00\x03\x00\x00\x01"
  for malformed in [uri_length_exceeds_payload, missing_timeout, trailing_byte] {
    assert_decode_cause(
      @protocol.decode_control_with_context(malformed, ControlStream),
      MalformedControlMessage,
    )
  }
}

///|
test "REQUEST_ERROR carries a Redirect only for REDIRECT" {
  let plain = @protocol.RequestErrorMessage::{
    code: 3,
    retry_interval: 0,
    reason: b"",
    redirect: b"",
  }
  let plain_wire = @protocol.encode_request_error(plain).unwrap()
  assert_eq(
    @protocol.decode_control_with_context(plain_wire, FetchRequestStream),
    Complete(RequestError(plain), plain_wire.length()),
  )
  assert_decode_cause(
    @protocol.decode_control_with_context(plain_wire, ControlStream),
    MalformedControlMessage,
  )
  assert_decode_cause(
    @protocol.decode_control_with_context(
      b"\x05\x00\x05\x03\x00\x00\x00\x00",
      FetchRequestStream,
    ),
    MalformedControlMessage,
  )
  let redirect = @protocol.RequestErrorMessage::{
    code: 0x34,
    retry_interval: 1,
    reason: b"",
    redirect: b"\x00\x00\x00",
  }
  let redirect_wire = @protocol.encode_request_error(redirect).unwrap()
  assert_eq(
    @protocol.decode_control_with_context(redirect_wire, FetchRequestStream),
    Complete(RequestError(redirect), redirect_wire.length()),
  )
}

///|
test "REQUEST_OK is validated according to response context" {
  let update_ok = @protocol.RequestOkMessage::{
    parameters: [Expires(60000), LargestObject(100, 5)],
    properties: b"",
  }
  let wire = b"\x07\x00\x08\x02\x08\xc0\xea\x60\x01\x64\x05"
  assert_eq(@protocol.encode_request_ok(update_ok, RequestUpdate), Ok(wire))
  assert_eq(
    @protocol.decode_control_with_context(wire, RequestStreamFor(RequestUpdate)),
    Complete(RequestOk(update_ok), wire.length()),
  )
  assert_encode_cause(
    @protocol.encode_request_ok(
      { parameters: [], properties: b"track properties", },
      RequestUpdate,
    ),
    InvalidRequestOkProperties,
  )
  assert_decode_cause(
    @protocol.decode_control_with_context(
      b"\x07\x00\x03\x00\x06\x00",
      RequestStreamFor(RequestUpdate),
    ),
    InvalidRequestOkProperties,
  )
  assert_encode_cause(
    @protocol.encode_request_ok(
      { parameters: [], properties: b"publish properties", },
      Publish,
    ),
    InvalidRequestOkProperties,
  )
  assert_eq(
    @protocol.encode_request_ok(
      { parameters: [], properties: b"\x02\x2a", },
      TrackStatus,
    ),
    Ok(b"\x07\x00\x03\x00\x02\x2a"),
  )
  assert_encode_cause(
    @protocol.encode_request_ok(
      { parameters: [], properties: b"\x02", },
      TrackStatus,
    ),
    InvalidTrackProperties,
  )
  assert_decode_cause(
    @protocol.decode_control_with_context(
      b"\x07\x00\x02\x00\x02",
      RequestStreamFor(TrackStatus),
    ),
    InvalidTrackProperties,
  )
  assert_encode_cause(
    @protocol.encode_request_ok(
      { parameters: [Forward(true)], properties: b"", },
      RequestUpdate,
    ),
    InvalidParameterScope(0x10),
  )
}

///|
test "Draft 22 FILL_PARAMETERS and Range Filters match reference bytes" {
  let fill = @protocol.RequestUpdateMessage::{
    request_id: 2,
    parameters: [FillParameters([LocationFilter(RelativeStart(2))])],
  }
  let fill_wire = b"\x02\x00\x08\x02\x01\x23\x04\x01\x21\x01\x02"
  assert_eq(@protocol.encode_request_update(fill, RequestStream), Ok(fill_wire))
  assert_eq(
    @protocol.decode_control(fill_wire),
    Complete(RequestUpdate(fill), fill_wire.length()),
  )

  let group_filter = @protocol.RequestUpdateMessage::{
    request_id: 2,
    parameters: [
      SubgroupFilter({
        set_id: Some(4),
        property_type: None,
        ranges: [{ start: 3, end: Some(5), }, { start: 10, end: Some(15), }],
      }),
    ],
  }
  let group_filter_wire = b"\x02\x00\x09\x02\x01\x25\x05\x04\x03\x02\x05\x05"
  assert_eq(
    @protocol.encode_request_update(group_filter, RequestStream),
    Ok(group_filter_wire),
  )
  assert_eq(
    @protocol.decode_control(group_filter_wire),
    Complete(RequestUpdate(group_filter), group_filter_wire.length()),
  )

  let property_filter = @protocol.RequestUpdateMessage::{
    request_id: 2,
    parameters: [
      ObjectPropertyFilter({
        set_id: Some(0),
        property_type: Some(0x10),
        ranges: [{ start: 2, end: Some(2), }, { start: 300, end: None, }],
      }),
    ],
  }
  let property_filter_wire = b"\x02\x00\x0a\x02\x01\x28\x06\x00\x10\x02\x00\x81\x2a"
  assert_eq(
    @protocol.encode_request_update(property_filter, RequestStream),
    Ok(property_filter_wire),
  )
  assert_eq(
    @protocol.decode_control(property_filter_wire),
    Complete(RequestUpdate(property_filter), property_filter_wire.length()),
  )

  let removing = @protocol.RequestUpdateMessage::{
    request_id: 2,
    parameters: [
      ObjectIdFilter({ set_id: None, property_type: None, ranges: [], }),
    ],
  }
  let removing_wire = b"\x02\x00\x04\x02\x01\x26\x00"
  assert_eq(
    @protocol.encode_request_update(removing, RequestStream),
    Ok(removing_wire),
  )
  assert_eq(
    @protocol.decode_control(removing_wire),
    Complete(RequestUpdate(removing), removing_wire.length()),
  )
}

///|
test "PUBLISH validates Track Properties KVP syntax" {
  let track = @protocol.TrackName::{ namespace_fields: [b"demo"], name: b"v", }
  let publish = @protocol.PublishMessage::{
    request_id: 1,
    track,
    track_alias: 2,
    parameters: [],
    properties: b"\x02\x2a",
  }
  let wire = @protocol.encode_publish(publish).unwrap()
  assert_eq(
    @protocol.decode_control(wire),
    Complete(Publish(publish), wire.length()),
  )
  assert_encode_cause(
    @protocol.encode_publish({ ..publish, properties: b"\x02", }),
    InvalidTrackProperties,
  )
  let publish_with_truncated_property_value = wire[0:wire.length() - 1].to_owned() +
    b"\xff"
  assert_decode_cause(
    @protocol.decode_control(publish_with_truncated_property_value),
    InvalidTrackProperties,
  )
  let ok = @protocol.SubscribeOkMessage::{
    track_alias: 2,
    parameters: [],
    properties: b"\x02\x2a",
  }
  let ok_wire = @protocol.encode_subscribe_ok(ok).unwrap()
  assert_eq(
    @protocol.decode_control(ok_wire),
    Complete(SubscribeOk(ok), ok_wire.length()),
  )
  assert_encode_cause(
    @protocol.encode_subscribe_ok({ ..ok, properties: b"\x02", }),
    InvalidTrackProperties,
  )
  assert_decode_cause(
    @protocol.decode_control(
      ok_wire[0:ok_wire.length() - 1].to_owned() + b"\xff",
    ),
    InvalidTrackProperties,
  )
}

///|
test "REQUEST_ERROR and PUBLISH_DONE enforce reason and Redirect rules" {
  let long_reason = Bytes::make(1025, 0x61)
  assert_encode_cause(
    @protocol.encode_request_error({
      code: 3,
      retry_interval: 0,
      reason: long_reason,
      redirect: b"",
    }),
    MalformedControlMessage,
  )
  assert_encode_cause(
    @protocol.encode_request_error({
      code: 3,
      retry_interval: 0,
      reason: b"",
      redirect: b"x",
    }),
    MalformedControlMessage,
  )
  assert_encode_cause(
    @protocol.encode_publish_done({
      code: 0,
      stream_count: 0,
      reason: long_reason,
    }),
    MalformedControlMessage,
  )
  let max_payload = b"\x00\x00" +
    @protocol.encode_vi64(1024UL) +
    Bytes::make(1024, 0x61)
  let max_frame = b"\x0b" +
    Bytes::from_array([
      (max_payload.length() >> 8).to_byte(),
      max_payload.length().to_byte(),
    ]) +
    max_payload
  assert_eq(
    @protocol.decode_control(max_frame),
    Complete(
      PublishDone({ code: 0, stream_count: 0, reason: Bytes::make(1024, 0x61), }),
      max_frame.length(),
    ),
  )
  let too_long_payload = b"\x00\x00" +
    @protocol.encode_vi64(1025UL) +
    Bytes::make(1025, 0x61)
  let too_long_frame = b"\x0b" +
    Bytes::from_array([
      (too_long_payload.length() >> 8).to_byte(),
      too_long_payload.length().to_byte(),
    ]) +
    too_long_payload
  assert_decode_cause(
    @protocol.decode_control(too_long_frame),
    MalformedControlMessage,
  )
}

///|
test "ControlStream rejects request-stream messages and AnyStream validates REQUEST_OK" {
  let track = @protocol.TrackName::{ namespace_fields: [b"demo"], name: b"v", }
  let subscribe = @protocol.encode_subscribe({
    request_id: 1,
    track,
    parameters: [],
  }).unwrap()
  let publish = @protocol.encode_publish({
    request_id: 1,
    track,
    track_alias: 2,
    parameters: [],
    properties: b"",
  }).unwrap()
  let subscribe_ok = @protocol.encode_subscribe_ok({
    track_alias: 2,
    parameters: [],
    properties: b"",
  }).unwrap()
  let publish_done = @protocol.encode_publish_done({
    code: 0,
    stream_count: 1,
    reason: b"",
  }).unwrap()
  for wire in [subscribe, publish, subscribe_ok, publish_done] {
    assert_decode_cause(
      @protocol.decode_control_with_context(wire, ControlStream),
      MalformedControlMessage,
    )
  }
  let bad_request_ok = @protocol.encode_vi64(7UL) + b"\x00\x03\x01\x02\x01"
  assert_decode_cause(
    @protocol.decode_control(bad_request_ok),
    InvalidParameterScope(0x02),
  )
  let request_ok_with_properties = @protocol.RequestOkMessage::{
    parameters: [LargestObject(1UL, 0UL)],
    properties: b"\x02",
  }
  let bad_request_ok_any_stream = @protocol.encode_vi64(7UL) +
    b"\x00\x05\x01\x08\x01\x02\x2a"
  assert_decode_cause(
    @protocol.decode_control(bad_request_ok_any_stream),
    InvalidParameterScope(0x08),
  )
  let bad_request_ok_properties = @protocol.encode_vi64(7UL) +
    b"\x00\x02\x00\x02"
  assert_decode_cause(
    @protocol.decode_control(bad_request_ok_properties),
    InvalidTrackProperties,
  )
  assert_encode_cause(
    @protocol.encode_request_ok(request_ok_with_properties, TrackStatus),
    InvalidTrackProperties,
  )
  let valid_request_ok = @protocol.encode_vi64(7UL) + b"\x00\x03\x01\x08\x01"
  assert_eq(
    @protocol.decode_control(valid_request_ok),
    Complete(
      RequestOk({ parameters: [Expires(1)], properties: b"", }),
      valid_request_ok.length(),
    ),
  )
}

///|
test "PARAMETER 0x35 and RangeFilter removal forms are validated on encode" {
  let track = @protocol.TrackName::{ namespace_fields: [], name: b"v", }
  assert_decode_cause(
    @protocol.decode_control(b"\x03\x00\x07\x00\x00\x01v\x01\x35\x02"),
    InvalidParameterValue(0x35),
  )
  for enabled in [false, true] {
    let ok = @protocol.encode_subscribe({
      request_id: 1,
      track,
      parameters: [IncludeProperties(enabled)],
    })
    assert_true(ok is Ok(_))
  }
  assert_encode_cause(
    @protocol.encode_request_update(
      {
        request_id: 1,
        parameters: [
          ObjectIdFilter({
            set_id: None,
            property_type: None,
            ranges: [{ start: 1, end: Some(2), }],
          }),
        ],
      },
      RequestStream,
    ),
    InvalidParameterValue(0x26),
  )
  assert_encode_cause(
    @protocol.encode_request_update(
      {
        request_id: 1,
        parameters: [
          ObjectPropertyFilter({
            set_id: None,
            property_type: Some(1),
            ranges: [],
          }),
        ],
      },
      RequestStream,
    ),
    InvalidParameterValue(0x28),
  )
}
