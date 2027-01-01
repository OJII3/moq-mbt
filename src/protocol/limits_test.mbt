///|
test "default CodecLimits equals the Draft 22 protocol maxima" {
  let limits = @protocol.CodecLimits::default()
  assert_eq(limits.max_control_frame_payload, 65535)
  assert_eq(limits.max_setup_option_data, 65535UL)
  assert_eq(limits.max_goaway_uri, 8192)
  assert_eq(limits.max_reason_length, 1024)
  assert_eq(limits.max_track_namespace_fields, 32)
  assert_eq(limits.max_track_name_bytes, 4096)
  assert_eq(limits.max_track_property_blob, 65535UL)
}

///|
test "PublishSkipped track_name applies the track name limit on encode and decode" {
  let ok_name = Bytes::from_array(Array::make(4096, b'x'))
  let ok = @protocol.PublishSkippedMessage::{
    track_namespace_suffix: { fields: [], },
    track_name: ok_name,
  }
  let wire = @protocol.encode_publish_skipped(ok).unwrap()
  assert_eq(
    @protocol.decode_control(wire),
    Complete(PublishSkipped(ok), wire.length()),
  )
  let oversized = Bytes::from_array(Array::make(4097, b'x'))
  assert_encode_cause(
    @protocol.encode_publish_skipped({
      track_namespace_suffix: { fields: [], },
      track_name: oversized,
    }),
    InvalidTrackName,
  )
  let payload = @protocol.encode_vi64(0UL) +
    @protocol.encode_vi64(4097UL) +
    oversized
  let oversized_wire = test_control_frame(0x0fUL, payload)
  assert_decode_cause(
    @protocol.decode_control(oversized_wire),
    InvalidTrackName,
  )
}

///|
test "configured CodecLimits tighten every limit path" {
  let tight_name = {
    ..@protocol.CodecLimits::default(),
    max_track_name_bytes: 4,
  }
  let track = @protocol.TrackName::{ namespace_fields: [b"a"], name: b"abc", }
  assert_true(
    @protocol.encode_subscribe({ request_id: 1UL, track, parameters: [], })
    is Ok(_),
  )
  let longer = @protocol.TrackName::{ namespace_fields: [b"a"], name: b"abcd", }
  assert_encode_cause(
    @protocol.encode_subscribe(
      { request_id: 1UL, track: longer, parameters: [], },
      limits=tight_name,
    ),
    InvalidTrackName,
  )
  let wire = @protocol.encode_subscribe({
    request_id: 1UL,
    track: longer,
    parameters: [],
  }).unwrap()
  assert_decode_cause(
    @protocol.decode_control(wire, limits=tight_name),
    InvalidTrackName,
  )
  // Values above the Draft 22 maximum are clamped to the protocol maximum.
  let loose_name = {
    ..@protocol.CodecLimits::default(),
    max_track_name_bytes: 100000,
  }
  let too_long = @protocol.TrackName::{
    namespace_fields: [b"a"],
    name: Bytes::from_array(Array::make(4096, b'x')),
  }
  assert_encode_cause(
    @protocol.encode_subscribe(
      { request_id: 1UL, track: too_long, parameters: [], },
      limits=loose_name,
    ),
    InvalidTrackName,
  )

  let tight_namespace = {
    ..@protocol.CodecLimits::default(),
    max_track_namespace_fields: 1,
  }
  let two_fields = @protocol.TrackNamespace::{ fields: [b"a", b"b"], }
  assert_encode_cause(
    @protocol.encode_namespace(
      { track_namespace: two_fields, },
      limits=tight_namespace,
    ),
    InvalidTrackName,
  )

  let tight_reason = {
    ..@protocol.CodecLimits::default(),
    max_reason_length: 4,
  }
  assert_encode_cause(
    @protocol.encode_publish_done(
      { code: 0UL, stream_count: 0UL, reason: b"hello", },
      limits=tight_reason,
    ),
    MalformedControlMessage,
  )
  let reason_wire = @protocol.encode_publish_done({
    code: 0UL,
    stream_count: 0UL,
    reason: b"hello",
  }).unwrap()
  assert_decode_cause(
    @protocol.decode_control(reason_wire, limits=tight_reason),
    MalformedControlMessage,
  )

  let tight_goaway = { ..@protocol.CodecLimits::default(), max_goaway_uri: 4, }
  assert_encode_cause(
    @protocol.encode_goaway(
      { uri: b"abcde", timeout_ms: 0UL, },
      limits=tight_goaway,
    ),
    InvalidGoAwayUri,
  )
  let goaway_wire = @protocol.encode_goaway({ uri: b"abcde", timeout_ms: 0UL, }).unwrap()
  assert_decode_cause(
    @protocol.decode_control(goaway_wire, limits=tight_goaway),
    MalformedControlMessage,
  )

  let tight_setup = {
    ..@protocol.CodecLimits::default(),
    max_setup_option_data: 4,
  }
  let setup = @protocol.Setup::{
    options: [{ kind: 3UL, value: Data(b"abcde"), }],
  }
  assert_encode_cause(
    @protocol.encode_setup(setup, limits=tight_setup),
    MessageTooLarge,
  )
  let setup_wire = @protocol.encode_setup(setup).unwrap()
  assert_decode_cause(
    @protocol.decode_setup(setup_wire, limits=tight_setup),
    MalformedOptions,
  )

  let tight_frame = {
    ..@protocol.CodecLimits::default(),
    max_control_frame_payload: 4,
  }
  let publish_wire = @protocol.encode_publish({
    request_id: 1UL,
    track: { namespace_fields: [b"demo"], name: b"video", },
    track_alias: 1UL,
    parameters: [],
    properties: b"",
  }).unwrap()
  assert_encode_cause(
    @protocol.encode_publish(
      {
        request_id: 1UL,
        track: { namespace_fields: [b"demo"], name: b"video", },
        track_alias: 1UL,
        parameters: [],
        properties: b"",
      },
      limits=tight_frame,
    ),
    MessageTooLarge,
  )
  assert_decode_cause(
    @protocol.decode_control(publish_wire, limits=tight_frame),
    MessageTooLarge,
  )
  let setup_frame_wire = @protocol.encode_setup({
    options: [{ kind: 1UL, value: Data(b"abc"), }],
  }).unwrap()
  assert_decode_cause(
    @protocol.decode_setup(setup_frame_wire, limits=tight_frame),
    MessageTooLarge,
  )

  let tight_blob = {
    ..@protocol.CodecLimits::default(),
    max_track_property_blob: 4UL,
  }
  let properties = @protocol.encode_vi64(1UL) +
    @protocol.encode_vi64(5UL) +
    b"abcde"
  assert_decode_result_cause(
    @protocol.validate_track_properties(properties, limits=tight_blob),
    InvalidTrackProperties,
  )
  let datagram_wire = b"\x0d\x01\x02" +
    @protocol.encode_vi64(properties.length().to_uint64()) +
    properties +
    b"payload"
  assert_decode_cause(
    @protocol.decode_datagram(datagram_wire, limits=tight_blob),
    InvalidTrackProperties,
  )
}
