///|
test "control and setup frame length views report the required input" {
  assert_true(@protocol.control_frame_length_view(b"") is Incomplete(1))
  assert_true(@protocol.control_frame_length_view(b"\x03") is Incomplete(3))
  let frame = @protocol.encode_control(
    Subscribe({
      request_id: 1UL,
      track: { namespace_fields: [], name: b"v", },
      parameters: [],
    }),
    RequestStream,
  ).unwrap()
  assert_eq(
    @protocol.control_frame_length_view(frame),
    Complete(frame.length(), frame.length()),
  )
  assert_eq(
    @protocol.control_frame_length_view(frame[:frame.length() - 1].to_owned()),
    Complete(frame.length(), frame.length()),
  )
  assert_true(
    @protocol.control_frame_length_view(b"\x03\x00\x05") is Complete(8, 8),
  )

  let setup = @protocol.encode_setup({ options: [], }).unwrap()
  assert_eq(
    @protocol.setup_frame_length_view(setup),
    Complete(setup.length(), setup.length()),
  )
  assert_true(@protocol.setup_frame_length_view(b"") is Incomplete(1))
}

///|
test "subgroup and fetch scanners expose validation and total lengths" {
  let header = @protocol.SubgroupHeader::{
    track_alias: 1UL,
    group_id: 2UL,
    subgroup_id_mode: Zero,
    publisher_priority: None,
    end_of_group: false,
    first_object: false,
    has_properties: true,
  }
  let frame = @protocol.SubgroupFrame::{
    object_id: 3UL,
    status: Normal,
    properties: b"\x02\x2a",
    payload: b"payload",
  }
  let wire = @protocol.encode_subgroup_frame(header, None, frame).unwrap()
  match @protocol.scan_subgroup_frame_view(wire, true) {
    Complete(extent, _) => {
      assert_eq(extent.total_length, wire.length())
      assert_true(extent.header_validation_length < extent.total_length)
    }
    _ => fail("expected complete subgroup scan")
  }
  let short = wire[:4].to_owned()
  assert_true(@protocol.scan_subgroup_frame_view(short, true) is Incomplete(_))

  let encoder = @protocol.FetchDataEncoder::new(Ascending)
  let fetch_wire = encoder
    .encode(
      FetchDataObject({
        group_id: 1UL,
        subgroup_id: Some(0UL),
        object_id: 2UL,
        publisher_priority: 7,
        datagram_forwarding: false,
        properties: b"",
        payload: b"fetch",
      }),
    )
    .unwrap()
  match @protocol.scan_fetch_data_frame_view(fetch_wire) {
    Complete(extent, _) => {
      assert_eq(extent.total_length, fetch_wire.length())
      assert_true(extent.header_validation_length <= extent.total_length)
    }
    _ => fail("expected complete fetch scan")
  }
  assert_true(@protocol.scan_fetch_data_frame_view(b"") is Incomplete(1))
}

///|
test "decode errors keep the failing field and offset" {
  let empty_namespace_field = b"\x03\x00\x03\x00\x01\x00"
  match @protocol.decode_control(empty_namespace_field) {
    Invalid(error) => {
      assert_eq(error.cause(), InvalidTrackName)
      assert_eq(error.field, TrackNameField)
      assert_eq(error.offset, 5)
    }
    _ => fail("expected invalid track name")
  }
  match @protocol.decode_control(b"\x02\x00\x04\x04\x01\x10\x02") {
    Invalid(error) => {
      assert_eq(error.cause(), InvalidParameterValue(0x10))
      assert_eq(error.field, ParameterField)
      assert_eq(error.offset, 6)
    }
    _ => fail("expected invalid parameter")
  }
  let bad_properties = b"\x1d\x00\x07\x01\x00\x01v\x02\x00\x02"
  match @protocol.decode_control(bad_properties) {
    Invalid(error) => {
      assert_eq(error.cause(), InvalidTrackProperties)
      assert_eq(error.field, ObjectPropertiesField)
    }
    _ => fail("expected invalid properties")
  }
}

///|
test "decode Incomplete reports the minimum required input length" {
  assert_true(@protocol.decode_control(b"") is Incomplete(1))
  assert_true(@protocol.decode_control(b"\x03\x00\x05") is Incomplete(8))
  assert_true(@protocol.decode_vi64(b"") is Incomplete(1))
  assert_true(@protocol.decode_vi64(b"\x80") is Incomplete(2))
  assert_true(@protocol.decode_datagram(b"") is Incomplete(1))
  assert_true(@protocol.decode_subgroup_header(b"") is Incomplete(1))
  assert_true(@protocol.decode_fetch_header(b"\x05") is Incomplete(2))
}

///|
test "encode_control is the symmetric entry point for context rules" {
  let subscribe = @protocol.SubscribeMessage::{
    request_id: 1UL,
    track: { namespace_fields: [], name: b"v", },
    parameters: [],
  }
  assert_eq(
    @protocol.encode_control(Subscribe(subscribe), RequestStream),
    @protocol.encode_subscribe(subscribe),
  )
  assert_encode_cause(
    @protocol.encode_control(Subscribe(subscribe), ControlStream),
    MalformedControlMessage,
  )
  let ok = @protocol.RequestOkMessage::{ parameters: [], properties: b"", }
  assert_eq(
    @protocol.encode_control(RequestOk(ok), RequestStreamFor(Publish)),
    @protocol.encode_request_ok(ok, Publish),
  )
  assert_encode_cause(
    @protocol.encode_control(RequestOk(ok), RequestStream),
    MalformedControlMessage,
  )
  let update = @protocol.RequestUpdateMessage::{
    request_id: 2UL,
    parameters: [],
  }
  assert_eq(
    @protocol.encode_control(RequestUpdate(update), RequestStream),
    @protocol.encode_request_update(update, RequestStream),
  )
  assert_encode_cause(
    @protocol.encode_control(RequestUpdate(update), ControlStream),
    MalformedControlMessage,
  )
  let view = @protocol.encode_control(Subscribe(subscribe), RequestStream).unwrap()[:]
  assert_eq(
    @protocol.decode_control_with_context_view(view, RequestStream),
    Complete(Subscribe(subscribe), view.length()),
  )
}
