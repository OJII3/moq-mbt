///|
test "Track Namespace reserved helpers detect dot and .session first fields" {
  let dot = @protocol.TrackNamespace::{ fields: [b".", b"x"], }
  let session_ns = @protocol.TrackNamespace::{ fields: [b".session"], }
  let normal = @protocol.TrackNamespace::{ fields: [b"demo", b"."], }
  let empty = @protocol.TrackNamespace::{ fields: [], }
  assert_true(dot.first_field_is_dot())
  assert_false(dot.is_session_namespace())
  assert_true(session_ns.is_session_namespace())
  assert_false(session_ns.first_field_is_dot())
  assert_false(normal.first_field_is_dot())
  assert_false(normal.is_session_namespace())
  assert_false(empty.first_field_is_dot())
  assert_false(empty.is_session_namespace())
  assert_true(dot.is_reserved())
  assert_true(session_ns.is_reserved())
  assert_false(normal.is_reserved())
  assert_false(empty.is_reserved())
  assert_true(
    @protocol.TrackName::{ namespace_fields: [b"."], name: b"t", }.is_reserved_namespace(),
  )
  assert_true(
    @protocol.TrackName::{ namespace_fields: [b".session"], name: b"t", }.is_reserved_namespace(),
  )
  assert_false(
    @protocol.TrackName::{ namespace_fields: [b"demo"], name: b".", }.is_reserved_namespace(),
  )
  assert_true(
    @protocol.parameters_reference_reserved_namespace([
      TrackNamespacePrefix(dot),
    ]),
  )
  assert_true(
    @protocol.parameters_reference_reserved_namespace([
      TrackNamespacePrefix(session_ns),
    ]),
  )
  assert_false(
    @protocol.parameters_reference_reserved_namespace([
      TrackNamespacePrefix(normal),
    ]),
  )
  assert_false(@protocol.parameters_reference_reserved_namespace([]))
}

///|
test "reserved Track Namespaces still decode and encode" {
  let track = @protocol.TrackName::{ namespace_fields: [b"."], name: b"video", }
  let bytes = @protocol.encode_subscribe({
    request_id: 1UL,
    track,
    parameters: [],
  }).unwrap()
  assert_eq(
    @protocol.decode_control(bytes),
    Complete(
      Subscribe({ request_id: 1UL, track, parameters: [], }),
      bytes.length(),
    ),
  )
}
