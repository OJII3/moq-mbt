///|
test "TrackName string helpers round-trip the common single-field shape" {
  let track = @protocol.TrackName::from_utf8_field("kaina", "input/hand_pose")
  assert_eq(track.namespace_fields, [b"kaina"])
  assert_eq(track.name, b"input/hand_pose")
  assert_eq(track.to_display_string(), "kaina/input/hand_pose")
}

///|
test "TrackName string helpers preserve multiple namespace fields" {
  let track = @protocol.TrackName::from_utf8_fields(["demo", "camera"], "video")
  assert_eq(track.namespace_fields, [b"demo", b"camera"])
  assert_eq(track.to_display_string(), "demo/camera/video")
}

///|
test "FORWARD parameter defaults to enabled and can be disabled" {
  assert_true(@protocol.forward_requested([]))
  assert_true(@protocol.forward_requested([@protocol.forward_parameter(true)]))
  assert_false(
    @protocol.forward_requested([@protocol.forward_parameter(false)]),
  )
}

///|
test "FORWARD parameter encodes as the Draft 22 parameter kind" {
  let parameter = @protocol.forward_parameter(false)
  assert_eq(parameter.kind(), 0x10UL)
  assert_eq(parameter, Forward(false))
}

///|
test "RENDEZVOUS_TIMEOUT parameter encodes as a varint with the Draft 22 kind" {
  let parameter = @protocol.rendezvous_timeout_parameter(500)
  assert_eq(parameter.kind(), 0x04UL)
  assert_eq(parameter, RendezvousTimeout(500))
}

///|
test "INCLUDE_PROPERTIES defaults to enabled and can be disabled" {
  let keep = @protocol.MessageParameter::IncludeProperties(true)
  let exclude = @protocol.MessageParameter::IncludeProperties(false)
  assert_true(@protocol.include_properties_requested([]))
  assert_true(@protocol.include_properties_requested([keep]))
  assert_false(@protocol.include_properties_requested([exclude]))
  let priority = @protocol.MessageParameter::SubscriberPriority(4)
  assert_false(@protocol.include_properties_requested([priority, exclude]))
}

///|
test "sort_parameters orders by type stably and keeps repeated types" {
  let parameters : Array[@protocol.MessageParameter] = [
    AuthorizationToken(UseValue(7, b"a")),
    Forward(true),
    AuthorizationToken(UseValue(7, b"b")),
    SubscriberPriority(1),
  ]
  let sorted = @protocol.sort_parameters(parameters)
  assert_eq(sorted.map(fn(parameter) { parameter.kind() }), [
    0x03UL, 0x03UL, 0x10UL, 0x20UL,
  ])
  assert_eq(sorted[0], AuthorizationToken(UseValue(7, b"a")))
  assert_eq(sorted[1], AuthorizationToken(UseValue(7, b"b")))
  // The input array is not modified.
  assert_eq(parameters[0].kind(), 0x03UL)
  assert_eq(parameters[1].kind(), 0x10UL)
}

///|
test "merge_parameters replaces by type and normalizes order" {
  let current : Array[@protocol.MessageParameter] = [
    Forward(true),
    ObjectDeliveryTimeout(10UL),
  ]
  let updates : Array[@protocol.MessageParameter] = [
    SubscriberPriority(3),
    Forward(false),
  ]
  let merged = @protocol.merge_parameters(current, updates)
  assert_eq(merged, [
    ObjectDeliveryTimeout(10UL),
    Forward(false),
    SubscriberPriority(3),
  ])
  // Repeated update types replace all current entries of that type and keep
  // their relative order.
  let tokens : Array[@protocol.MessageParameter] = [
    AuthorizationToken(UseValue(7, b"old")),
  ]
  let token_updates : Array[@protocol.MessageParameter] = [
    AuthorizationToken(UseValue(7, b"a")),
    AuthorizationToken(UseValue(7, b"b")),
  ]
  assert_eq(@protocol.merge_parameters(tokens, token_updates), token_updates)
  assert_eq(@protocol.merge_parameters([], token_updates), token_updates)
  assert_eq(@protocol.merge_parameters(tokens, []), tokens)
}

///|
test "parameter scope lookup uses the parameter metadata table" {
  assert_true(@protocol.parameter_allowed_in_scope(0x02UL, ScopeSubscribe))
  assert_true(@protocol.parameter_allowed_in_scope(0x08UL, ScopePublish))
  assert_false(@protocol.parameter_allowed_in_scope(0x08UL, ScopeSubscribe))
  assert_true(@protocol.parameter_allowed_in_scope(0x25UL, ScopePublish))
  assert_false(@protocol.parameter_allowed_in_scope(0x29UL, ScopePublish))
  assert_true(@protocol.parameter_allowed_in_scope(0x21UL, ScopeFetch))
  let parameters : Array[@protocol.MessageParameter] = [
    ObjectDeliveryTimeout(1UL),
    RendezvousTimeout(500UL),
    SubgroupDeliveryTimeout(2UL),
    Expires(3UL),
    Forward(true),
    SubscriberPriority(4),
    LocationFilter(Unfiltered),
    GroupOrder(Descending),
    IncludeProperties(false),
  ]
  assert_eq(
    @protocol.parameters_in_scope(parameters, ScopePublish).map(fn(parameter) {
      parameter.kind()
    }),
    [0x02UL, 0x06UL, 0x08UL, 0x10UL, 0x20UL, 0x21UL, 0x22UL],
  )
}
