///|
test "stream direction aliases are interchangeable across packages" {
  let from_session : @session.StreamDirection = Unidirectional
  let from_http3 : @http3.StreamDirection = from_session
  let from_native : @native_transport.StreamDirection = from_http3
  let from_primitives : @primitives.StreamDirection = from_native
  assert_eq(from_primitives, Unidirectional)
  assert_eq(from_session, Unidirectional)
  assert_eq(from_http3, Unidirectional)
  assert_eq(from_native, Unidirectional)
  let bidi : @http3.StreamDirection = Bidirectional
  assert_eq(bidi, Bidirectional)
  assert_true(from_primitives != Bidirectional)
}

///|
test "qualified stream direction constructors and methods work through aliases" {
  let qualified_session = @session.StreamDirection::Unidirectional
  let qualified_http3 = @http3.StreamDirection::Bidirectional
  let qualified_native = @native_transport.StreamDirection::Unidirectional
  assert_true(
    @session.StreamDirection::equal(qualified_session, qualified_native),
  )
  assert_true(
    @http3.StreamDirection::not_equal(qualified_http3, qualified_session),
  )
  ignore(@native_transport.StreamDirection::to_repr(qualified_http3))
  let matched = match @session.StreamDirection::Bidirectional {
    Unidirectional => false
    Bidirectional => true
    @native_transport.StreamDirection::.. => false
  }
  assert_true(matched)
}
