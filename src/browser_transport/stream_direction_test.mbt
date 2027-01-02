///|
test "browser stream direction alias is interchangeable with shared type" {
  let from_browser : @browser_transport.StreamDirection = Bidirectional
  let as_session : @session.StreamDirection = from_browser
  let as_http3 : @http3.StreamDirection = as_session
  let as_primitives : @primitives.StreamDirection = as_http3
  assert_eq(as_primitives, Bidirectional)
  assert_eq(as_session, Bidirectional)
  assert_eq(as_http3, Bidirectional)
  let uni : @http3.StreamDirection = Unidirectional
  assert_eq(uni, Unidirectional)
  assert_true(from_browser != Unidirectional)
}
