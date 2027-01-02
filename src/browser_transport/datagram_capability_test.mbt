///|
test "browser datagram capability alias is interchangeable with shared type" {
  let from_browser = @browser_transport.WebTransportDatagramCapability::{
    enabled: true,
    max_length: 900,
  }
  let as_primitives : @primitives.DatagramSendCapability = from_browser
  assert_true(as_primitives.enabled)
  assert_eq(as_primitives.max_length, 900)
  assert_true(
    @browser_transport.WebTransportDatagramCapability::equal(
      from_browser, as_primitives,
    ),
  )
  assert_true(
    @primitives.DatagramSendCapability::not_equal(from_browser, {
      enabled: false,
      max_length: 0,
    }),
  )
  ignore(
    @browser_transport.WebTransportDatagramCapability::to_repr(from_browser),
  )
  let constructed = @primitives.DatagramSendCapability::{
    enabled: false,
    max_length: 0,
  }
  let back : @browser_transport.WebTransportDatagramCapability = constructed
  assert_eq(back.enabled, false)
  assert_eq(back.max_length, 0)
}
