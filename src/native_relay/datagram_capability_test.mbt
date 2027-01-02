///|
test "datagram send capability aliases are interchangeable across packages" {
  let from_primitives = @primitives.DatagramSendCapability::{
    enabled: true,
    max_length: 1200,
  }
  let from_native : @native_transport.DatagramSendCapability = from_primitives
  let from_relay : @relay_core.RelayDatagramCapability = from_native
  assert_true(from_relay.enabled)
  assert_eq(from_relay.max_length, 1200)
  assert_true(
    @native_transport.DatagramSendCapability::equal(from_relay, from_primitives),
  )
  assert_true(
    @relay_core.RelayDatagramCapability::not_equal(from_relay, {
      enabled: false,
      max_length: 0,
    }),
  )
  ignore(@relay_core.RelayDatagramCapability::to_repr(from_relay))
  let constructed = @relay_core.RelayDatagramCapability::{
    enabled: false,
    max_length: 0,
  }
  let back : @primitives.DatagramSendCapability = constructed
  assert_eq(back.enabled, false)
  assert_eq(back.max_length, 0)
  assert_true(from_relay != back)
}
