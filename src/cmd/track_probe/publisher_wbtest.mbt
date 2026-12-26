///|
fn publisher_update_notice(
  raw : Array[@protocol.MessageParameter],
  effective : Array[@protocol.MessageParameter],
) -> @session.SessionNotice {
  Subscribe(
    PeerSubscriptionUpdateRequestedNotice(
      @session.InboundRequestUpdate::new(
        RequestId(1UL),
        RequestId(2UL),
        StreamId(40),
      ),
      raw,
      effective,
    ),
  )
}

///|
test "publisher notices use effective FORWARD parameters" {
  let paused = publisher_update_notice([], [@protocol.forward_parameter(false)])
  assert_false(update_enables_forwarding(paused))
  let enabled = publisher_update_notice([], [@protocol.forward_parameter(true)])
  assert_true(update_enables_forwarding(enabled))
  let raw_paused_but_effective_enabled = publisher_update_notice(
    [@protocol.forward_parameter(false)],
    [@protocol.forward_parameter(true)],
  )
  assert_true(update_enables_forwarding(raw_paused_but_effective_enabled))
}
