///|
test "fixture payloads match the probe conventions" {
  assert_eq(@interop_fixture.object_payload(1UL, 2UL, 0), b"group-1-object-2")
  assert_eq(@interop_fixture.object_payload(1UL, 2UL, 5), b"group")
  assert_eq(@interop_fixture.object_properties(), b"\x02\x2a")
  assert_eq(
    @interop_fixture.object_datagram_payload(),
    b"track-probe-object-datagram",
  )
  assert_eq(
    @interop_fixture.last_in_group_datagram_payload(),
    b"track-probe-last-in-group",
  )
}
