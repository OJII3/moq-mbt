///|
test "hex_encode uses lowercase two-digit bytes" {
  assert_eq(@primitives.hex_encode(b""), "")
  assert_eq(@primitives.hex_encode(b"\x00\x0f\x10\xff"), "000f10ff")
  assert_eq(@primitives.hex_encode(b"abc"), "616263")
}
