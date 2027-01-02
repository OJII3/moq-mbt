///|
test "hex_encode uses lowercase two-digit bytes" {
  assert_eq(@primitives.hex_encode(b""), "")
  assert_eq(@primitives.hex_encode(b"\x00\x0f\x10\xff"), "000f10ff")
  assert_eq(@primitives.hex_encode(b"abc"), "616263")
}

///|
test "hex_encode covers high bytes and full range" {
  assert_eq(@primitives.hex_encode(b"\x7f\x80\xfe\xff"), "7f80feff")
  let all = Bytes::make(256, b'\x00')
  assert_eq(@primitives.hex_encode(all).length(), 512)
}

///|
test "track_name_key preserves field boundaries and exact bytes" {
  assert_eq(@primitives.track_name_key([], b""), "0[]|0:")
  assert_eq(
    @primitives.track_name_key([b"ab", b"c"], b"\x00"),
    "2[2:6162/1:63]|1:00",
  )
  assert_eq(@primitives.track_name_key([b"a/b"], b"x"), "1[3:612f62]|1:78")
  assert_eq(@primitives.track_name_key([b"", b""], b""), "2[0:/0:]|0:")
  let split_a = @primitives.track_name_key([b"ab", b"c"], b"x")
  let split_b = @primitives.track_name_key([b"a", b"bc"], b"x")
  let joined = @primitives.track_name_key([b"ab/c"], b"x")
  assert_true(split_a != split_b)
  assert_true(split_a != joined)
  assert_true(split_b != joined)
}

///|
test "track_name_key writes binary fields and name as lowercase hex" {
  assert_eq(
    @primitives.track_name_key([b"\x00\xff", b"\x10"], b"\xab\xcd"),
    "2[2:00ff/1:10]|2:abcd",
  )
  assert_eq(
    @primitives.track_name_key([b"\x7f\x80\xfe\xff"], b""),
    "1[4:7f80feff]|0:",
  )
}
