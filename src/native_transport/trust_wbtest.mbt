///|
fn write_test_ca(prefix : String, body : String) -> String {
  let pem = "-----BEGIN CERTIFICATE-----\n" +
    body +
    "\n-----END CERTIFICATE-----\n"
  let data = @utf8.encode(pem)
  let status = Bytes::make(8, 0)
  let path = native_file_write_temp(
    @utf8.encode(prefix) + b"\x00",
    data,
    data.length(),
    private_temp_file_mode,
    status,
  )
  if read_i32_le(status, 0) != 0 {
    abort("could not write test CA file")
  }
  @utf8.decode_lossy(path)
}

///|
test "roots trust selects an env-independent verification mode" {
  let first = write_test_ca("moq-test-ca1-", "AAAA")
  let second = write_test_ca("moq-test-ca2-", "BBBB")
  defer remove_temp_file(first)
  defer remove_temp_file(second)
  let system_only = prepare_client_credential(Trust::roots([], system=true))
  assert_eq(system_only.mode, credential_mode_system)
  assert_true(system_only.verify_roots_pem is None)
  let custom_only = prepare_client_credential(
    Trust::roots([first], system=false),
  )
  assert_eq(custom_only.mode, credential_mode_roots_deferred)
  assert_true(custom_only.ca_path.is_empty())
  assert_true(custom_only.temp_path is None)
  match custom_only.verify_roots_pem {
    Some(bytes) =>
      assert_true(@utf8.decode_lossy(bytes).contains("BEGIN CERTIFICATE"))
    None => fail("system=false must carry the root PEM for verification")
  }
  let with_system = prepare_client_credential(
    Trust::roots([first], system=true),
  )
  assert_eq(with_system.mode, credential_mode_roots)
  assert_true(with_system.verify_roots_pem is None)
  assert_eq(@utf8.decode_lossy(with_system.ca_path), first + "\u0000")
  let combined = prepare_client_credential(
    Trust::roots([first, second], system=false),
  )
  assert_eq(combined.mode, credential_mode_roots_deferred)
  assert_true(combined.temp_path is None)
  match combined.verify_roots_pem {
    Some(bytes) => {
      let text = @utf8.decode_lossy(bytes)
      assert_true(text.contains("AAAA"))
      assert_true(text.contains("BBBB"))
    }
    None => fail("system=false must carry every configured root")
  }
  let bundled = prepare_client_credential(
    Trust::roots([first, second], system=true),
  )
  assert_eq(bundled.mode, credential_mode_roots)
  match bundled.temp_path {
    Some(path) => remove_temp_file(path)
    None => fail("multiple system=true roots must use a temporary bundle")
  }
}
