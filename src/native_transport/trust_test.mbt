///|
fn trust_error_text(trust : @native_transport.Trust) -> String {
  try {
    trust.validate()
    ""
  } catch {
    TransportError(message) => message
    _ => "unexpected error"
  }
}

///|
test "trust validation rejects impossible policies" {
  assert_eq(trust_error_text(System), "")
  assert_eq(trust_error_text(Insecure), "")
  assert_true(
    trust_error_text(@native_transport.Trust::roots([], system=false)).contains(
      "no TLS trust roots",
    ),
  )
  assert_eq(
    trust_error_text(@native_transport.Trust::roots([], system=true)),
    "",
  )
  assert_true(
    trust_error_text(
      @native_transport.Trust::roots(["", "ca.pem"], system=false),
    ).contains("invalid TLS root certificate path"),
  )
  assert_true(
    trust_error_text(
      @native_transport.Trust::roots(["ca\u0000.pem"], system=false),
    ).contains("invalid TLS root certificate path"),
  )
  assert_true(
    trust_error_text(@native_transport.Trust::fingerprints([])).contains(
      "must not be empty",
    ),
  )
  assert_true(
    trust_error_text(
      @native_transport.Trust::fingerprints([Bytes::make(31, 0)]),
    ).contains("32 bytes"),
  )
  assert_true(
    trust_error_text(
      @native_transport.Trust::fingerprints([Bytes::make(33, 0)]),
    ).contains("32 bytes"),
  )
  assert_eq(
    trust_error_text(
      @native_transport.Trust::fingerprints([Bytes::make(32, 0)]),
    ),
    "",
  )
}

///|
test "trust fingerprints parse hex independent of case" {
  let lower = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"
  let upper = "000102030405060708090A0B0C0D0E0F101112131415161718191A1B1C1D1E1F"
  let parsed = @native_transport.Trust::from_fingerprint_hex("  \{lower}  ")
  let upper_parsed = @native_transport.Trust::from_fingerprint_hex(upper)
  match (parsed, upper_parsed) {
    (Fingerprints({ sha256: first, }), Fingerprints({ sha256: second, })) => {
      assert_eq(first.length(), 1)
      assert_eq(first[0].length(), 32)
      assert_eq(first[0][0], b'\x00')
      assert_eq(first[0][31], b'\x1f')
      assert_eq(first[0], second[0])
    }
    _ => fail("expected fingerprint trust policies")
  }
  let bad_length = try {
    ignore(@native_transport.Trust::from_fingerprint_hex("0011"))
    ""
  } catch {
    TransportError(message) => message
    _ => "unexpected error"
  }
  assert_true(bad_length.contains("32 bytes"))
  let bad_hex = try {
    ignore(@native_transport.Trust::from_fingerprint_hex("zz"))
    ""
  } catch {
    TransportError(message) => message
    _ => "unexpected error"
  }
  assert_true(bad_hex.contains("invalid TLS fingerprint"))
  let many = @native_transport.Trust::fingerprints_from_hex([lower, upper])
  many.validate()
}
