///|
/// Assert that a decode result is invalid with the given cause, ignoring the
/// field/offset context (which tests check separately where it matters).
fn[T] assert_decode_cause(
  result : @protocol.DecodeResult[T],
  cause : @protocol.CodecError,
) -> Unit raise {
  match result {
    Invalid(error) => assert_eq(error.cause(), cause)
    _ => fail("expected Invalid")
  }
}

///|
fn[T] assert_encode_cause(
  result : Result[T, @protocol.EncodeError],
  cause : @protocol.CodecError,
) -> Unit raise {
  match result {
    Err(error) => assert_eq(error.cause(), cause)
    _ => fail("expected Err")
  }
}

///|
fn[T] assert_decode_result_cause(
  result : Result[T, @protocol.DecodeError],
  cause : @protocol.CodecError,
) -> Unit raise {
  match result {
    Err(error) => assert_eq(error.cause(), cause)
    _ => fail("expected Err")
  }
}
