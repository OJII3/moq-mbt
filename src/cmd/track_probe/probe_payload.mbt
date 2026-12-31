///|
fn probe_payload(group_id : UInt64, object_id : UInt64) -> Bytes {
  @interop_fixture.object_payload(group_id, object_id, 0)
}

///|
fn probe_properties() -> Bytes {
  @interop_fixture.object_properties()
}

///|
fn probe_object_payload(
  group_id : UInt64,
  object_id : UInt64,
  object_bytes : Int32,
) -> Bytes {
  @interop_fixture.object_payload(group_id, object_id, object_bytes)
}
