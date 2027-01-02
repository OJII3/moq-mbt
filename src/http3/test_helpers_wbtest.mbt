///|
fn append_bytes_into(output : Array[Byte], bytes : Bytes) -> Unit {
  for index in 0..<bytes.length() {
    output.push(bytes[index])
  }
}

///|
fn append_varint_into(output : Array[Byte], value : UInt64) -> Unit {
  let encoded = match encode_quic_varint(value) {
    Ok(encoded) => encoded
    Err(_) => abort("QUIC varint value exceeds 2^62 - 1")
  }
  append_bytes_into(output, encoded)
}
