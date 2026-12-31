///|
priv struct TestDerNode {
  tag : Int32
  tlv_start : Int32
  content_start : Int32
  content_end : Int32
}

///|
fn test_der_length(data : Bytes, offset : Int32) -> (Int32, Int32)? {
  if offset >= data.length() {
    return None
  }
  let first = data[offset].to_int()
  if first < 0x80 {
    return Some((1, first))
  }
  let count = first & 0x7f
  if count == 0 || count > 4 || offset + 1 + count > data.length() {
    return None
  }
  let mut length = 0
  for index in 0..<count {
    length = (length << 8) | data[offset + 1 + index].to_int()
  }
  Some((1 + count, length))
}

///|
fn test_der_node(data : Bytes, offset : Int32) -> TestDerNode? {
  if offset >= data.length() {
    return None
  }
  let length_info = match test_der_length(data, offset + 1) {
    Some(value) => value
    None => return None
  }
  let (length_bytes, length) = length_info
  let content_start = offset + 1 + length_bytes
  let content_end = content_start + length
  if content_end > data.length() {
    return None
  }
  Some({
    tag: data[offset].to_int(),
    tlv_start: offset,
    content_start,
    content_end,
  })
}

///|
fn test_der_children(data : Bytes, node : TestDerNode) -> Array[TestDerNode] {
  let out : Array[TestDerNode] = []
  let mut offset = node.content_start
  while offset < node.content_end {
    match test_der_node(data, offset) {
      Some(child) => {
        out.push(child)
        offset = child.content_end
      }
      None => break
    }
  }
  out
}

///|
fn test_slice(data : Bytes, start : Int32, end : Int32) -> Bytes {
  let out : Array[Byte] = []
  for index in start..<end {
    out.push(data[index])
  }
  Bytes::from_array(out)
}

///|
fn test_node_bytes(data : Bytes, node : TestDerNode) -> Bytes {
  test_slice(data, node.content_start, node.content_end)
}

///|
fn test_verify_cert_signature(
  cert : Bytes,
  tbs : TestDerNode,
  sig_der : Bytes,
  qx : @bigint.BigInt,
  qy : @bigint.BigInt,
) -> Bool {
  let sig_root = match test_der_node(sig_der, 0) {
    Some(node) => node
    None => return false
  }
  let sig_parts = test_der_children(sig_der, sig_root)
  if sig_parts.length() != 2 {
    return false
  }
  let r = @bigint.BigInt::from_octets(test_node_bytes(sig_der, sig_parts[0]))
  let s = @bigint.BigInt::from_octets(test_node_bytes(sig_der, sig_parts[1]))
  let c = p256_curve
  let tbs_der = test_slice(cert, tbs.tlv_start, tbs.content_end)
  let digest = @sha256.sum256(tbs_der)
  let e = p256_scalar_mod(c, @bigint.BigInt::from_octets(digest))
  let w = p256_scalar_inv(c, s)
  let u1 = p256_scalar_mul(c, e, w)
  let u2 = p256_scalar_mul(c, r, w)
  let j1 = if u1.is_zero() {
    p256_infinity()
  } else {
    let (x, y) = p256_scalar_mult(c, u1, c.gx, c.gy)
    { x, y, z: @bigint.BigInt::from_int(1), }
  }
  let sum = if u2.is_zero() {
    j1
  } else {
    let (x2, y2) = p256_scalar_mult(c, u2, qx, qy)
    p256_add_affine(c, j1, x2, y2)
  }
  let (vx, _) = p256_to_affine(c, sum)
  p256_scalar_mod(c, vx).equal(r)
}

///|
test "generated certificate carries SAN, validity, ECDSA P-256 and a valid signature" {
  let utc_node = test_der_node(x509_time_der(1767225600UL), 0).unwrap()
  assert_eq(utc_node.tag, 0x17)
  assert_eq(
    @utf8.decode_lossy(test_node_bytes(x509_time_der(1767225600UL), utc_node)),
    "260101000000Z",
  )
  let generalized = x509_time_der(2524608000UL)
  let generalized_node = test_der_node(generalized, 0).unwrap()
  assert_eq(generalized_node.tag, 0x18)
  assert_eq(
    @utf8.decode_lossy(test_node_bytes(generalized, generalized_node)),
    "20500101000000Z",
  )
  let generated = generate_self_signed_certificate(
    ["localhost", "127.0.0.1", "::1"],
    1767225600UL,
  )
  let cert = generated.cert_der
  let root = test_der_node(cert, 0).unwrap()
  assert_eq(root.tag, 0x30)
  let top = test_der_children(cert, root)
  assert_eq(top.length(), 3)
  let tbs = top[0]
  let tbs_children = test_der_children(cert, tbs)
  assert_eq(tbs_children.length(), 8)
  let serial_node = tbs_children[1]
  assert_eq(serial_node.tag, 0x02)
  let serial_bytes = test_node_bytes(cert, serial_node)
  assert_eq(serial_bytes.length(), 16)
  assert_true((serial_bytes[0].to_int() & 0x80) == 0)
  let mut serial_nonzero = false
  for byte in serial_bytes {
    if byte != b'\x00' {
      serial_nonzero = true
    }
  }
  assert_true(serial_nonzero)
  let subject = tbs_children[5]
  let subject_children = test_der_children(cert, subject)
  assert_eq(subject_children.length(), 1)
  let rdn_set = subject_children[0]
  assert_eq(rdn_set.tag, 0x31)
  let rdn_children = test_der_children(cert, rdn_set)
  assert_eq(rdn_children.length(), 1)
  let attribute = rdn_children[0]
  assert_eq(attribute.tag, 0x30)
  let attribute_children = test_der_children(cert, attribute)
  assert_eq(attribute_children.length(), 2)
  assert_eq(attribute_children[1].tag, 0x0c)
  let common_name = @utf8.decode_lossy(
    test_node_bytes(cert, attribute_children[1]),
  )
  assert_true(common_name.length() <= 64)
  assert_eq(common_name, "moq-mbt")
  let validity = tbs_children[4]
  let validity_children = test_der_children(cert, validity)
  assert_eq(
    @utf8.decode_lossy(test_node_bytes(cert, validity_children[0])),
    "251231000000Z",
  )
  assert_eq(
    @utf8.decode_lossy(test_node_bytes(cert, validity_children[1])),
    "260114000000Z",
  )
  let spki = tbs_children[6]
  let spki_children = test_der_children(cert, spki)
  let public_key = test_node_bytes(cert, spki_children[1])
  assert_eq(public_key.length(), 66)
  assert_eq(public_key[0], b'\x00')
  assert_eq(public_key[1], b'\x04')
  let point = test_slice(public_key, 2, public_key.length())
  let qx = @bigint.BigInt::from_octets(point[:32])
  let qy = @bigint.BigInt::from_octets(point[32:64])
  let signature = top[2]
  let signature_bits = test_node_bytes(cert, signature)
  assert_eq(signature_bits[0], b'\x00')
  let sig_der = test_slice(signature_bits, 1, signature_bits.length())
  assert_true(test_verify_cert_signature(cert, tbs, sig_der, qx, qy))
  let extensions_node = tbs_children[7]
  assert_eq(extensions_node.tag, 0xa3)
  let extensions = test_der_children(
    cert,
    test_der_node(cert, extensions_node.content_start).unwrap(),
  )
  let mut found_san = false
  let mut found_basic_constraints = false
  let mut found_key_usage = false
  for extension in extensions {
    let parts = test_der_children(cert, extension)
    assert_true(parts.length() >= 2)
    if test_node_bytes(cert, parts[0]) == b"\x55\x1d\x11" {
      found_san = true
      let value = test_node_bytes(cert, parts[parts.length() - 1])
      let san = test_der_node(value, 0).unwrap()
      let names = test_der_children(value, san)
      assert_eq(names.length(), 3)
      assert_eq(names[0].tag, 0x82)
      assert_eq(
        @utf8.decode_lossy(test_node_bytes(value, names[0])),
        "localhost",
      )
      assert_eq(names[1].tag, 0x87)
      assert_eq(test_node_bytes(value, names[1]), b"\x7f\x00\x00\x01")
      assert_eq(names[2].tag, 0x87)
      assert_eq(
        test_node_bytes(value, names[2]),
        b"\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x01",
      )
    }
    if test_node_bytes(cert, parts[0]) == b"\x55\x1d\x13" {
      found_basic_constraints = true
      assert_eq(parts.length(), 3)
      assert_eq(test_node_bytes(cert, parts[1]), b"\xff")
      assert_eq(test_node_bytes(cert, parts[2]), b"\x30\x00")
    }
    if test_node_bytes(cert, parts[0]) == b"\x55\x1d\x0f" {
      found_key_usage = true
      assert_eq(parts.length(), 3)
      assert_eq(test_node_bytes(cert, parts[1]), b"\xff")
      assert_eq(test_node_bytes(cert, parts[2]), b"\x03\x02\x07\x80")
    }
  }
  assert_true(found_san)
  assert_true(found_basic_constraints)
  assert_true(found_key_usage)
  let cert_blocks = @pem.decode(generated.cert_pem) catch { _ => [] }
  assert_eq(cert_blocks.length(), 1)
  assert_eq(cert_blocks[0].label, "CERTIFICATE")
  assert_eq(cert_blocks[0].bytes, cert)
  let key_blocks = @pem.decode(generated.key_pem) catch { _ => [] }
  assert_eq(key_blocks.length(), 1)
  assert_eq(key_blocks[0].label, "PRIVATE KEY")
  assert_eq(@sha256.sum256(cert).length(), 32)
}

///|
test "server host parsing distinguishes IP literals and DNS names" {
  assert_eq(parse_ipv4_bytes("127.0.0.1").unwrap(), b"\x7f\x00\x00\x01")
  assert_true(parse_ipv4_bytes("256.0.0.1") is None)
  assert_true(parse_ipv4_bytes("1.2.3") is None)
  assert_true(parse_ipv4_bytes("01.2.3.4") is None)
  assert_eq(
    parse_ipv6_bytes("::1").unwrap(),
    b"\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x01",
  )
  assert_eq(
    parse_ipv6_bytes("2001:db8::1").unwrap(),
    b"\x20\x01\x0d\xb8\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x01",
  )
  assert_eq(
    parse_ipv6_bytes("::ffff:192.0.2.1").unwrap(),
    b"\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\xff\xff\xc0\x00\x02\x01",
  )
  assert_true(parse_ipv6_bytes(":::1") is None)
  assert_true(parse_ipv6_bytes("1::2::3") is None)
  assert_true(parse_ipv6_bytes("1:2:3:4:5:6:7:8:9") is None)
  match classify_server_host("localhost") {
    Dns => ()
    _ => fail("expected DNS host")
  }
  match classify_server_host("::1") {
    Ip(ip) => assert_eq(ip.length(), 16)
    _ => fail("expected IPv6 host")
  }
  let bad_dns = try {
    ignore(classify_server_host("-bad"))
    false
  } catch {
    TransportError(_) => true
    _ => false
  }
  assert_true(bad_dns)
  let bad_ip = try {
    ignore(classify_server_host("999.1.1.1"))
    false
  } catch {
    TransportError(_) => true
    _ => false
  }
  assert_true(bad_ip)
  let empty_hosts = try {
    validate_generated_hosts([])
    false
  } catch {
    TransportError(_) => true
    _ => false
  }
  assert_true(empty_hosts)
}

///|
test "ServerTls validates sources before listening" {
  let empty_files = try {
    ServerTls::files("", "key.pem").validate()
    ""
  } catch {
    TransportError(message) => message
    _ => "unexpected error"
  }
  assert_eq(empty_files, "invalid certificate path")
  let empty_key = try {
    ServerTls::files("cert.pem", "").validate()
    ""
  } catch {
    TransportError(message) => message
    _ => "unexpected error"
  }
  assert_eq(empty_key, "invalid private key path")
  let empty_hosts = try {
    ServerTls::generate([]).validate()
    ""
  } catch {
    TransportError(message) => message
    _ => "unexpected error"
  }
  assert_true(empty_hosts.contains("at least one host"))
  let bad_host = try {
    ServerTls::generate(["host name"]).validate()
    ""
  } catch {
    TransportError(message) => message
    _ => "unexpected error"
  }
  assert_true(bad_host.contains("invalid TLS host name"))
  ServerTls::generate(["localhost", "127.0.0.1", "::1"]).validate()
}
