///|
/// Errors from generating or validating a self-signed certificate.
#warnings("-missing_doc")
#derive(Debug)
pub(all) suberror TlsGenerateError {
  TlsGenerateError(String)
}

///|
pub extend TlsGenerateError with @moonbitlang/core/debug.Debug::{to_repr}

///|
let generated_certificate_backdate_seconds : UInt64 = 24 * 60 * 60

///|
/// WebTransport accepts leaf certificates valid for at most 14 days.
let generated_certificate_validity_seconds : UInt64 = 14 * 24 * 60 * 60

///|
let generated_certificate_serial_bytes : Int32 = 16

///|
let generated_certificate_scalar_bytes : Int32 = 32

///|
/// Fixed subject common name. The Subject Alternative Name extension carries
/// the requested hosts; this stays within the 64-character X.509 CN limit
/// regardless of the host list.
let generated_certificate_common_name : String = @protocol.native_probe_product_name

///|
fn bytes_from_hex(hex : String) -> Bytes {
  @hex.decode(hex) catch {
    _ => abort("invalid constant hex")
  }
}

///|
priv struct P256Curve {
  p : @bigint.BigInt
  n : @bigint.BigInt
  gx : @bigint.BigInt
  gy : @bigint.BigInt
  n_minus_2 : @bigint.BigInt
  p_minus_2 : @bigint.BigInt
}

///|
fn p256_big(hex : String) -> @bigint.BigInt {
  @bigint.BigInt::from_octets(bytes_from_hex(hex))
}

///|
let p256_curve : P256Curve = {
  p: p256_big(
    "ffffffff00000001000000000000000000000000ffffffffffffffffffffffff",
  ),
  n: p256_big(
    "ffffffff00000000ffffffffffffffffbce6faada7179e84f3b9cac2fc632551",
  ),
  gx: p256_big(
    "6b17d1f2e12c4247f8bce6e563a440f277037d812deb33a0f4a13945d898c296",
  ),
  gy: p256_big(
    "4fe342e2fe1a7f9b8ee7eb4a7c0f9e162bce33576b315ececbb6406837bf51f5",
  ),
  n_minus_2: p256_big(
    "ffffffff00000000ffffffffffffffffbce6faada7179e84f3b9cac2fc63254f",
  ),
  p_minus_2: p256_big(
    "ffffffff00000001000000000000000000000000fffffffffffffffffffffffd",
  ),
}

///|
priv struct JacPoint {
  x : @bigint.BigInt
  y : @bigint.BigInt
  z : @bigint.BigInt
}

///|
fn p256_mod(c : P256Curve, value : @bigint.BigInt) -> @bigint.BigInt {
  let reduced = value.mod(c.p)
  if reduced.compare_int(0) < 0 {
    reduced.add(c.p)
  } else {
    reduced
  }
}

///|
fn p256_mul(
  c : P256Curve,
  a : @bigint.BigInt,
  b : @bigint.BigInt,
) -> @bigint.BigInt {
  p256_mod(c, a.mul(b))
}

///|
fn p256_sqr(c : P256Curve, a : @bigint.BigInt) -> @bigint.BigInt {
  p256_mod(c, a.mul(a))
}

///|
fn p256_add_mod(
  c : P256Curve,
  a : @bigint.BigInt,
  b : @bigint.BigInt,
) -> @bigint.BigInt {
  p256_mod(c, a.add(b))
}

///|
fn p256_sub_mod(
  c : P256Curve,
  a : @bigint.BigInt,
  b : @bigint.BigInt,
) -> @bigint.BigInt {
  p256_mod(c, a.sub(b))
}

///|
fn p256_scalar_mod(c : P256Curve, value : @bigint.BigInt) -> @bigint.BigInt {
  let reduced = value.mod(c.n)
  if reduced.compare_int(0) < 0 {
    reduced.add(c.n)
  } else {
    reduced
  }
}

///|
fn p256_scalar_mul(
  c : P256Curve,
  a : @bigint.BigInt,
  b : @bigint.BigInt,
) -> @bigint.BigInt {
  p256_scalar_mod(c, a.mul(b))
}

///|
fn p256_scalar_add(
  c : P256Curve,
  a : @bigint.BigInt,
  b : @bigint.BigInt,
) -> @bigint.BigInt {
  p256_scalar_mod(c, a.add(b))
}

///|
fn p256_scalar_inv(c : P256Curve, value : @bigint.BigInt) -> @bigint.BigInt {
  p256_scalar_mod(c, value.pow(c.n_minus_2, modulus=c.n))
}

///|
fn p256_infinity() -> JacPoint {
  {
    x: @bigint.BigInt::from_int(1),
    y: @bigint.BigInt::from_int(1),
    z: @bigint.BigInt::from_int(0),
  }
}

///|
fn p256_is_infinity(point : JacPoint) -> Bool {
  point.z.is_zero()
}

///|
/// Jacobian point doubling for P-256's `a = -3`.
fn p256_double(c : P256Curve, point : JacPoint) -> JacPoint {
  if p256_is_infinity(point) || point.y.is_zero() {
    return p256_infinity()
  }
  let delta = p256_sqr(c, point.z)
  let gamma = p256_sqr(c, point.y)
  let beta = p256_mul(c, point.x, gamma)
  let x_minus_delta = p256_sub_mod(c, point.x, delta)
  let x_plus_delta = p256_add_mod(c, point.x, delta)
  let alpha = p256_mod(
    c,
    @bigint.BigInt::from_int(3).mul(x_minus_delta.mul(x_plus_delta)),
  )
  let alpha2 = p256_sqr(c, alpha)
  let eight_beta = beta.shl(3)
  let x3 = p256_mod(c, alpha2.sub(eight_beta))
  let y_plus_z = p256_add_mod(c, point.y, point.z)
  let y_plus_z2 = p256_sqr(c, y_plus_z)
  let z3 = p256_mod(c, y_plus_z2.sub(gamma).sub(delta))
  let four_beta = beta.shl(2)
  let four_beta_minus_x3 = p256_sub_mod(c, four_beta, x3)
  let gamma2 = p256_sqr(c, gamma)
  let y3 = p256_mod(c, alpha.mul(four_beta_minus_x3).sub(gamma2.shl(3)))
  { x: x3, y: y3, z: z3, }
}

///|
fn p256_add_affine(
  c : P256Curve,
  point : JacPoint,
  px : @bigint.BigInt,
  py : @bigint.BigInt,
) -> JacPoint {
  if p256_is_infinity(point) {
    return {
      x: p256_mod(c, px),
      y: p256_mod(c, py),
      z: @bigint.BigInt::from_int(1),
    }
  }
  let z1z1 = p256_sqr(c, point.z)
  let u2 = p256_mod(c, px.mul(z1z1))
  let s2 = p256_mod(c, py.mul(point.z.mul(z1z1)))
  let h = p256_sub_mod(c, u2, point.x)
  let r = p256_sub_mod(c, s2, point.y)
  if h.is_zero() {
    if r.is_zero() {
      return p256_double(c, point)
    }
    return p256_infinity()
  }
  let h2 = p256_sqr(c, h)
  let h3 = p256_mod(c, h.mul(h2))
  let u1h2 = p256_mod(c, point.x.mul(h2))
  let x3 = p256_mod(c, r.mul(r).sub(h3).sub(u1h2.shl(1)))
  let y3 = p256_mod(c, r.mul(u1h2.sub(x3)).sub(point.y.mul(h3)))
  let z3 = p256_mod(c, point.z.mul(h))
  { x: x3, y: y3, z: z3, }
}

///|
fn p256_to_affine(
  c : P256Curve,
  point : JacPoint,
) -> (@bigint.BigInt, @bigint.BigInt) {
  if p256_is_infinity(point) {
    return (@bigint.BigInt::from_int(0), @bigint.BigInt::from_int(0))
  }
  let z_inv = p256_mod(c, point.z.pow(c.p_minus_2, modulus=c.p))
  let z_inv2 = p256_sqr(c, z_inv)
  let z_inv3 = p256_mul(c, z_inv2, z_inv)
  (p256_mul(c, point.x, z_inv2), p256_mul(c, point.y, z_inv3))
}

///|
fn p256_scalar_mult(
  c : P256Curve,
  scalar : @bigint.BigInt,
  px : @bigint.BigInt,
  py : @bigint.BigInt,
) -> (@bigint.BigInt, @bigint.BigInt) {
  let bytes = scalar.to_octets()
  let mut acc = p256_infinity()
  for byte_index in 0..<bytes.length() {
    let byte = bytes[byte_index].to_int()
    for bit_index in 0..<8 {
      acc = p256_double(c, acc)
      let bit = (byte >> (7 - bit_index)) & 1
      if bit == 1 {
        acc = p256_add_affine(c, acc, px, py)
      }
    }
  }
  p256_to_affine(c, acc)
}

///|
fn random_bytes(
  random : (Int32) -> Bytes?,
  length : Int32,
) -> Bytes raise TlsGenerateError {
  match random(length) {
    Some(bytes) => bytes
    None => raise TlsGenerateError("secure random generator failed")
  }
}

///|
fn random_p256_scalar(
  c : P256Curve,
  random : (Int32) -> Bytes?,
) -> @bigint.BigInt raise TlsGenerateError {
  while true {
    let bytes = random_bytes(random, generated_certificate_scalar_bytes)
    let scalar = @bigint.BigInt::from_octets(bytes).mod(c.n)
    if !scalar.is_zero() {
      return scalar
    }
  }
  raise TlsGenerateError("could not generate a P-256 scalar")
}

///|
fn der_encode_length(length : Int32) -> Bytes {
  if length < 0x80 {
    return Bytes::from_array([length.to_byte()])
  }
  let little : Array[Byte] = []
  let mut remaining = length
  while remaining > 0 {
    little.push((remaining & 0xff).to_byte())
    remaining = remaining >> 8
  }
  let out : Array[Byte] = [(0x80 | little.length()).to_byte()]
  for index in 0..<little.length() {
    out.push(little[little.length() - 1 - index])
  }
  Bytes::from_array(out)
}

///|
fn concat_der(parts : Array[Bytes]) -> Bytes {
  let out : Array[Byte] = []
  for part in parts {
    for byte in part {
      out.push(byte)
    }
  }
  Bytes::from_array(out)
}

///|
fn der_tlv(tag : Int32, content : Bytes) -> Bytes {
  let out : Array[Byte] = [tag.to_byte()]
  for byte in der_encode_length(content.length()) {
    out.push(byte)
  }
  for byte in content {
    out.push(byte)
  }
  Bytes::from_array(out)
}

///|
fn der_sequence(parts : Array[Bytes]) -> Bytes {
  der_tlv(0x30, concat_der(parts))
}

///|
fn der_integer_uint(value : @bigint.BigInt) -> Bytes {
  let raw = value.to_octets()
  let mut start = 0
  while start + 1 < raw.length() && raw[start] == b'\x00' {
    start += 1
  }
  let body : Array[Byte] = []
  if (raw[start].to_int() & 0x80) != 0 {
    body.push(b'\x00')
  }
  for index in start..<raw.length() {
    body.push(raw[index])
  }
  der_tlv(0x02, Bytes::from_array(body))
}

///|
fn der_integer_small(value : Int32) -> Bytes {
  if value >= 0 && value < 0x80 {
    Bytes::from_array([0x02, 0x01, value.to_byte()])
  } else {
    der_integer_uint(@bigint.BigInt::from_int(value))
  }
}

///|
let der_oid_ecdsa_sha256 : Bytes = bytes_from_hex("06082a8648ce3d040302")

///|
let der_oid_ec_public_key : Bytes = bytes_from_hex("06072a8648ce3d0201")

///|
let der_oid_prime256v1 : Bytes = bytes_from_hex("06082a8648ce3d030107")

///|
let der_oid_common_name : Bytes = bytes_from_hex("0603550403")

///|
let der_oid_subject_alt_name : Bytes = bytes_from_hex("0603551d11")

///|
let der_oid_basic_constraints : Bytes = bytes_from_hex("0603551d13")

///|
let der_oid_key_usage : Bytes = bytes_from_hex("0603551d0f")

///|
let der_oid_ext_key_usage : Bytes = bytes_from_hex("0603551d25")

///|
let der_oid_server_auth : Bytes = bytes_from_hex("06082b06010505070301")

///|
priv enum ServerHostKind {
  Dns
  Ip(Bytes)
}

///|
fn parse_ipv4_bytes(text : String) -> Bytes? {
  if !text.contains(".") {
    return None
  }
  let parts = text.split(".").map(fn(part) { part.to_owned() }).collect()
  if parts.length() != 4 {
    return None
  }
  let out : Array[Byte] = []
  for part in parts {
    let bytes = @utf8.encode(part)
    if bytes.length() == 0 || bytes.length() > 3 {
      return None
    }
    if bytes.length() > 1 && bytes[0] == b'0' {
      return None
    }
    let mut value = 0
    for byte in bytes {
      let code = byte.to_int()
      if code < 0x30 || code > 0x39 {
        return None
      }
      value = value * 10 + (code - 0x30)
    }
    if value > 255 {
      return None
    }
    out.push(value.to_byte())
  }
  Some(Bytes::from_array(out))
}

///|
fn parse_hex_group(token : String) -> Int32? {
  let bytes = @utf8.encode(token)
  if bytes.length() == 0 || bytes.length() > 4 {
    return None
  }
  let mut value = 0
  for byte in bytes {
    let code = byte.to_int()
    let digit = if code >= 0x30 && code <= 0x39 {
      code - 0x30
    } else if code >= 0x41 && code <= 0x46 {
      code - 0x41 + 10
    } else if code >= 0x61 && code <= 0x66 {
      code - 0x61 + 10
    } else {
      return None
    }
    value = (value << 4) | digit
  }
  Some(value)
}

///|
fn parse_ipv6_side(side : String) -> (Array[Int32], Bool)? {
  if side.is_empty() {
    return Some(([], false))
  }
  let tokens = side.split(":").map(fn(part) { part.to_owned() }).collect()
  let groups : Array[Int32] = []
  let mut had_ipv4 = false
  for index in 0..<tokens.length() {
    let token = tokens[index]
    if token.is_empty() {
      return None
    }
    if token.contains(".") {
      if had_ipv4 || index + 1 != tokens.length() {
        return None
      }
      match parse_ipv4_bytes(token) {
        Some(ip) => {
          groups.push((ip[0].to_int() << 8) | ip[1].to_int())
          groups.push((ip[2].to_int() << 8) | ip[3].to_int())
          had_ipv4 = true
        }
        None => return None
      }
    } else {
      if had_ipv4 {
        return None
      }
      match parse_hex_group(token) {
        Some(value) => groups.push(value)
        None => return None
      }
    }
  }
  Some((groups, had_ipv4))
}

///|
fn parse_ipv6_bytes(text : String) -> Bytes? {
  if !text.contains(":") {
    return None
  }
  let sides = text.split("::").map(fn(part) { part.to_owned() }).collect()
  if sides.length() > 2 {
    return None
  }
  let has_ellipsis = sides.length() == 2
  let (left, left_v4) = match parse_ipv6_side(sides[0]) {
    Some(value) => value
    None => return None
  }
  let (right, _) = if has_ellipsis {
    match parse_ipv6_side(sides[1]) {
      Some(value) => value
      None => return None
    }
  } else {
    ([], false)
  }
  let groups : Array[Int32] = []
  if has_ellipsis {
    if left_v4 && !right.is_empty() {
      return None
    }
    let total = left.length() + right.length()
    if total >= 8 {
      return None
    }
    for group in left {
      groups.push(group)
    }
    for _ in 0..<(8 - total) {
      groups.push(0)
    }
    for group in right {
      groups.push(group)
    }
  } else {
    if left.length() != 8 {
      return None
    }
    for group in left {
      groups.push(group)
    }
  }
  let out : Array[Byte] = []
  for group in groups {
    out.push(((group >> 8) & 0xff).to_byte())
    out.push((group & 0xff).to_byte())
  }
  Some(Bytes::from_array(out))
}

///|
fn validate_dns_host(host : String) -> Unit raise TlsGenerateError {
  if host.length() == 0 || host.length() > 253 {
    raise TlsGenerateError("invalid TLS host name: \{host}")
  }
  let labels = host.split(".").map(fn(part) { part.to_owned() }).collect()
  for label in labels {
    let bytes = @utf8.encode(label)
    if bytes.length() == 0 || bytes.length() > 63 {
      raise TlsGenerateError("invalid TLS host name: \{host}")
    }
    for index in 0..<bytes.length() {
      let code = bytes[index].to_int()
      let alphanumeric = (code >= 0x30 && code <= 0x39) ||
        (code >= 0x41 && code <= 0x5a) ||
        (code >= 0x61 && code <= 0x7a)
      if !(alphanumeric || code == 0x2d) {
        raise TlsGenerateError("invalid TLS host name: \{host}")
      }
      if (index == 0 || index + 1 == bytes.length()) && code == 0x2d {
        raise TlsGenerateError("invalid TLS host name: \{host}")
      }
    }
  }
}

///|
fn classify_server_host(host : String) -> ServerHostKind raise TlsGenerateError {
  if host.is_empty() || host.length() > 253 || host.contains("\u0000") {
    raise TlsGenerateError("invalid TLS host name: \{host}")
  }
  if host.contains(":") {
    match parse_ipv6_bytes(host) {
      Some(ip) => return Ip(ip)
      None => raise TlsGenerateError("invalid TLS host name: \{host}")
    }
  }
  let bytes = @utf8.encode(host)
  let mut numeric_only = true
  for byte in bytes {
    let code = byte.to_int()
    if code != 0x2e && (code < 0x30 || code > 0x39) {
      numeric_only = false
    }
  }
  if numeric_only {
    match parse_ipv4_bytes(host) {
      Some(ip) => return Ip(ip)
      None => raise TlsGenerateError("invalid TLS host name: \{host}")
    }
  }
  validate_dns_host(host)
  Dns
}

///|
/// Validate that `hosts` is non-empty and every entry is a DNS name or an IPv4
/// or IPv6 literal.
pub fn validate_generated_hosts(
  hosts : Array[String],
) -> Unit raise TlsGenerateError {
  if hosts.is_empty() {
    raise TlsGenerateError(
      "TLS certificate generation requires at least one host",
    )
  }
  for host in hosts {
    ignore(classify_server_host(host))
  }
}

///|
fn subject_alt_name_value(
  hosts : Array[String],
) -> Bytes raise TlsGenerateError {
  let names : Array[Bytes] = []
  for host in hosts {
    match classify_server_host(host) {
      Dns => names.push(der_tlv(0x82, @utf8.encode(host)))
      Ip(ip) => names.push(der_tlv(0x87, ip))
    }
  }
  der_tlv(0x30, concat_der(names))
}

///|
fn x509_extension(oid : Bytes, critical : Bool, value : Bytes) -> Bytes {
  let parts : Array[Bytes] = [oid]
  if critical {
    parts.push(der_tlv(0x01, b"\xff"))
  }
  parts.push(der_tlv(0x04, value))
  der_sequence(parts)
}

///|
fn x509_name(common_name : String) -> Bytes {
  let attribute = der_sequence([
    der_oid_common_name,
    der_tlv(0x0c, @utf8.encode(common_name)),
  ])
  der_sequence([der_tlv(0x31, attribute)])
}

///|
fn utc_time_parts(
  seconds : UInt64,
) -> (UInt64, UInt64, UInt64, UInt64, UInt64, UInt64) {
  let days = seconds / 86400
  let rem = seconds % 86400
  let hour = rem / 3600
  let minute = rem % 3600 / 60
  let second = rem % 60
  let z = days + 719468UL
  let era = z / 146097UL
  let doe = z - era * 146097UL
  let yoe = (doe - doe / 1460UL + doe / 36524UL - doe / 146096UL) / 365UL
  let y = yoe + era * 400UL
  let doy = doe - (365UL * yoe + yoe / 4UL - yoe / 100UL)
  let mp = (5UL * doy + 2UL) / 153UL
  let day = doy - (153UL * mp + 2UL) / 5UL + 1UL
  let month = if mp < 10UL { mp + 3UL } else { mp - 9UL }
  let year = if month <= 2UL { y + 1UL } else { y }
  (year, month, day, hour, minute, second)
}

///|
fn two_digit_text(value : UInt64) -> String {
  if value < 10 {
    "0\{value}"
  } else {
    "\{value}"
  }
}

///|
fn x509_time_der(seconds : UInt64) -> Bytes {
  let (year, month, day, hour, minute, second) = utc_time_parts(seconds)
  let tail = "\{two_digit_text(month)}\{two_digit_text(day)}\{two_digit_text(hour)}\{two_digit_text(minute)}\{two_digit_text(second)}Z"
  if year >= 2050UL {
    der_tlv(0x18, @utf8.encode("\{year}\{tail}"))
  } else {
    der_tlv(0x17, @utf8.encode("\{two_digit_text(year % 100)}\{tail}"))
  }
}

///|
fn ecdsa_sign_p256(
  c : P256Curve,
  private_key : @bigint.BigInt,
  message : Bytes,
  random : (Int32) -> Bytes?,
) -> Bytes raise TlsGenerateError {
  let digest = @sha256.sum256(message)
  let e = p256_scalar_mod(c, @bigint.BigInt::from_octets(digest))
  while true {
    let k = random_p256_scalar(c, random)
    let (rx, _) = p256_scalar_mult(c, k, c.gx, c.gy)
    let r = p256_scalar_mod(c, rx)
    if r.is_zero() {
      continue
    }
    let k_inv = p256_scalar_inv(c, k)
    let sum = p256_scalar_add(c, e, p256_scalar_mul(c, r, private_key))
    let s = p256_scalar_mul(c, k_inv, sum)
    if s.is_zero() {
      continue
    }
    return der_sequence([der_integer_uint(r), der_integer_uint(s)])
  }
  raise TlsGenerateError("could not sign certificate")
}

///|
/// Generated self-signed leaf certificate and its PKCS#8 private key.
pub(all) struct GeneratedCertificate {
  cert_der : Bytes
  cert_pem : Bytes
  key_pem : Bytes
}

///|
fn pkcs8_private_key_der(
  private_key : @bigint.BigInt,
  pub_x : @bigint.BigInt,
  pub_y : @bigint.BigInt,
) -> Bytes {
  let point = concat_der([
    b"\x04",
    pub_x.to_octets(length=32),
    pub_y.to_octets(length=32),
  ])
  let ec_private_key = der_sequence([
    der_integer_small(1),
    der_tlv(0x04, private_key.to_octets(length=32)),
    der_tlv(0xa0, der_oid_prime256v1),
    der_tlv(0xa1, der_tlv(0x03, concat_der([b"\x00", point]))),
  ])
  der_sequence([
    der_integer_small(0),
    der_sequence([der_oid_ec_public_key, der_oid_prime256v1]),
    der_tlv(0x04, ec_private_key),
  ])
}

///|
/// Generate a self-signed ECDSA P-256 certificate for `hosts`. `now_seconds`
/// is the Unix time used for the validity window; `random` supplies the random
/// bytes for the private key, nonce, and serial number and is injected by the
/// caller so this package stays free of platform I/O.
pub fn generate_self_signed_certificate(
  hosts : Array[String],
  now_seconds : UInt64,
  random~ : (Int32) -> Bytes?,
) -> GeneratedCertificate raise TlsGenerateError {
  validate_generated_hosts(hosts)
  let c = p256_curve
  let private_key = random_p256_scalar(c, random)
  let (pub_x, pub_y) = p256_scalar_mult(c, private_key, c.gx, c.gy)
  let point = concat_der([
    b"\x04",
    pub_x.to_octets(length=32),
    pub_y.to_octets(length=32),
  ])
  let serial_bytes = random_bytes(random, generated_certificate_serial_bytes)
  let serial_raw : Array[Byte] = []
  for byte in serial_bytes {
    serial_raw.push(byte)
  }
  // Keep the DER INTEGER positive, non-zero, and exactly 16 bytes long.
  serial_raw[0] = ((serial_raw[0].to_int() & 0x7f) | 0x01).to_byte()
  let serial = @bigint.BigInt::from_octets(Bytes::from_array(serial_raw))
  let not_before = if now_seconds > generated_certificate_backdate_seconds {
    now_seconds - generated_certificate_backdate_seconds
  } else {
    0UL
  }
  let not_after = not_before + generated_certificate_validity_seconds
  let sig_alg = der_sequence([der_oid_ecdsa_sha256])
  let name = x509_name(generated_certificate_common_name)
  let validity = der_sequence([
    x509_time_der(not_before),
    x509_time_der(not_after),
  ])
  let subject_public_key = der_tlv(0x03, concat_der([b"\x00", point]))
  let spki = der_sequence([
    der_sequence([der_oid_ec_public_key, der_oid_prime256v1]),
    subject_public_key,
  ])
  let extensions = der_tlv(
    0xa3,
    der_sequence([
      x509_extension(
        der_oid_subject_alt_name,
        false,
        subject_alt_name_value(hosts),
      ),
      x509_extension(der_oid_basic_constraints, true, der_sequence([])),
      x509_extension(der_oid_key_usage, true, der_tlv(0x03, b"\x07\x80")),
      x509_extension(
        der_oid_ext_key_usage,
        false,
        der_sequence([der_oid_server_auth]),
      ),
    ]),
  )
  let tbs = der_sequence([
    der_tlv(0xa0, der_integer_small(2)),
    der_integer_uint(serial),
    sig_alg,
    name,
    validity,
    name,
    spki,
    extensions,
  ])
  let signature = ecdsa_sign_p256(c, private_key, tbs, random)
  let cert_der = der_sequence([
    tbs,
    sig_alg,
    der_tlv(0x03, concat_der([b"\x00", signature])),
  ])
  let key_der = pkcs8_private_key_der(private_key, pub_x, pub_y)
  {
    cert_der,
    cert_pem: @pem.encode("CERTIFICATE", cert_der),
    key_pem: @pem.encode("PRIVATE KEY", key_der),
  }
}
