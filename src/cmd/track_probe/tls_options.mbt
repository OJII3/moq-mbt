///|
/// TLS trust options shared by the normal probe commands and the interop
/// client. CLI flags append to environment-provided values; the final trust
/// policy rejects combinations that would ignore configured material.
priv struct TrustOptions {
  roots : Array[String]
  fingerprints : Array[String]
  mut system_roots : Bool?
  mut disable_verify : Bool
}

///|
fn TrustOptions::new() -> TrustOptions {
  { roots: [], fingerprints: [], system_roots: None, disable_verify: false, }
}

///|
fn trim_ascii_whitespace(text : String) -> String {
  let bytes = @utf8.encode(text)
  let start = 0
  let end = bytes.length()
  let mut first = start
  while first < end {
    let code = bytes[first].to_int()
    if code == 0x20 || code == 0x09 || code == 0x0a || code == 0x0d {
      first += 1
    } else {
      break
    }
  }
  let mut last = end
  while last > first {
    let code = bytes[last - 1].to_int()
    if code == 0x20 || code == 0x09 || code == 0x0a || code == 0x0d {
      last -= 1
    } else {
      break
    }
  }
  let out : Array[Byte] = []
  for index in first..<last {
    out.push(bytes[index])
  }
  @utf8.decode_lossy(Bytes::from_array(out))
}

///|
fn split_list(value : String) -> Array[String] {
  let out : Array[String] = []
  for piece in value.split(",") {
    let item = trim_ascii_whitespace(piece.to_owned())
    if !item.is_empty() {
      out.push(item)
    }
  }
  out
}

///|
fn parse_trust_bool(
  name : String,
  text : String,
) -> Bool raise @transport.TransportError {
  let lower = text.to_lower()
  if lower == "1" || lower == "true" || lower == "yes" || lower == "on" {
    true
  } else if lower == "0" || lower == "false" || lower == "no" || lower == "off" {
    false
  } else {
    raise TransportError(
      "invalid boolean value for \{name}: \{text} (expected true or false)",
    )
  }
}

///|
fn TrustOptions::from_env() -> TrustOptions raise @transport.TransportError {
  let options = TrustOptions::new()
  if interop_env_truthy("TLS_DISABLE_VERIFY") {
    options.disable_verify = true
  }
  match interop_env_nonempty("TLS_ROOT") {
    Some(value) =>
      for path in split_list(value) {
        options.roots.push(path)
      }
    None => ()
  }
  match interop_env_nonempty("TLS_FINGERPRINT") {
    Some(value) =>
      for fingerprint in split_list(value) {
        options.fingerprints.push(fingerprint)
      }
    None => ()
  }
  match interop_env_nonempty("TLS_SYSTEM_ROOTS") {
    Some(value) =>
      options.system_roots = Some(parse_trust_bool("TLS_SYSTEM_ROOTS", value))
    None => ()
  }
  options
}

///|
fn TrustOptions::set_insecure(self : TrustOptions) -> Unit {
  self.disable_verify = true
}

///|
/// Parse one trust option. Returns false when `arg` is not a trust option.
fn TrustOptions::parse_arg(
  self : TrustOptions,
  arg : String,
) -> Bool raise @transport.TransportError {
  if arg.has_prefix("--tls-root=") {
    self.roots.push(arg[11:].to_owned())
    true
  } else if arg.has_prefix("--tls-fingerprint=") {
    self.fingerprints.push(arg[18:].to_owned())
    true
  } else if arg.has_prefix("--tls-system-roots=") {
    let value = arg[19:].to_owned()
    self.system_roots = Some(parse_trust_bool("--tls-system-roots", value))
    true
  } else {
    false
  }
}

///|
fn TrustOptions::resolve(
  self : TrustOptions,
) -> @transport.Trust raise @transport.TransportError {
  if self.system_roots is Some(_) && self.roots.is_empty() {
    raise TransportError("--tls-system-roots requires at least one --tls-root")
  }
  if self.disable_verify {
    if !self.roots.is_empty() ||
      !self.fingerprints.is_empty() ||
      self.system_roots is Some(_) {
      raise TransportError(
        "--tls-disable-verify/--insecure cannot be combined with --tls-root, --tls-fingerprint, or --tls-system-roots",
      )
    }
    return Insecure
  }
  if !self.fingerprints.is_empty() {
    if !self.roots.is_empty() {
      raise TransportError(
        "--tls-fingerprint cannot be combined with --tls-root (fingerprint pinning bypasses CA verification)",
      )
    }
    return @transport.Trust::fingerprints_from_hex(self.fingerprints)
  }
  if self.roots.is_empty() {
    return System
  }
  let trust = @transport.Trust::roots(
    self.roots,
    system=self.system_roots == Some(true),
  )
  trust.validate()
  trust
}
