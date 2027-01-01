///|
/// Custom root files and whether the MsQuic/OpenSSL default verify paths are
/// also trusted.
///
/// `system = false` trusts only `paths`: MoonBit owns the verification policy
/// (roots, host name and DNS/IP mode, hostname matching flags, and verification
/// time) and the OpenSSL primitive verifies the presented chain, signature,
/// validity window, and host name against a private store built from those PEM
/// bytes, so no process-wide state is touched and OpenSSL's default verify
/// paths are never consulted. `system = true` loads `paths` into MsQuic's credential
/// together with the OpenSSL default verify paths, which OpenSSL reads from
/// `SSL_CERT_FILE` / `SSL_CERT_DIR` (or its compiled-in defaults) at
/// credential load time; the process environment is only read, never changed.
///
/// `system = true` delegates to OpenSSL's default verify paths through MsQuic
/// and does not validate whether those default paths exist or load
/// successfully; only the configured `paths` are read and validated here.
#derive(Debug)
pub(all) struct TrustRoots {
  /// PEM files of trusted root certificates; each must contain at least one
  /// `CERTIFICATE` block.
  paths : Array[String]
  /// Also verify against the MsQuic/OpenSSL default verify paths. When
  /// `system = false`, only `paths` are trusted. An empty `paths` list with `system = true`
  /// is equivalent to `System`; an empty list with `system = false` is
  /// rejected because no certificate could ever verify.
  system : Bool
}

///|
#warnings("-missing_doc")
#derive(Debug)
pub(all) struct TrustFingerprints {
  /// DER-encoded SHA-256 digests of accepted leaf certificates. Each entry
  /// must be exactly 32 bytes.
  sha256 : Array[Bytes]
}

///|
/// How a native client verifies the server certificate.
#derive(Debug)
#non_exhaustive
pub(all) enum Trust {
  /// Verify the server certificate against the platform's system roots and
  /// the server host name.
  System
  /// Verify against the PEM root files in `TrustRoots::paths`, and also
  /// against the MsQuic/OpenSSL default verify paths when
  /// `TrustRoots::system` is true. Custom roots are supported on Linux with
  /// the MsQuic OpenSSL backend; other platforms fail closed with an
  /// unsupported error instead of falling back to system roots. See
  /// `TrustRoots` for the default-verify-path behavior of `system = false`
  /// and `system = true`.
  Roots(TrustRoots)
  /// Accept only a leaf certificate whose DER-encoded SHA-256 digest equals
  /// one of `TrustFingerprints::sha256`. Fingerprint pinning bypasses the CA
  /// chain and server host-name check, like the browser WebTransport
  /// `serverCertificateHashes` option. A certificate event with empty DER is
  /// rejected.
  Fingerprints(TrustFingerprints)
  /// Accept any server certificate. This disables authentication and must
  /// only be used for local testing.
  Insecure
}

///|
#warnings("-missing_doc")
pub fn Trust::roots(paths : Array[String], system~ : Bool = false) -> Trust {
  Roots({ paths, system, })
}

///|
#warnings("-missing_doc")
pub fn Trust::fingerprints(sha256 : Array[Bytes]) -> Trust {
  Fingerprints({ sha256, })
}

///|
let max_tls_material_bytes : Int32 = 4 * 1024 * 1024

///|
let tls_material_initial_read_capacity : Int32 = 4096

///|
/// Permission mode (`0600`) for temporary TLS files written for MsQuic.
let private_temp_file_mode : Int32 = 384

///|
fn transport_error_from_file_status(
  code : Int32,
  detail : Int32,
  action : String,
  path : String,
) -> TransportError {
  if code == file_status_open {
    TransportError("\{action}: \{path} (open failed, errno \{detail})")
  } else if code == file_status_stat {
    TransportError("\{action}: \{path} (stat failed, errno \{detail})")
  } else if code == file_status_not_regular {
    TransportError("\{action}: \{path} is not a regular file")
  } else if code == file_status_too_large {
    TransportError(
      "\{action}: \{path} is larger than \{max_tls_material_bytes} bytes",
    )
  } else if code == file_status_read {
    TransportError("\{action}: \{path} (read failed, errno \{detail})")
  } else if code == file_status_out_of_memory {
    TransportError("\{action}: out of memory reading \{path}")
  } else if code == file_status_write {
    TransportError("\{action}: \{path} (write failed, errno \{detail})")
  } else {
    TransportError("\{action}: \{path} (error \{code}/\{detail})")
  }
}

///|
fn read_tls_material(path : String) -> Bytes raise TransportError {
  let path_cstr = @utf8.encode(path) + b"\x00"
  let status = Bytes::make(8, 0)
  let data = native_file_read(
    path_cstr, max_tls_material_bytes, tls_material_initial_read_capacity, status,
  )
  let code = read_i32_le(status, 0)
  let detail = read_i32_le(status, 4)
  if code != 0 {
    raise transport_error_from_file_status(
      code, detail, "could not read TLS file", path,
    )
  }
  data
}

///|
fn validate_pem_certificates(
  path : String,
  data : Bytes,
) -> Unit raise TransportError {
  let blocks = @pem.decode(data) catch {
    _ => raise TransportError("TLS file is not valid PEM: \{path}")
  }
  let mut found = false
  for block in blocks {
    if block.label == "CERTIFICATE" {
      found = true
    }
  }
  if !found {
    raise TransportError("TLS file contains no CERTIFICATE block: \{path}")
  }
}

///|
fn concat_pem_chunks(chunks : Array[Bytes]) -> Bytes {
  let out : Array[Byte] = []
  for index in 0..<chunks.length() {
    if index > 0 {
      out.push(b'\n')
    }
    for byte in chunks[index] {
      out.push(byte)
    }
  }
  Bytes::from_array(out)
}

///|
fn write_private_temp_file(
  prefix : String,
  data : Bytes,
  purpose : String,
) -> String raise TransportError {
  let status = Bytes::make(8, 0)
  let path = native_file_write_temp(
    @utf8.encode(prefix) + b"\x00",
    data,
    data.length(),
    private_temp_file_mode,
    status,
  )
  let code = read_i32_le(status, 0)
  let detail = read_i32_le(status, 4)
  if code != 0 {
    raise TransportError(
      "could not create temporary TLS \{purpose} file (error \{code}/\{detail})",
    )
  }
  @utf8.decode_lossy(path)
}

///|
fn remove_temp_file(path : String) -> Unit {
  ignore(native_file_remove(@utf8.encode(path) + b"\x00"))
}

///|
fn validate_trust_path(path : String) -> Unit raise TransportError {
  if path.is_empty() || path.contains("\u0000") || path.length() > 4095 {
    raise TransportError("invalid TLS root certificate path")
  }
}

///|
fn validate_fingerprint_bytes(sha256 : Bytes) -> Unit raise TransportError {
  if sha256.length() != 32 {
    raise TransportError(
      "TLS fingerprint must be 32 bytes (SHA-256), got \{sha256.length()}",
    )
  }
}

///|
/// ASCII whitespace anywhere in the value is ignored; the hex digits must
/// decode to exactly 32 bytes.
pub fn Trust::from_fingerprint_hex(
  value : String,
) -> Trust raise TransportError {
  let digits : Array[Int32] = []
  for byte in @utf8.encode(value) {
    let code = byte.to_int()
    if code == 0x20 || code == 0x09 || code == 0x0a || code == 0x0d {
      continue
    }
    let nibble = if code >= 0x30 && code <= 0x39 {
      code - 0x30
    } else if code >= 0x41 && code <= 0x46 {
      code - 0x41 + 10
    } else if code >= 0x61 && code <= 0x66 {
      code - 0x61 + 10
    } else {
      raise TransportError(
        "invalid TLS fingerprint (expected hex-encoded SHA-256): \{value}",
      )
    }
    digits.push(nibble)
  }
  if digits.length() % 2 != 0 {
    raise TransportError(
      "invalid TLS fingerprint (expected hex-encoded SHA-256): \{value}",
    )
  }
  let byte_len = digits.length() / 2
  let out : Array[Byte] = []
  for index in 0..<byte_len {
    out.push(((digits[index * 2] << 4) | digits[index * 2 + 1]).to_byte())
  }
  let out = Bytes::from_array(out)
  if out.length() != 32 {
    raise TransportError(
      "TLS fingerprint must be 32 bytes (SHA-256), got \{out.length()}",
    )
  }
  Trust::fingerprints([out])
}

///|
#warnings("-missing_doc")
pub fn Trust::fingerprints_from_hex(
  values : Array[String],
) -> Trust raise TransportError {
  let pins : Array[Bytes] = []
  for value in values {
    let pin = match Trust::from_fingerprint_hex(value) {
      Fingerprints({ sha256, }) => sha256[0]
      _ => raise TransportError("invalid TLS fingerprint")
    }
    pins.push(pin)
  }
  let trust = Trust::fingerprints(pins)
  trust.validate()
  trust
}

///|
/// Reject trust configurations that could never verify a peer or that would
/// silently ignore configured material.
pub fn Trust::validate(self : Trust) -> Unit raise TransportError {
  match self {
    System => ()
    Insecure => ()
    Roots({ paths, system, }) => {
      if paths.is_empty() {
        if !system {
          raise TransportError(
            "no TLS trust roots: provide at least one root certificate file or enable system roots",
          )
        }
      }
      for path in paths {
        validate_trust_path(path)
      }
    }
    Fingerprints({ sha256, }) => {
      if sha256.is_empty() {
        raise TransportError("TLS fingerprint pin list must not be empty")
      }
      for pin in sha256 {
        validate_fingerprint_bytes(pin)
      }
    }
  }
}

///|
priv struct ClientCredential {
  mode : Int32
  ca_path : Bytes
  temp_path : String?
  pins : Array[Bytes]
  verify_roots_pem : Bytes?
}

///|
fn prepare_client_credential(
  trust : Trust,
) -> ClientCredential raise TransportError {
  trust.validate()
  match trust {
    System =>
      {
        mode: credential_mode_system,
        ca_path: b"",
        temp_path: None,
        pins: [],
        verify_roots_pem: None,
      }
    Insecure =>
      {
        mode: credential_mode_insecure,
        ca_path: b"",
        temp_path: None,
        pins: [],
        verify_roots_pem: None,
      }
    Fingerprints({ sha256, }) =>
      {
        mode: credential_mode_fingerprints,
        ca_path: b"",
        temp_path: None,
        pins: sha256,
        verify_roots_pem: None,
      }
    Roots({ paths, system, }) =>
      if paths.is_empty() {
        {
          mode: credential_mode_system,
          ca_path: b"",
          temp_path: None,
          pins: [],
          verify_roots_pem: None,
        }
      } else {
        if !native_tls_custom_roots_supported() {
          raise TransportError(
            "custom TLS roots are only supported with the MsQuic OpenSSL backend on Linux",
          )
        }
        let chunks : Array[Bytes] = []
        for path in paths {
          let data = read_tls_material(path)
          validate_pem_certificates(path, data)
          chunks.push(data)
        }
        if !system {
          {
            mode: credential_mode_roots_deferred,
            ca_path: b"",
            temp_path: None,
            pins: [],
            verify_roots_pem: Some(concat_pem_chunks(chunks)),
          }
        } else if paths.length() == 1 {
          {
            mode: credential_mode_roots,
            ca_path: @utf8.encode(paths[0]) + b"\x00",
            temp_path: None,
            pins: [],
            verify_roots_pem: None,
          }
        } else {
          let bundle = concat_pem_chunks(chunks)
          let temp_path = write_private_temp_file("moq-ca-", bundle, "CA")
          {
            mode: credential_mode_roots,
            ca_path: @utf8.encode(temp_path) + b"\x00",
            temp_path: Some(temp_path),
            pins: [],
            verify_roots_pem: None,
          }
        }
      }
  }
}

///|
fn fingerprint_pins_match(pins : Array[Bytes], digest : Bytes) -> Bool {
  let mut matched = false
  for pin in pins {
    if pin.length() == digest.length() {
      let mut same = true
      for index in 0..<digest.length() {
        if pin[index] != digest[index] {
          same = false
        }
      }
      if same {
        matched = true
      }
    }
  }
  matched
}

///|
/// Classify a server name for hostname verification. A colon means an IPv6
/// literal and a dotted string of digits means an IPv4 literal; anything else
/// is verified as a DNS name. Malformed IP literals fail in the primitive
/// instead of silently falling back to a DNS-name match.
fn tls_host_is_ip(host : String) -> Bool {
  let bytes = @utf8.encode(host)
  let mut has_colon = false
  let mut has_dot = false
  let mut digits_and_dots = true
  for byte in bytes {
    let code = byte.to_int()
    if code == 0x3a {
      has_colon = true
    }
    if code == 0x2e {
      has_dot = true
    }
    if !((code >= 0x30 && code <= 0x39) || code == 0x2e) {
      digits_and_dots = false
    }
  }
  has_colon || (has_dot && digits_and_dots)
}

///|
fn tls_verify_failure_message(status : Int32, detail : Int32) -> String {
  "server certificate verification failed against configured roots (status \{status}, detail \{detail})"
}
