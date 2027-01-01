///|
/// Server listen status codes sent from MoonBit to `msquic.c`.
///
/// The C stub reports which primitive failed using these caller-defined
/// codes, so this type is the single source of truth. Field order is the order
/// of `ServerStatusCodes::to_bytes` and must match `struct server_status_codes`
/// in `msquic.c`.
#derive(Debug, Eq)
struct ServerStatusCodes {
  ok : Int32
  cert_missing : Int32
  cert_inaccessible : Int32
  cert_not_file : Int32
  cert_unreadable : Int32
  key_missing : Int32
  key_inaccessible : Int32
  key_not_file : Int32
  key_unreadable : Int32
  invalid_host : Int32
  host_no_address : Int32
  out_of_memory : Int32
  msquic_open : Int32
  registration : Int32
  configuration : Int32
  credential : Int32
  listener_open : Int32
  listener_start : Int32
  invalid_argument : Int32
}

///|
fn ServerStatusCodes::new() -> ServerStatusCodes {
  {
    ok: 0,
    cert_missing: 1,
    cert_inaccessible: 2,
    cert_not_file: 3,
    cert_unreadable: 4,
    key_missing: 5,
    key_inaccessible: 6,
    key_not_file: 7,
    key_unreadable: 8,
    invalid_host: 9,
    host_no_address: 10,
    out_of_memory: 11,
    msquic_open: 12,
    registration: 13,
    configuration: 14,
    credential: 15,
    listener_open: 16,
    listener_start: 17,
    invalid_argument: 18,
  }
}

///|
fn ServerStatusCodes::to_bytes(self : ServerStatusCodes) -> Bytes {
  pack_i32_values([
    self.ok,
    self.cert_missing,
    self.cert_inaccessible,
    self.cert_not_file,
    self.cert_unreadable,
    self.key_missing,
    self.key_inaccessible,
    self.key_not_file,
    self.key_unreadable,
    self.invalid_host,
    self.host_no_address,
    self.out_of_memory,
    self.msquic_open,
    self.registration,
    self.configuration,
    self.credential,
    self.listener_open,
    self.listener_start,
    self.invalid_argument,
  ])
}
