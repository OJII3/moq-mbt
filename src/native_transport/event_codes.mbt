///|
/// Event kind codes sent from MoonBit to `msquic.c`.
///
/// The C stub receives these values when a connection or listener is created
/// and tags every forwarded event with them, so this type is the single source
/// of truth for the native event contract. Field order is the order of
/// `NativeEventCodes::to_bytes` and must match `struct event_codes` in
/// `msquic.c`. Codes start at 1 because 0 means "no event" (timeout) in the
/// pop result.
#derive(Debug, Eq)
struct NativeEventCodes {
  stream_data : Int32
  stream_peer_send_shutdown : Int32
  stream_peer_send_aborted : Int32
  stream_peer_receive_aborted : Int32
  stream_send_complete : Int32
  stream_send_shutdown_complete : Int32
  stream_shutdown_complete : Int32
  connection_connected : Int32
  connection_datagram_state_changed : Int32
  connection_datagram_received : Int32
  connection_datagram_send_state_changed : Int32
  connection_peer_shutdown : Int32
  connection_transport_shutdown : Int32
  connection_shutdown_complete : Int32
  connection_peer_stream_started : Int32
  event_queue_failed : Int32
  connection_peer_certificate_received : Int32
}

///|
fn NativeEventCodes::new() -> NativeEventCodes {
  {
    stream_data: 1,
    stream_peer_send_shutdown: 2,
    stream_peer_send_aborted: 3,
    stream_peer_receive_aborted: 4,
    stream_send_complete: 5,
    stream_send_shutdown_complete: 6,
    stream_shutdown_complete: 7,
    connection_connected: 8,
    connection_datagram_state_changed: 9,
    connection_datagram_received: 10,
    connection_datagram_send_state_changed: 11,
    connection_peer_shutdown: 12,
    connection_transport_shutdown: 13,
    connection_shutdown_complete: 14,
    connection_peer_stream_started: 15,
    event_queue_failed: 16,
    connection_peer_certificate_received: 17,
  }
}

///|
/// Pack signed 32-bit values as little-endian bytes for a C stub argument.
#trust_unsafe
fn pack_i32_values(values : Array[Int32]) -> Bytes {
  let data = FixedArray::make(values.length() * 4, b'\x00')
  for index, value in values {
    let offset = index * 4
    let bits = value.to_int64().reinterpret_as_uint64()
    data[offset] = (bits & 0xffUL).to_byte()
    data[offset + 1] = ((bits >> 8) & 0xffUL).to_byte()
    data[offset + 2] = ((bits >> 16) & 0xffUL).to_byte()
    data[offset + 3] = ((bits >> 24) & 0xffUL).to_byte()
  }
  data.unsafe_reinterpret_as_bytes()
}

///|
fn NativeEventCodes::to_bytes(self : NativeEventCodes) -> Bytes {
  let values : Array[Int32] = [
    self.stream_data,
    self.stream_peer_send_shutdown,
    self.stream_peer_send_aborted,
    self.stream_peer_receive_aborted,
    self.stream_send_complete,
    self.stream_send_shutdown_complete,
    self.stream_shutdown_complete,
    self.connection_connected,
    self.connection_datagram_state_changed,
    self.connection_datagram_received,
    self.connection_datagram_send_state_changed,
    self.connection_peer_shutdown,
    self.connection_transport_shutdown,
    self.connection_shutdown_complete,
    self.connection_peer_stream_started,
    self.event_queue_failed,
    self.connection_peer_certificate_received,
  ]
  pack_i32_values(values)
}
