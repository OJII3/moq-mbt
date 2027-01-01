///|
#external
priv type RawConnection

///|
#external
priv type RawStream

///|
#borrow(host, alpn, extra_alpn, ca_path, registration_name, event_codes)
extern "C" fn native_connect(
  host : Bytes,
  port : Int32,
  alpn : Bytes,
  alpn_len : Int32,
  extra_alpn : Bytes,
  extra_alpn_len : Int32,
  credential_mode : Int32,
  ca_path : Bytes,
  ca_path_len : Int32,
  max_peer_bidi_streams : Int32,
  max_peer_unidi_streams : Int32,
  handshake_timeout_ms : Int32,
  idle_timeout_ms : Int32,
  execution_profile : Int32,
  send_buffering : Bool,
  datagram_receive : Bool,
  registration_name : Bytes,
  event_codes : Bytes,
  event_codes_len : Int32,
) -> RawConnection = "moq_connection_connect"

///|
extern "C" fn native_connection_valid(connection : RawConnection) -> Bool = "moq_connection_valid"

///|
extern "C" fn native_set_peer_certificate_valid(
  connection : RawConnection,
  valid : Bool,
) -> Int32 = "moq_connection_set_peer_certificate_valid"

///|
extern "C" fn native_open_uni(connection : RawConnection) -> RawStream = "moq_connection_open_uni"

///|
extern "C" fn native_open_bidi(connection : RawConnection) -> RawStream = "moq_connection_open_bidi"

///|
extern "C" fn native_stream_id(
  connection : RawConnection,
  stream : RawStream,
) -> Int64 = "moq_connection_stream_id"

///|
#borrow(out)
extern "C" fn native_orig_dest_cid(
  connection : RawConnection,
  out : Bytes,
  capacity : Int32,
) -> Int32 = "moq_connection_orig_dest_cid"

///|
/// Close a stream handle and purge queued events whose kind is listed in
/// `purge_codes` (packed little-endian 32-bit event codes).
#borrow(purge_codes)
extern "C" fn native_stream_close(
  connection : RawConnection,
  stream : RawStream,
  purge_codes : Bytes,
  purge_codes_len : Int32,
) -> Unit = "moq_connection_stream_close"

///|
#borrow(data)
extern "C" fn native_send(
  connection : RawConnection,
  stream : RawStream,
  data : Bytes,
  length : Int32,
  fin : Bool,
) -> Int32 = "moq_connection_send"

///|
extern "C" fn native_abort_send(
  connection : RawConnection,
  stream : RawStream,
  error_code : Int64,
) -> Int32 = "moq_connection_abort_send"

///|
extern "C" fn native_stop_receiving(
  connection : RawConnection,
  stream : RawStream,
  error_code : Int64,
) -> Int32 = "moq_connection_stop_receiving"

///|
/// Writes the backend status and an allocation-failure flag into `result_out`
/// (two little-endian 32-bit values) without a numeric result-code contract.
#borrow(data, result_out)
extern "C" fn native_send_datagram(
  connection : RawConnection,
  data : Bytes,
  length : Int32,
  id : Int64,
  result_out : Bytes,
) -> Unit = "moq_connection_send_datagram"

///|
extern "C" fn native_pop(connection : RawConnection) -> Int32 = "moq_connection_pop"

///|
extern "C" fn native_pop_wait(
  connection : RawConnection,
  timeout_ms : Int32,
) -> Int32 = "moq_connection_pop_wait"

///|
extern "C" fn native_event_id(connection : RawConnection) -> Int64 = "moq_connection_event_id"

///|
extern "C" fn native_event_code(connection : RawConnection) -> Int64 = "moq_connection_event_code"

///|
/// Extra per-event payload: the completed send buffer length for
/// `stream_send_complete`.
extern "C" fn native_event_aux(connection : RawConnection) -> Int64 = "moq_connection_event_aux"

///|
extern "C" fn native_event_data(connection : RawConnection) -> Bytes = "moq_connection_event_data"

///|
extern "C" fn native_event_stream(connection : RawConnection) -> RawStream = "moq_connection_event_stream"

///|
/// Payload byte size of the event returned by the latest pop.
extern "C" fn native_event_size(connection : RawConnection) -> Int32 = "moq_connection_event_size"

///|
/// Raw receive-queue occupancy (bytes, events) after the latest pop.
#borrow(out)
extern "C" fn native_event_queue_state(
  connection : RawConnection,
  out : Bytes,
) -> Unit = "moq_connection_event_queue_state"

///|
/// Primitive receive-callback enable toggle; MoonBit decides when to call it.
extern "C" fn native_stream_receive_enabled(
  connection : RawConnection,
  stream : RawStream,
  enabled : Bool,
) -> Int32 = "moq_connection_stream_receive_enabled"

///|
extern "C" fn native_shutdown(
  connection : RawConnection,
  error_code : Int64,
) -> Unit = "moq_connection_shutdown"

///|
extern "C" fn native_shutdown_complete(connection : RawConnection) -> Bool = "moq_connection_shutdown_complete"

///|
extern "C" fn native_force_close(
  connection : RawConnection,
  error_code : Int64,
) -> Unit = "moq_connection_force_close"

///|
extern "C" fn native_abandon_keep_context(connection : RawConnection) -> Unit = "moq_connection_abandon_keep_context"

///|
extern "C" fn native_free(connection : RawConnection) -> Unit = "moq_connection_free"

///|
extern "C" fn native_sleep_ms(ms : Int32) -> Unit = "moq_sleep_ms"

///|
extern "C" fn native_monotonic_now_ms() -> UInt64 = "moq_monotonic_now_ms"

///|
/// Milliseconds from the platform monotonic clock.
pub fn monotonic_now_ms() -> UInt64 {
  native_monotonic_now_ms()
}

///|
#external
priv type RawServer

///|
#borrow(cert_path, key_path, host, alpn, extra_alpn, registration_name, event_codes, status_codes, status_out)
extern "C" fn native_server_listen(
  cert_path : Bytes,
  key_path : Bytes,
  host : Bytes,
  port : Int32,
  alpn : Bytes,
  alpn_len : Int32,
  extra_alpn : Bytes,
  extra_alpn_len : Int32,
  max_peer_bidi_streams : Int32,
  max_peer_unidi_streams : Int32,
  handshake_timeout_ms : Int32,
  idle_timeout_ms : Int32,
  execution_profile : Int32,
  send_buffering : Bool,
  datagram_receive : Bool,
  bind_address_family : Int32,
  registration_name : Bytes,
  event_codes : Bytes,
  event_codes_len : Int32,
  status_codes : Bytes,
  status_codes_len : Int32,
  status_out : Bytes,
) -> RawServer = "moq_server_listen"

///|
extern "C" fn native_server_valid(server : RawServer) -> Bool = "moq_server_valid"

///|
extern "C" fn native_server_accept(
  server : RawServer,
  timeout_ms : Int32,
) -> RawConnection = "moq_server_accept"

///|
extern "C" fn native_server_activity(server : RawServer) -> Int64 = "moq_server_activity"

///|
extern "C" fn native_server_wait(
  server : RawServer,
  activity : Int64,
  timeout_ms : Int32,
) -> Int64 = "moq_server_wait"

///|
extern "C" fn native_server_port(server : RawServer) -> Int32 = "moq_server_port"

///|
extern "C" fn native_server_close(server : RawServer) -> Unit = "moq_server_close"

///|
#borrow(path, status_out)
extern "C" fn native_file_read(
  path : Bytes,
  max_bytes : Int32,
  initial_capacity : Int32,
  status_out : Bytes,
) -> Bytes = "moq_file_read"

///|
#borrow(prefix, data, status_out)
extern "C" fn native_file_write_temp(
  prefix : Bytes,
  data : Bytes,
  length : Int32,
  mode : Int32,
  status_out : Bytes,
) -> Bytes = "moq_file_write_temp"

///|
#borrow(path)
extern "C" fn native_file_remove(path : Bytes) -> Int32 = "moq_file_remove"

///|
#borrow(out)
extern "C" fn native_secure_random(out : Bytes, length : Int32) -> Int32 = "moq_secure_random"

///|
extern "C" fn native_unix_time_seconds() -> UInt64 = "moq_unix_time_seconds"

///|
extern "C" fn native_tls_custom_roots_supported() -> Bool = "moq_tls_custom_roots_supported"

///|
/// Verify a presented server certificate chain against the supplied root PEM
/// bytes, host name, host-match mode/flags, and verification time. Writes the
/// status code (0 = trusted) and OpenSSL verify error into `result_out`.
#borrow(leaf_der, chain_der, roots_pem, host, result_out)
extern "C" fn native_tls_verify_server_chain(
  leaf_der : Bytes,
  leaf_len : Int32,
  chain_der : Bytes,
  chain_len : Int32,
  roots_pem : Bytes,
  roots_pem_len : Int32,
  host : Bytes,
  host_len : Int32,
  host_is_ip : Bool,
  host_flags : Int32,
  verify_time_seconds : UInt64,
  result_out : Bytes,
) -> Unit = "moq_tls_verify_server_chain"

///|
#external
priv type RawTcpListener

///|
#external
priv type RawTcpStream

///|
#borrow(host, status_out)
extern "C" fn native_tcp_listen(
  host : Bytes,
  port : Int32,
  backlog : Int32,
  status_out : Bytes,
) -> RawTcpListener = "moq_tcp_listen"

///|
extern "C" fn native_tcp_listener_valid(listener : RawTcpListener) -> Bool = "moq_tcp_listener_valid"

///|
extern "C" fn native_tcp_listener_port(listener : RawTcpListener) -> Int32 = "moq_tcp_listener_port"

///|
extern "C" fn native_tcp_try_accept(listener : RawTcpListener) -> RawTcpStream = "moq_tcp_try_accept"

///|
extern "C" fn native_tcp_stream_valid(stream : RawTcpStream) -> Bool = "moq_tcp_stream_valid"

///|
#borrow(out)
extern "C" fn native_tcp_read(
  stream : RawTcpStream,
  out : Bytes,
  capacity : Int32,
) -> Int32 = "moq_tcp_read"

///|
#borrow(data)
extern "C" fn native_tcp_write(
  stream : RawTcpStream,
  data : Bytes,
  offset : Int32,
  length : Int32,
) -> Int32 = "moq_tcp_write"

///|
extern "C" fn native_tcp_stream_close(stream : RawTcpStream) -> Unit = "moq_tcp_stream_close"

///|
extern "C" fn native_tcp_listener_close(listener : RawTcpListener) -> Unit = "moq_tcp_listener_close"
