///|
#external
priv type RawConnection

///|
#external
priv type RawStream

///|
#borrow(host, alpn)
extern "C" fn native_connect(
  host : Bytes,
  port : Int32,
  alpn : Bytes,
  alpn_len : Int32,
  insecure : Bool,
  max_queued_bytes : Int32,
  max_queued_events : Int32,
  resume_queued_bytes : Int32,
  resume_queued_events : Int32,
  max_peer_bidi_streams : Int32,
  max_peer_unidi_streams : Int32,
  handshake_timeout_ms : Int32,
  idle_timeout_ms : Int32,
  execution_profile : Int32,
  send_buffering : Bool,
  datagram_receive : Bool,
) -> RawConnection = "moq_connection_connect"

///|
extern "C" fn native_connection_valid(connection : RawConnection) -> Bool = "moq_connection_valid"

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
#borrow(out)
extern "C" fn native_negotiated_alpn(
  connection : RawConnection,
  out : Bytes,
  capacity : Int32,
) -> Int32 = "moq_connection_negotiated_alpn"

///|
extern "C" fn native_stream_close(
  connection : RawConnection,
  stream : RawStream,
  purge_mask : Int32,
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
#borrow(data, status_out)
extern "C" fn native_send_datagram(
  connection : RawConnection,
  data : Bytes,
  length : Int32,
  id : Int64,
  status_out : Bytes,
) -> Int32 = "moq_connection_send_datagram"

///|
extern "C" fn native_datagram_state(connection : RawConnection) -> Int64 = "moq_connection_datagram_state"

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
extern "C" fn native_event_data(connection : RawConnection) -> Bytes = "moq_connection_event_data"

///|
extern "C" fn native_event_stream(connection : RawConnection) -> RawStream = "moq_connection_event_stream"

///|
extern "C" fn native_shutdown(
  connection : RawConnection,
  error_code : Int64,
) -> Unit = "moq_connection_shutdown"

///|
extern "C" fn native_shutdown_complete(connection : RawConnection) -> Bool = "moq_connection_shutdown_complete"

///|
extern "C" fn native_force_close(connection : RawConnection) -> Unit = "moq_connection_force_close"

///|
extern "C" fn native_abandon(connection : RawConnection) -> Unit = "moq_connection_abandon"

///|
extern "C" fn native_free(connection : RawConnection) -> Unit = "moq_connection_free"

///|
extern "C" fn native_sleep_ms(ms : Int32) -> Unit = "moq_sleep_ms"

///|
extern "C" fn native_monotonic_now_ms() -> UInt64 = "moq_monotonic_now_ms"

///|
/// Milliseconds from the platform monotonic clock. Used as the default clock
/// for the native session driver and relay adapter.
pub fn monotonic_now_ms() -> UInt64 {
  native_monotonic_now_ms()
}

///|
#external
priv type RawServer

///|
#borrow(cert_path, key_path, host, alpn, status_out)
extern "C" fn native_server_listen(
  cert_path : Bytes,
  key_path : Bytes,
  host : Bytes,
  port : Int32,
  alpn : Bytes,
  alpn_len : Int32,
  max_queued_bytes : Int32,
  max_queued_events : Int32,
  resume_queued_bytes : Int32,
  resume_queued_events : Int32,
  max_peer_bidi_streams : Int32,
  max_peer_unidi_streams : Int32,
  handshake_timeout_ms : Int32,
  idle_timeout_ms : Int32,
  execution_profile : Int32,
  send_buffering : Bool,
  datagram_receive : Bool,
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
