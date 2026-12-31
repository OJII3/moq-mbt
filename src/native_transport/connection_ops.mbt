///|
#warnings("-missing_doc")
pub(open) trait ConnectionOps {
  /// Whether the local stream table and outgoing active-stream limit have room.
  fn stream_capacity(Self) -> Bool raise TransportError
  /// Return the raw QUIC stream ID.
  fn open_uni_stream(Self) -> Int64 raise TransportError
  /// Return the raw QUIC stream ID.
  fn open_bidi_stream(Self) -> Int64 raise TransportError
  #warnings("-missing_doc")
  fn send_bytes(Self, Int64, Bytes, Bool) -> Unit raise TransportError
  /// Return the backend send ID.
  fn send_datagram_bytes(Self, Bytes) -> DatagramSendId raise TransportError
  #warnings("-missing_doc")
  fn abort_send_stream(Self, Int64, Int64) -> Unit raise TransportError
  #warnings("-missing_doc")
  fn stop_receiving_stream(Self, Int64, Int64) -> Unit raise TransportError
  /// Begin closing the connection with an application error code. The call
  /// must not wait for shutdown to complete; poll `poll_close_connection` from
  /// the adapter event loop. Native QUIC carries only the code, not a reason.
  fn close_connection(Self, Int64) -> Unit
  /// Advance a begun close using the caller's monotonic time and report
  /// whether the connection is fully released. `timeout_ms` bounds how long
  /// shutdown may wait before the connection is force-closed.
  fn poll_close_connection(Self, UInt64, UInt64) -> Bool
  /// Register a callback invoked once when the connection begins closing,
  /// whichever API initiated the close. Adapters use it to abandon pending
  /// completion waiters on every close path.
  fn on_close(Self, () -> Unit) -> Unit
}

///|
pub impl ConnectionOps for Connection with fn stream_capacity(self) {
  self.has_stream_capacity()
}

///|
pub impl ConnectionOps for Connection with fn open_uni_stream(self) {
  self.open_uni()
}

///|
pub impl ConnectionOps for Connection with fn open_bidi_stream(self) {
  self.open_bidi()
}

///|
pub impl ConnectionOps for Connection with fn send_bytes(
  self,
  stream,
  bytes,
  fin,
) {
  self.send(stream, bytes, fin~)
}

///|
pub impl ConnectionOps for Connection with fn send_datagram_bytes(self, bytes) {
  self.send_datagram(bytes)
}

///|
pub impl ConnectionOps for Connection with fn abort_send_stream(
  self,
  stream,
  code,
) {
  self.abort_send(stream, code)
}

///|
pub impl ConnectionOps for Connection with fn stop_receiving_stream(
  self,
  stream,
  code,
) {
  self.stop_receiving(stream, code)
}

///|
pub impl ConnectionOps for Connection with fn close_connection(self, code) {
  self.begin_close(error_code=code)
}

///|
pub impl ConnectionOps for Connection with fn poll_close_connection(
  self,
  now_ms,
  timeout_ms,
) {
  self.poll_close(now_ms, timeout_ms)
}

///|
pub impl ConnectionOps for Connection with fn on_close(self, observer) {
  self.add_close_observer(observer)
}
