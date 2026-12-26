///|
/// Primitive connection operations used by `QuicSessionTransport`.
///
/// The trait is the mock boundary for the native adapter: production code
/// implements it for `Connection`, while tests can supply an in-memory fake
/// without MsQuic. Adapters translate the raised `TransportError` values into
/// retry/fatal decisions; the primitives themselves do not decide policy.
pub(open) trait ConnectionOps {
  /// Whether the local stream table and outgoing active-stream limit have room.
  fn stream_capacity(Self) -> Bool raise TransportError
  /// Open a locally initiated unidirectional stream and return its raw ID.
  fn open_uni_stream(Self) -> Int64 raise TransportError
  /// Open a locally initiated bidirectional stream and return its raw ID.
  fn open_bidi_stream(Self) -> Int64 raise TransportError
  /// Copy bytes into the local send buffer for one raw stream.
  fn send_bytes(Self, Int64, Bytes, Bool) -> Unit raise TransportError
  /// Queue one unreliable datagram and return its backend send ID.
  fn send_datagram_bytes(Self, Bytes) -> DatagramSendId raise TransportError
  /// Abort the local send side of one raw stream.
  fn abort_send_stream(Self, Int64, Int64) -> Unit raise TransportError
  /// Stop receiving on one raw stream.
  fn stop_receiving_stream(Self, Int64, Int64) -> Unit raise TransportError
  /// Begin closing the connection with an application error code. The call
  /// must not wait for shutdown to complete; poll `poll_close_connection` from
  /// the adapter event loop.
  fn close_connection(Self, Int64) -> Unit
  /// Advance a begun close using the caller's monotonic time and report
  /// whether the connection is fully released. `timeout_ms` bounds how long
  /// shutdown may wait before the connection is force-closed.
  fn poll_close_connection(Self, UInt64, UInt64) -> Bool
}

///|
/// `Connection` is the production implementation of the adapter boundary.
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
