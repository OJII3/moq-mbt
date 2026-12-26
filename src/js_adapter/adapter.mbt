///|
/// Convert protocol bytes to a JavaScript Uint8Array view.
/// The returned view aliases the immutable MoonBit Bytes storage.
pub fn bytes_to_uint8array(bytes : Bytes) -> @arraybuffer.Uint8Array {
  @arraybuffer.Uint8Array::from_bytes(bytes)
}

///|
/// Convert a received Uint8Array view to Bytes without copying.
/// Copy the bytes before retaining them if the JavaScript side may reuse or
/// mutate the underlying buffer.
pub fn uint8array_to_bytes(view : @arraybuffer.Uint8Array) -> Bytes {
  view.to_bytes()
}

///|
/// The MoQ version the browser adapter offers in WebTransport subprotocol
/// negotiation. The browser exposes the server-selected subprotocol only when
/// the `ready` promise resolves; `WebTransportConnection::negotiated_version`
/// maps that result through the protocol version table.
let webtransport_offered_version : @protocol.Version = Draft22

///|
/// WebTransport uses the WebTransport protocol negotiation extension for the
/// application protocol. The protocol identifier comes from the version table
/// in the protocol package.
pub let moqt_protocol : String = @protocol.alpn_for(
  webtransport_offered_version,
)
