///|
/// Connection used by the native probe scenarios: either a raw QUIC
/// connection (`moqt://`) or a WebTransport-over-HTTP/3 connection
/// (`https://`). Scenario code talks to it through the same methods and
/// `ConnectionOps` / `NativeConnectionOps` traits.
priv enum ProbeClient {
  Raw(@transport.Connection)
  WebTransport(@transport.WebTransportConnection)
}

///|
fn ProbeClient::next_event(
  self : ProbeClient,
  timeout_ms : Int32,
) -> @transport.Event raise @transport.TransportError {
  match self {
    Raw(client) => client.next_event(timeout_ms)
    WebTransport(client) => client.next_event(timeout_ms)
  }
}

///|
fn ProbeClient::close(self : ProbeClient) -> Unit {
  match self {
    Raw(client) => client.close()
    WebTransport(client) => client.close()
  }
}

///|
fn ProbeClient::initial_destination_connection_id(
  self : ProbeClient,
) -> Bytes? raise @transport.TransportError {
  match self {
    Raw(client) => client.initial_destination_connection_id()
    WebTransport(client) => client.initial_destination_connection_id()
  }
}

///|
fn ProbeClient::negotiated_alpn(
  self : ProbeClient,
) -> Bytes? raise @transport.TransportError {
  match self {
    Raw(client) => client.negotiated_alpn()
    WebTransport(client) => client.negotiated_alpn()
  }
}

///|
fn ProbeClient::datagram_send_capability(
  self : ProbeClient,
) -> @transport.DatagramSendCapability raise @transport.TransportError {
  match self {
    Raw(client) => client.datagram_send_capability()
    WebTransport(client) => client.datagram_send_capability()
  }
}

///|
fn ProbeClient::has_stream_capacity(
  self : ProbeClient,
) -> Bool raise @transport.TransportError {
  match self {
    Raw(client) => client.has_stream_capacity()
    WebTransport(client) => @transport.ConnectionOps::stream_capacity(client)
  }
}

///|
fn ProbeClient::send_datagram(
  self : ProbeClient,
  data : Bytes,
) -> @transport.DatagramSendId raise @transport.TransportError {
  match self {
    Raw(client) => client.send_datagram(data)
    WebTransport(client) =>
      @transport.ConnectionOps::send_datagram_bytes(client, data)
  }
}

///|
fn ProbeClient::negotiated_protocol(self : ProbeClient) -> String? {
  match self {
    Raw(_) => None
    WebTransport(client) => client.negotiated_protocol()
  }
}

///|
impl @transport.ConnectionOps for ProbeClient with fn stream_capacity(self) {
  match self {
    Raw(client) => @transport.ConnectionOps::stream_capacity(client)
    WebTransport(client) => @transport.ConnectionOps::stream_capacity(client)
  }
}

///|
impl @transport.ConnectionOps for ProbeClient with fn open_uni_stream(self) {
  match self {
    Raw(client) => @transport.ConnectionOps::open_uni_stream(client)
    WebTransport(client) => @transport.ConnectionOps::open_uni_stream(client)
  }
}

///|
impl @transport.ConnectionOps for ProbeClient with fn open_bidi_stream(self) {
  match self {
    Raw(client) => @transport.ConnectionOps::open_bidi_stream(client)
    WebTransport(client) => @transport.ConnectionOps::open_bidi_stream(client)
  }
}

///|
impl @transport.ConnectionOps for ProbeClient with fn send_bytes(
  self,
  stream,
  bytes,
  fin,
) {
  match self {
    Raw(client) =>
      @transport.ConnectionOps::send_bytes(client, stream, bytes, fin)
    WebTransport(client) =>
      @transport.ConnectionOps::send_bytes(client, stream, bytes, fin)
  }
}

///|
impl @transport.ConnectionOps for ProbeClient with fn send_datagram_bytes(
  self,
  bytes,
) {
  match self {
    Raw(client) => @transport.ConnectionOps::send_datagram_bytes(client, bytes)
    WebTransport(client) =>
      @transport.ConnectionOps::send_datagram_bytes(client, bytes)
  }
}

///|
impl @transport.ConnectionOps for ProbeClient with fn abort_send_stream(
  self,
  stream,
  code,
) {
  match self {
    Raw(client) =>
      @transport.ConnectionOps::abort_send_stream(client, stream, code)
    WebTransport(client) =>
      @transport.ConnectionOps::abort_send_stream(client, stream, code)
  }
}

///|
impl @transport.ConnectionOps for ProbeClient with fn stop_receiving_stream(
  self,
  stream,
  code,
) {
  match self {
    Raw(client) =>
      @transport.ConnectionOps::stop_receiving_stream(client, stream, code)
    WebTransport(client) =>
      @transport.ConnectionOps::stop_receiving_stream(client, stream, code)
  }
}

///|
impl @transport.ConnectionOps for ProbeClient with fn close_connection(
  self,
  code,
) {
  match self {
    Raw(client) => @transport.ConnectionOps::close_connection(client, code)
    WebTransport(client) =>
      @transport.ConnectionOps::close_connection(client, code)
  }
}

///|
impl @transport.ConnectionOps for ProbeClient with fn poll_close_connection(
  self,
  now_ms,
  timeout_ms,
) {
  match self {
    Raw(client) =>
      @transport.ConnectionOps::poll_close_connection(
        client, now_ms, timeout_ms,
      )
    WebTransport(client) =>
      @transport.ConnectionOps::poll_close_connection(
        client, now_ms, timeout_ms,
      )
  }
}

///|
impl @transport.ConnectionOps for ProbeClient with fn on_close(self, observer) {
  match self {
    Raw(client) => @transport.ConnectionOps::on_close(client, observer)
    WebTransport(client) => @transport.ConnectionOps::on_close(client, observer)
  }
}
