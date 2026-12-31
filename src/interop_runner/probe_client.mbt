///|
/// Connection used by the native probe scenarios: either a raw QUIC
/// connection (`moqt://`) or a WebTransport-over-HTTP/3 connection
/// (`https://`). Scenario code talks to it through the same methods and
/// `ConnectionOps` / `NativeConnectionOps` traits.
#warnings("-pub_struct_all_private")
pub struct ProbeClient {
  priv inner : ProbeClientInner
}

///|
priv enum ProbeClientInner {
  Raw(@native_transport.Connection)
  WebTransport(@native_transport.WebTransportConnection)
}

///|
#warnings("-missing_doc")
pub fn ProbeClient::next_event(
  self : ProbeClient,
  timeout_ms : Int32,
) -> @native_transport.Event raise @native_transport.TransportError {
  match self.inner {
    Raw(client) => client.next_event(timeout_ms)
    WebTransport(client) => client.next_event(timeout_ms)
  }
}

///|
#warnings("-missing_doc")
pub fn ProbeClient::close(self : ProbeClient) -> Unit {
  match self.inner {
    Raw(client) => client.close()
    WebTransport(client) => client.close()
  }
}

///|
fn ProbeClient::initial_destination_connection_id(
  self : ProbeClient,
) -> Bytes? raise @native_transport.TransportError {
  match self.inner {
    Raw(client) => client.initial_destination_connection_id()
    WebTransport(client) => client.initial_destination_connection_id()
  }
}

///|
fn ProbeClient::negotiated_alpn(
  self : ProbeClient,
) -> Bytes? raise @native_transport.TransportError {
  match self.inner {
    Raw(client) => client.negotiated_alpn()
    WebTransport(client) => client.negotiated_alpn()
  }
}

///|
#warnings("-missing_doc")
pub fn ProbeClient::datagram_send_capability(
  self : ProbeClient,
) -> @native_transport.DatagramSendCapability raise @native_transport.TransportError {
  match self.inner {
    Raw(client) => client.datagram_send_capability()
    WebTransport(client) => client.datagram_send_capability()
  }
}

///|
#warnings("-missing_doc")
pub fn ProbeClient::has_stream_capacity(
  self : ProbeClient,
) -> Bool raise @native_transport.TransportError {
  match self.inner {
    Raw(client) => client.has_stream_capacity()
    WebTransport(client) =>
      @native_transport.ConnectionOps::stream_capacity(client)
  }
}

///|
#warnings("-missing_doc")
pub fn ProbeClient::send_datagram(
  self : ProbeClient,
  data : Bytes,
) -> @native_transport.DatagramSendId raise @native_transport.TransportError {
  match self.inner {
    Raw(client) => client.send_datagram(data)
    WebTransport(client) =>
      @native_transport.ConnectionOps::send_datagram_bytes(client, data)
  }
}

///|
fn ProbeClient::negotiated_protocol(self : ProbeClient) -> String? {
  match self.inner {
    Raw(_) => None
    WebTransport(client) => client.negotiated_protocol()
  }
}

///|
pub impl @native_transport.ConnectionOps for ProbeClient with fn stream_capacity(
  self,
) {
  match self.inner {
    Raw(client) => @native_transport.ConnectionOps::stream_capacity(client)
    WebTransport(client) =>
      @native_transport.ConnectionOps::stream_capacity(client)
  }
}

///|
pub impl @native_transport.ConnectionOps for ProbeClient with fn open_uni_stream(
  self,
) {
  match self.inner {
    Raw(client) => @native_transport.ConnectionOps::open_uni_stream(client)
    WebTransport(client) =>
      @native_transport.ConnectionOps::open_uni_stream(client)
  }
}

///|
pub impl @native_transport.ConnectionOps for ProbeClient with fn open_bidi_stream(
  self,
) {
  match self.inner {
    Raw(client) => @native_transport.ConnectionOps::open_bidi_stream(client)
    WebTransport(client) =>
      @native_transport.ConnectionOps::open_bidi_stream(client)
  }
}

///|
pub impl @native_transport.ConnectionOps for ProbeClient with fn send_bytes(
  self,
  stream,
  bytes,
  fin,
) {
  match self.inner {
    Raw(client) =>
      @native_transport.ConnectionOps::send_bytes(client, stream, bytes, fin)
    WebTransport(client) =>
      @native_transport.ConnectionOps::send_bytes(client, stream, bytes, fin)
  }
}

///|
pub impl @native_transport.ConnectionOps for ProbeClient with fn send_datagram_bytes(
  self,
  bytes,
) {
  match self.inner {
    Raw(client) =>
      @native_transport.ConnectionOps::send_datagram_bytes(client, bytes)
    WebTransport(client) =>
      @native_transport.ConnectionOps::send_datagram_bytes(client, bytes)
  }
}

///|
pub impl @native_transport.ConnectionOps for ProbeClient with fn abort_send_stream(
  self,
  stream,
  code,
) {
  match self.inner {
    Raw(client) =>
      @native_transport.ConnectionOps::abort_send_stream(client, stream, code)
    WebTransport(client) =>
      @native_transport.ConnectionOps::abort_send_stream(client, stream, code)
  }
}

///|
pub impl @native_transport.ConnectionOps for ProbeClient with fn stop_receiving_stream(
  self,
  stream,
  code,
) {
  match self.inner {
    Raw(client) =>
      @native_transport.ConnectionOps::stop_receiving_stream(
        client, stream, code,
      )
    WebTransport(client) =>
      @native_transport.ConnectionOps::stop_receiving_stream(
        client, stream, code,
      )
  }
}

///|
pub impl @native_transport.ConnectionOps for ProbeClient with fn close_connection(
  self,
  code,
) {
  match self.inner {
    Raw(client) =>
      @native_transport.ConnectionOps::close_connection(client, code)
    WebTransport(client) =>
      @native_transport.ConnectionOps::close_connection(client, code)
  }
}

///|
pub impl @native_transport.ConnectionOps for ProbeClient with fn poll_close_connection(
  self,
  now_ms,
  timeout_ms,
) {
  match self.inner {
    Raw(client) =>
      @native_transport.ConnectionOps::poll_close_connection(
        client, now_ms, timeout_ms,
      )
    WebTransport(client) =>
      @native_transport.ConnectionOps::poll_close_connection(
        client, now_ms, timeout_ms,
      )
  }
}

///|
pub impl @native_transport.ConnectionOps for ProbeClient with fn on_close(
  self,
  observer,
) {
  match self.inner {
    Raw(client) => @native_transport.ConnectionOps::on_close(client, observer)
    WebTransport(client) =>
      @native_transport.ConnectionOps::on_close(client, observer)
  }
}
