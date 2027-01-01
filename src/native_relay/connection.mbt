///|
priv enum NativeConnectionMode {
  PendingMode
  RawMode
  H3Mode
}

///|
fn disabled_datagram_capability() -> @native_transport.DatagramSendCapability {
  { enabled: false, max_length: 0, }
}

///|
/// One relay connection: raw QUIC before the ALPN is known, raw MoQ after
/// negotiation, or WebTransport over HTTP/3 handled by the shared
/// `@native_transport.WebTransportAdapter`.
priv struct NativeConnection {
  raw : @native_transport.Connection
  transport_config : @native_transport.TransportConfig
  mut mode : NativeConnectionMode
  mut adapter : @native_transport.WebTransportAdapter?
  mut terminal : Bool
  events : @deque.Deque[@native_transport.Event]
  mut last_raw_datagram_capability : @native_transport.DatagramSendCapability?
}

///|
fn NativeConnection::new(
  raw : @native_transport.Connection,
  transport_config : @native_transport.TransportConfig,
) -> NativeConnection {
  {
    raw,
    transport_config,
    mode: PendingMode,
    adapter: None,
    terminal: false,
    events: @deque.from_array([]),
    last_raw_datagram_capability: None,
  }
}

///|
fn NativeConnection::queue_event(
  self : NativeConnection,
  event : @native_transport.Event,
) -> Unit {
  self.events.push_back(event)
}

///|
fn NativeConnection::emit_terminal(
  self : NativeConnection,
  event : @native_transport.Event,
) -> Unit {
  if self.terminal {
    return
  }
  self.terminal = true
  self.events.push_back(event)
}

///|
/// Close locally and report `LocalClosed`, never a peer-initiated close.
fn NativeConnection::close_raw_with_terminal(
  self : NativeConnection,
  code : Int64,
) -> Unit {
  @native_transport.ConnectionOps::close_connection(self.raw, code)
  self.emit_terminal(LocalClosed(code))
}

///|
fn NativeConnection::handle_connected(self : NativeConnection) -> Unit {
  let alpn = @native_transport.Connection::negotiated_alpn(self.raw) catch {
    _ => None
  }
  match alpn {
    Some(value) =>
      if value == @protocol.http3_alpn_bytes() {
        self.start_h3()
      } else {
        match @protocol.version_from_alpn_bytes(value) {
          Some(_) => {
            self.mode = RawMode
            self.queue_event(Connected)
          }
          None => self.close_raw_with_terminal(0)
        }
      }
    None => self.close_raw_with_terminal(0)
  }
}

///|
fn NativeConnection::start_h3(self : NativeConnection) -> Unit {
  let control_stream = @native_transport.ConnectionOps::open_uni_stream(
    self.raw,
  ) catch {
    _ => {
      self.close_raw_with_terminal(0)
      return
    }
  }
  let offered_protocol = @protocol.alpn_for(
    @native_transport.Connection::offered_version(self.raw),
  )
  self.adapter = Some(
    @native_transport.WebTransportAdapter::new_server(
      self.raw,
      control_stream,
      offered_protocol,
      self.transport_config,
      initial_capability=self.last_raw_datagram_capability,
    ),
  )
  self.mode = H3Mode
}

///|
fn NativeConnection::handle_pending_event(
  self : NativeConnection,
  event : @native_transport.Event,
) -> Unit {
  match event {
    DatagramSendCapabilityChanged(capability) =>
      self.last_raw_datagram_capability = Some(capability)
    PeerClosed(code) => self.emit_terminal(PeerClosed(code))
    LocalClosed(code) => self.emit_terminal(LocalClosed(code))
    TransportClosed(status) => self.emit_terminal(TransportClosed(status))
    AllocationFailed => self.emit_terminal(AllocationFailed)
    _ => ()
  }
}

///|
fn NativeConnection::process_raw_event(
  self : NativeConnection,
  event : @native_transport.Event,
) -> Unit {
  if self.terminal {
    return
  }
  match event {
    Connected =>
      match self.mode {
        PendingMode => self.handle_connected()
        _ => ()
      }
    _ =>
      match self.mode {
        RawMode => self.queue_event(event)
        PendingMode => self.handle_pending_event(event)
        H3Mode =>
          match self.adapter {
            Some(adapter) => adapter.on_raw_event(event)
            None => ()
          }
      }
  }
}

///|
fn NativeConnection::next_connection_event(
  self : NativeConnection,
) -> @native_transport.Event raise @native_transport.TransportError {
  match self.mode {
    H3Mode =>
      match self.adapter {
        Some(adapter) => adapter.next_event(0)
        None => raise ConnectionClosed
      }
    RawMode => {
      match self.events.pop_front() {
        Some(event) => return event
        None => ()
      }
      if self.terminal {
        raise ConnectionClosed
      }
      @native_transport.Connection::next_event(self.raw, 0)
    }
    PendingMode => {
      match self.events.pop_front() {
        Some(event) => return event
        None => ()
      }
      if self.terminal {
        raise ConnectionClosed
      }
      while true {
        let raw_event = @native_transport.Connection::next_event(self.raw, 0)
        self.process_raw_event(raw_event)
        match self.events.pop_front() {
          Some(event) => return event
          None => ()
        }
        if self.terminal {
          raise ConnectionClosed
        }
        match self.mode {
          H3Mode =>
            match self.adapter {
              Some(adapter) => return adapter.next_event(0)
              None => raise ConnectionClosed
            }
          RawMode =>
            return @native_transport.Connection::next_event(self.raw, 0)
          PendingMode => ()
        }
        match raw_event {
          Timeout => return Timeout
          _ => ()
        }
      }
      raise ConnectionClosed
    }
  }
}

///|
fn NativeConnection::close_now(self : NativeConnection) -> Unit {
  match self.adapter {
    Some(adapter) => adapter.close_connection_now(0L)
    None => @native_transport.Connection::close(self.raw)
  }
}

///|
impl RelayConnectionOps for NativeConnection with fn next_event(self) {
  self.next_connection_event()
}

///|
impl RelayConnectionOps for NativeConnection with fn datagram_send_capability(
  self,
) {
  match self.mode {
    H3Mode =>
      match self.adapter {
        Some(adapter) => adapter.datagram_send_capability()
        None => disabled_datagram_capability()
      }
    PendingMode => disabled_datagram_capability()
    RawMode => @native_transport.Connection::datagram_send_capability(self.raw)
  }
}

///|
impl RelayConnectionOps for NativeConnection with fn negotiated_alpn(self) {
  match self.mode {
    PendingMode => None
    RawMode => @native_transport.Connection::negotiated_alpn(self.raw)
    H3Mode =>
      match self.adapter {
        Some(adapter) =>
          match adapter.negotiated_version() {
            Some(version) => Some(@protocol.alpn_bytes_for(version))
            None => None
          }
        None => None
      }
  }
}

///|
impl RelayConnectionOps for NativeConnection with fn offered_version(self) {
  @native_transport.Connection::offered_version(self.raw)
}

///|
impl @native_transport.ConnectionOps for NativeConnection with fn stream_capacity(
  self,
) {
  match self.mode {
    H3Mode =>
      match self.adapter {
        Some(adapter) => adapter.stream_capacity()
        None => false
      }
    _ => @native_transport.ConnectionOps::stream_capacity(self.raw)
  }
}

///|
impl @native_transport.ConnectionOps for NativeConnection with fn open_uni_stream(
  self,
) {
  match self.mode {
    H3Mode =>
      match self.adapter {
        Some(adapter) => adapter.open_uni_stream()
        None => raise ConnectionClosed
      }
    _ => @native_transport.ConnectionOps::open_uni_stream(self.raw)
  }
}

///|
impl @native_transport.ConnectionOps for NativeConnection with fn open_bidi_stream(
  self,
) {
  match self.mode {
    H3Mode =>
      match self.adapter {
        Some(adapter) => adapter.open_bidi_stream()
        None => raise ConnectionClosed
      }
    _ => @native_transport.ConnectionOps::open_bidi_stream(self.raw)
  }
}

///|
impl @native_transport.ConnectionOps for NativeConnection with fn send_bytes(
  self,
  stream,
  bytes,
  fin,
) {
  match self.mode {
    H3Mode =>
      match self.adapter {
        Some(adapter) => adapter.send_bytes(stream, bytes, fin~)
        None => raise ConnectionClosed
      }
    _ =>
      @native_transport.ConnectionOps::send_bytes(self.raw, stream, bytes, fin)
  }
}

///|
impl @native_transport.ConnectionOps for NativeConnection with fn send_datagram_bytes(
  self,
  bytes,
) {
  match self.mode {
    H3Mode =>
      match self.adapter {
        Some(adapter) => adapter.send_datagram_bytes(bytes)
        None => raise ConnectionClosed
      }
    _ => @native_transport.ConnectionOps::send_datagram_bytes(self.raw, bytes)
  }
}

///|
impl @native_transport.ConnectionOps for NativeConnection with fn abort_send_stream(
  self,
  stream,
  code,
) {
  match self.mode {
    H3Mode =>
      match self.adapter {
        Some(adapter) => adapter.abort_send_stream(stream, code)
        None => raise ConnectionClosed
      }
    _ =>
      @native_transport.ConnectionOps::abort_send_stream(self.raw, stream, code)
  }
}

///|
impl @native_transport.ConnectionOps for NativeConnection with fn stop_receiving_stream(
  self,
  stream,
  code,
) {
  match self.mode {
    H3Mode =>
      match self.adapter {
        Some(adapter) => adapter.stop_receiving_stream(stream, code)
        None => raise ConnectionClosed
      }
    _ =>
      @native_transport.ConnectionOps::stop_receiving_stream(
        self.raw,
        stream,
        code,
      )
  }
}

///|
impl @native_transport.ConnectionOps for NativeConnection with fn close_connection(
  self,
  code,
) {
  match self.mode {
    H3Mode =>
      match self.adapter {
        Some(adapter) => adapter.close_connection(code)
        None =>
          @native_transport.ConnectionOps::close_connection(self.raw, code)
      }
    _ => @native_transport.ConnectionOps::close_connection(self.raw, code)
  }
}

///|
impl @native_transport.ConnectionOps for NativeConnection with fn poll_close_connection(
  self,
  now_ms,
  timeout_ms,
) {
  match self.mode {
    H3Mode =>
      match self.adapter {
        Some(adapter) => adapter.poll_close_connection(now_ms, timeout_ms)
        None =>
          @native_transport.ConnectionOps::poll_close_connection(
            self.raw,
            now_ms,
            timeout_ms,
          )
      }
    _ =>
      @native_transport.ConnectionOps::poll_close_connection(
        self.raw,
        now_ms,
        timeout_ms,
      )
  }
}

///|
impl @native_transport.ConnectionOps for NativeConnection with fn on_close(
  self,
  observer,
) {
  @native_transport.ConnectionOps::on_close(self.raw, observer)
}
