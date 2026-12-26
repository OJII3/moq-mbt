///|
/// Bytes currently held in every receive buffer plus a fixed charge for
/// retained metadata (closed route tombstones, discarded markers, request
/// records, and resolved peer update IDs).
fn Session::session_buffered_bytes(self : Session) -> UInt64 {
  let mut total = self.control.control_buffer.retained_bytes().to_uint64() +
    self.handshake.buffered_bytes().to_uint64()
  for (_, buffer) in self.request_routing.inbound_buffers {
    total = total + buffer.retained_bytes().to_uint64()
  }
  for (_, buffer) in self.inbound_unclassified_buffers {
    total = total + buffer.retained_bytes().to_uint64()
  }
  for (_, fetch) in self.fetch.fetches {
    total = total + fetch.response_buffer.retained_bytes().to_uint64()
  }
  for (_, inbound) in self.fetch.inbound_fetch_streams {
    total = total + inbound.buffer.retained_bytes().to_uint64()
  }
  for (_, stream) in self.object_streams.incoming_object_streams {
    total = total + stream.buffer.retained_bytes().to_uint64()
  }
  for (_, request) in self.namespaces.namespace_requests {
    total = total + request.response_buffer.retained_bytes().to_uint64()
  }
  for (_, request) in self.namespaces.namespace_subscriptions {
    total = total + request.response_buffer.retained_bytes().to_uint64()
  }
  for (_, request) in self.subscription_tracks.subscribe_tracks_requests {
    total = total + request.response_buffer.retained_bytes().to_uint64()
  }
  for (_, request) in self.track_status.track_status_requests {
    total = total + request.response_buffer.retained_bytes().to_uint64()
  }
  for (_, request) in self.track_requests.requests {
    total = total + request.response_buffer.retained_bytes().to_uint64()
  }
  let retained = self.request_routing.closed_request_stream_routes
    .length()
    .to_uint64() +
    self.request_routing.discarded_request_stream_routes.length().to_uint64() +
    self.request_routing.peer_update_id_history.length().to_uint64() +
    self.retained_request_record_count()
  total + retained * session_retained_entry_cost
}

///|
/// Check the session-wide receive buffer budget before appending bytes to any
/// receive buffer. Per-buffer limits are checked separately first.
fn Session::ensure_session_buffer_budget(
  self : Session,
  incoming_length : Int32,
) -> Result[Unit, SessionError] {
  if incoming_length <= 0 {
    return Ok(())
  }
  if self.session_buffered_bytes() + incoming_length.to_uint64() >
    self.config.max_session_buffered_bytes {
    Err(BufferLimitExceeded)
  } else {
    Ok(())
  }
}
