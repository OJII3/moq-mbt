///|
fn RelayCore::handle_datagram_notice(
  self : RelayCore,
  conn : RelayConnection,
  notice : @session.DatagramNotice,
) -> Unit {
  match notice {
    ObjectDatagramReceivedNotice(request_id, _track, datagram) =>
      self.handle_object_datagram(conn, request_id, datagram)
    _ => ()
  }
}

///|
fn RelayCore::handle_object_datagram(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
  datagram : @protocol.ObjectDatagram,
) -> Unit {
  let source = match publisher_source_for_request(conn, request_id) {
    Some(value) => value
    None => return
  }
  let hub = match self.tracks.get(source.track_key) {
    Some(value) => value
    None => return
  }
  self.note_received_object_location(hub, datagram.group_id, datagram.object_id)
  let expires_at_ms = match source.cache_duration_ms {
    Some(ms) => Some(@primitives.deadline_after(self.now_ms, ms))
    None => None
  }
  match expires_at_ms {
    Some(deadline) => if deadline <= self.now_ms { return }
    None => ()
  }
  for (_, link) in hub.links.copy() {
    if !link.active || link.done_sent || link.stopping || !link.forward {
      continue
    }
    guard self.connections.get(link.connection_id) is Some(target_conn) else {
      continue
    }
    if target_conn.closing || target_conn.failed() {
      continue
    }
    let rewritten = @protocol.ObjectDatagram::{
      ..datagram,
      track_alias: link.track_alias.to_uint64(),
    }
    let publisher_priority = match rewritten.publisher_priority {
      Some(value) => value
      None => link.publisher_priority
    }
    let bytes = object_datagram_bytes(rewritten)
    if buffer_would_exceed(
        link.queued_datagram_bytes,
        bytes,
        self.config.max_link_queued_bytes,
      ) ||
      buffer_would_exceed(
        self.connection_buffered_bytes(link.connection_id),
        bytes,
        self.config.max_buffered_bytes_per_connection,
      ) ||
      buffer_would_exceed(
        self.buffered_bytes,
        bytes,
        self.config.max_buffered_bytes_total,
      ) {
      self.link_overflows = self.link_overflows + 1UL
      self.dropped_datagrams = self.dropped_datagrams + 1UL
      continue
    }
    link.queued_datagram_bytes = link.queued_datagram_bytes + bytes
    self.add_connection_buffered_bytes(link.connection_id, bytes)
    self.buffered_bytes = self.buffered_bytes + bytes
    self.push_schedule_item(link, {
      kind: DatagramItem,
      link_id: link.id,
      target_id: 0L,
      request_id: None,
      source_connection_id: conn.id,
      subscriber_priority: link.subscriber_priority,
      publisher_priority,
      group_id: rewritten.group_id,
      subgroup_id: None,
      object_id: rewritten.object_id,
      fill: false,
      fill_order_differs: false,
      order: link.group_order,
      frame: None,
      datagram: Some(rewritten),
      bytes,
      expires_at_ms,
      seq: 0UL,
      order_seq: 0UL,
    })
    self.flush_connection_links(target_conn)
  }
}

///|
fn RelayCore::complete_target_for_stream(
  self : RelayCore,
  conn : RelayConnection,
  stream : @session.StreamId,
) -> Unit {
  match conn.targets_by_stream.get(stream) {
    Some(target) => {
      self.retire_target(target)
      match conn.links_by_id.get(target.link_id) {
        Some(link) =>
          if link.pending_done is Some(_) {
            self.try_complete_link(link)
          }
        None => ()
      }
    }
    None => ()
  }
}

///|
fn RelayCore::finish_fill_stream(
  self : RelayCore,
  conn : RelayConnection,
  stream : @session.StreamId,
) -> Unit {
  match conn.fill_stream_refs.remove_and_get(stream) {
    Some(entry) => {
      match conn.fill_request_links.get(entry.request_id) {
        Some(owner) =>
          if owner == entry.link_id {
            conn.fill_request_links.remove(entry.request_id)
          }
        None => ()
      }
      self.finish_fill_for_link(conn, entry.link_id)
    }
    None => ()
  }
}

///|
fn RelayCore::handle_stream_notice(
  self : RelayCore,
  conn : RelayConnection,
  notice : @session.StreamNotice,
) -> Unit {
  match notice {
    ObjectStreamSendFinishedNotice(stream) =>
      self.complete_target_for_stream(conn, stream)
    StreamSendFinishedNotice(stream, completion) =>
      match completion {
        Reset => {
          self.finish_fill_stream(conn, stream)
          self.complete_target_for_stream(conn, stream)
        }
        _ => ()
      }
    StreamDroppedNotice(stream, _reason) => {
      self.finish_fill_stream(conn, stream)
      self.complete_target_for_stream(conn, stream)
    }
    @session.StreamNotice::.. => ()
  }
}

///|
fn RelayCore::handle_fetch_notice(
  self : RelayCore,
  conn : RelayConnection,
  notice : @session.FetchNotice,
) -> Unit {
  match notice {
    PeerFetchRequestedNotice(token, track, bounds, parameters) =>
      self.handle_peer_fetch(conn, token, track, bounds, parameters)
    PeerFetchFinishedNotice(request_id) => {
      self.finish_fill_for_request(conn, request_id)
      self.handle_downstream_fetch_finished(conn, request_id)
    }
    PeerFetchResetNotice(request_id, stream, _code) => {
      self.handle_peer_fetch_reset(conn, request_id, stream)
      self.handle_downstream_fetch_cancelled(conn, request_id)
    }
    PeerFetchUpdateRequestedNotice(update, parameters) =>
      self.handle_fetch_update(conn, update, parameters)
    PeerFetchUpdateRejectedNotice(update, _error) =>
      self.handle_downstream_fetch_cancelled(conn, update.request_id())
    PeerFetchCancelledNotice(token, _code) => {
      self.finish_fill_for_request(conn, token.request_id())
      self.handle_downstream_fetch_cancelled(conn, token.request_id())
    }
    LocalFetchAcceptedNotice(_request_id, _stream) => ()
    LocalFetchEndOfTrackNotice(_request_id) => ()
    LocalFetchResponseAcceptedNotice(request_id, _stream, response) =>
      self.handle_upstream_fetch_response(conn, request_id, response)
    FetchObjectReceivedNotice(request_id, object) =>
      self.handle_upstream_fetch_object(conn, request_id, object)
    FetchRangeEndedNotice(request_id, range_end) =>
      self.handle_upstream_fetch_range_end(conn, request_id, range_end)
    LocalFetchFinishedNotice(request_id) =>
      self.handle_upstream_fetch_finished(conn, request_id)
    LocalFetchFailedNotice(request_id, error) =>
      self.handle_upstream_fetch_failed(conn, request_id, error)
    LocalFetchResetNotice(request_id, _stream, code) =>
      self.handle_upstream_fetch_reset(conn, request_id, code)
    LocalFetchCancelledNotice(request_id, code) =>
      self.handle_upstream_fetch_cancelled(conn, request_id, code)
    _ => ()
  }
}
