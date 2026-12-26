///|
fn Session::peer_request_id_seen(
  self : Session,
  request_id : RequestId,
) -> Bool {
  self.request_routing.peer_request_ids.get(request_id) is Some(_) ||
  self.request_routing.peer_update_ids.get(request_id) is Some(_) ||
  self.request_routing.peer_update_id_history.contains(request_id)
}

///|
fn Session::register_peer_update_id(
  self : Session,
  update_id : RequestId,
  stream : StreamId,
) -> Result[Unit, SessionError] {
  if self.peer_request_id_seen(update_id) {
    return Err(DuplicateRequestId)
  }
  self.request_routing.peer_update_ids[update_id] = stream
  Ok(())
}

///|
fn Session::release_peer_update_id(
  self : Session,
  update_id : RequestId,
) -> Unit {
  if self.request_routing.peer_update_ids.get(update_id) is Some(_) {
    self.request_routing.peer_update_ids.remove(update_id)
    self.request_routing.peer_update_id_history.push(update_id)
    let limit = self.config.max_peer_update_ids
    if limit > 0UL {
      while self.request_routing.peer_update_id_history.length().to_uint64() >
            limit {
        ignore(self.request_routing.peer_update_id_history.remove(0))
      }
    }
  }
}

///|
fn Session::release_peer_update_ids(
  self : Session,
  update_ids : Array[RequestId],
) -> Unit {
  for update_id in update_ids {
    self.release_peer_update_id(update_id)
  }
}

///|
fn Session::release_peer_update_ids_for_stream(
  self : Session,
  stream : StreamId,
) -> Unit {
  let ids = self.request_routing.peer_update_ids
    .iter()
    .filter_map(fn(entry) {
      let (update_id, mapped_stream) = entry
      if mapped_stream == stream {
        Some(update_id)
      } else {
        None
      }
    })
    .to_array()
  self.release_peer_update_ids(ids)
}

///|
fn Session::pending_peer_update_limit_reached(
  self : Session,
  queued : Int32,
) -> Bool {
  let limit = self.config.max_pending_peer_updates
  limit > 0UL && queued.to_uint64() >= limit
}
