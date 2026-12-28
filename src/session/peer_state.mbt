///|
fn Session::peer_request_id_seen(
  self : Session,
  request_id : RequestId,
) -> Bool {
  self.router.peer_request_id_seen(request_id)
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
  self.router.register_peer_update(update_id, stream)
  Ok(())
}

///|
fn Session::release_peer_update_id(
  self : Session,
  update_id : RequestId,
) -> Unit {
  self.router.release_peer_update(update_id, self.config.max_peer_update_ids)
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
  self.router.release_peer_update_ids_for_stream(
    stream,
    self.config.max_peer_update_ids,
  )
}

///|
fn Session::pending_peer_update_limit_reached(
  self : Session,
  queued : Int32,
) -> Bool {
  let limit = self.config.max_pending_peer_updates
  limit > 0UL && queued.to_uint64() >= limit
}
