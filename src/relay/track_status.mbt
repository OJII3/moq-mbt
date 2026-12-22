///|
fn RelayServer::handle_track_status_notice(
  self : RelayServer,
  conn : RelayConnection,
  notice : @session.TrackStatusNotice,
) -> Unit {
  match notice {
    PeerTrackStatusRequestedNotice(token, track, _parameters) =>
      self.handle_track_status_request(conn, token, track)
    _ => ()
  }
}

///|
fn RelayServer::reject_track_status(
  self : RelayServer,
  conn : RelayConnection,
  token : @session.InboundRequest,
  code : UInt64,
) -> Unit {
  let error = @protocol.RequestErrorMessage::{
    code,
    retry_interval: 0UL,
    reason: b"",
    redirect: b"",
  }
  match conn.operations.reject_track_status(token, error) {
    Ok(_) => ()
    Err(Driver(_)) => self.queue_cleanup(conn.id)
    Err(Session(_)) => ()
  }
}

///|
fn track_status_response(hub : HubTrack) -> @protocol.RequestOkMessage {
  let parameters : Array[@protocol.MessageParameter] = match hub.cache.tail {
    Some((group_id, object_id)) =>
      [{ kind: 0x09UL, value: Location(group_id, object_id), }]
    None => []
  }
  { parameters, properties: hub.properties, }
}

///|
fn RelayServer::handle_track_status_request(
  self : RelayServer,
  conn : RelayConnection,
  token : @session.InboundRequest,
  track : @protocol.TrackName,
) -> Unit {
  let key = track_key(track)
  let response = match self.tracks.get(key) {
    Some(hub) => Some(track_status_response(hub))
    None => None
  }
  match response {
    None => self.reject_track_status(conn, token, 0x10UL)
    Some(message) =>
      match conn.operations.accept_track_status(token, message) {
        Ok(_) => ()
        Err(Driver(_)) => self.queue_cleanup(conn.id)
        Err(Session(_)) => self.reject_track_status(conn, token, 0x0UL)
      }
  }
}
