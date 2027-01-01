///|
fn RelayCore::handle_track_status_notice(
  self : RelayCore,
  conn : RelayConnection,
  notice : @session.TrackStatusNotice,
) -> Unit {
  match notice {
    PeerTrackStatusRequestedNotice(token, track, parameters) =>
      self.handle_track_status_request(conn, token, track, parameters)
    _ => ()
  }
}

///|
fn RelayCore::reject_track_status(
  self : RelayCore,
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
  match self.stamp(conn).reject_track_status(token, error) {
    Ok(_) => ()
    Err(Driver(_)) => self.queue_cleanup(conn.id)
    Err(Session(error)) => self.record_session_error(conn.id, error)
  }
}

///|
fn track_status_response(
  hub : HubTrack,
  parameters : Array[@protocol.MessageParameter],
) -> @protocol.RequestOkMessage {
  let response_parameters : Array[@protocol.MessageParameter] = match
    hub.largest_object {
    Some((group_id, object_id)) => [LargestObject(group_id, object_id)]
    None => []
  }
  let properties = if @protocol.include_properties_requested(parameters) {
    hub.properties
  } else {
    b""
  }
  { parameters: response_parameters, properties, }
}

///|
fn RelayCore::handle_track_status_request(
  self : RelayCore,
  conn : RelayConnection,
  token : @session.InboundRequest,
  track : @protocol.TrackName,
  parameters : Array[@protocol.MessageParameter],
) -> Unit {
  let key = track_key(track)
  let response = match self.tracks.get(key) {
    Some(hub) => Some(track_status_response(hub, parameters))
    None => None
  }
  match response {
    None =>
      self.reject_track_status(
        conn, token, @protocol.request_error_does_not_exist,
      )
    Some(message) =>
      match self.stamp(conn).accept_track_status(token, message) {
        Ok(_) => ()
        Err(Driver(_)) => self.queue_cleanup(conn.id)
        Err(Session(error)) => {
          self.record_session_error(conn.id, error)
          self.reject_track_status(
            conn, token, @protocol.request_error_internal_error,
          )
        }
      }
  }
}
