///|
fn RelayServer::handle_peer_fetch(
  self : RelayServer,
  conn : RelayConnection,
  token : @session.InboundRequest,
  track : @protocol.TrackName,
  start : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
  parameters : Array[@protocol.MessageParameter],
) -> Unit {
  let key = track_key(track)
  let hub = match self.tracks.get(key) {
    Some(value) => value
    None => {
      self.reject_fetch(conn, token, 0x11UL)
      return
    }
  }
  let descending = fetch_group_order_descending(parameters)
  let objects = hub.cache.range_objects(start, end, descending)
  if objects.is_empty() {
    self.reject_fetch(conn, token, 0x11UL)
    return
  }
  let max_location = match hub.cache.max_location(start, end) {
    Some(value) => value
    None => {
      self.reject_fetch(conn, token, 0x11UL)
      return
    }
  }
  let max_group = max_location.0
  let max_object = max_location.1
  let is_tail = match hub.cache.tail {
    Some((group_id, object_id)) =>
      group_id == max_group && object_id == max_object
    None => false
  }
  let end_of_track : Byte = if hub.publishers.is_empty() && is_tail {
    1
  } else {
    0
  }
  let response = @protocol.FetchOkMessage::{
    end_of_track,
    end_location: { group: max_group, object: max_object, },
    parameters: [],
    track_properties: hub.properties,
  }
  let request_id = token.request_id()
  match conn.operations.accept_fetch(token, response) {
    Ok(_) => ()
    Err(Driver(_)) => {
      self.queue_cleanup(conn.id)
      return
    }
    Err(Session(_)) => {
      self.reject_fetch(conn, token, 0x11UL)
      return
    }
  }
  for object in objects {
    match
      conn.operations.send_fetch_object(request_id, {
        group_id: object.group_id,
        subgroup_id: Some(object.subgroup_id),
        object_id: object.object_id,
        publisher_priority: object.publisher_priority,
        datagram_forwarding: false,
        properties: object.properties,
        payload: object.payload,
      }) {
      Ok(_) => ()
      Err(Driver(_)) => {
        self.queue_cleanup(conn.id)
        return
      }
      Err(Session(_)) => ()
    }
  }
  match conn.operations.finish_fetch(request_id) {
    Ok(_) => ()
    Err(Driver(_)) => self.queue_cleanup(conn.id)
    Err(Session(_)) => ()
  }
}

///|
fn RelayServer::reject_fetch(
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
  match conn.operations.reject_fetch(token, error) {
    Ok(_) => ()
    Err(Driver(_)) => self.queue_cleanup(conn.id)
    Err(Session(_)) => ()
  }
}

///|
fn RelayServer::handle_peer_fetch_reset(
  self : RelayServer,
  conn : RelayConnection,
  request_id : @session.RequestId,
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
    None =>
      match conn.fill_request_links.remove_and_get(request_id) {
        Some(link_id) => self.finish_fill_for_link(conn, link_id)
        None => ()
      }
  }
}

///|
fn RelayServer::serve_fill_objects(
  self : RelayServer,
  conn : RelayConnection,
  link : SubscriberLink,
  request_id : @session.RequestId,
  start : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
  descending : Bool,
) -> Unit {
  let hub = match self.tracks.get(link.track_key) {
    Some(value) => value
    None => return
  }
  let objects = hub.cache.range_objects(start, end, descending)
  for object in objects {
    if conn.closing || conn.driver.failed() {
      return
    }
    match
      conn.operations.send_fetch_object(request_id, {
        group_id: object.group_id,
        subgroup_id: Some(object.subgroup_id),
        object_id: object.object_id,
        publisher_priority: object.publisher_priority,
        datagram_forwarding: false,
        properties: object.properties,
        payload: object.payload,
      }) {
      Ok(_) => ()
      Err(Driver(_)) => {
        self.queue_cleanup(conn.id)
        return
      }
      Err(Session(_)) => ()
    }
  }
  if conn.closing || conn.driver.failed() {
    return
  }
  match conn.operations.finish_fetch(request_id) {
    Ok(_) => ()
    Err(Driver(_)) => self.queue_cleanup(conn.id)
    Err(Session(_)) => self.finish_fill_for_request(conn, request_id)
  }
}

///|
fn RelayServer::finish_fill_for_request(
  self : RelayServer,
  conn : RelayConnection,
  request_id : @session.RequestId,
) -> Unit {
  let streams : Array[@session.StreamId] = []
  let mut link_id : Int64? = None
  for (stream, entry) in conn.fill_stream_refs {
    if entry.request_id == request_id {
      streams.push(stream)
      link_id = Some(entry.link_id)
    }
  }
  for stream in streams {
    conn.fill_stream_refs.remove(stream)
  }
  match conn.fill_request_links.remove_and_get(request_id) {
    Some(value) => link_id = Some(value)
    None => ()
  }
  match link_id {
    Some(id) => self.finish_fill_for_link(conn, id)
    None => ()
  }
}
