///|
fn RelayCore::handle_track_notice(
  self : RelayCore,
  conn : RelayConnection,
  notice : @session.TrackNotice,
) -> Unit {
  match notice {
    MalformedSubscriptionTrackNotice(request_id, track, _reason) =>
      self.handle_malformed_track(conn, request_id, track_key(track))
    MalformedFetchTrackNotice(request_id, track, _reason) =>
      self.handle_malformed_track(conn, request_id, track_key(track))
    @session.TrackNotice::.. => ()
  }
}

///|
fn RelayCore::handle_malformed_track_source(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
  key : String,
) -> Unit {
  self.handle_malformed_track(conn, request_id, key)
}

///|
fn RelayCore::handle_malformed_track_for_job(
  self : RelayCore,
  job : UpstreamFetchJob,
) -> Unit {
  match self.connections.get(job.publisher_connection_id) {
    Some(conn) => self.remove_malformed_sources(conn, job.track_key)
    None => ()
  }
  self.handle_malformed_track_key(job.track_key)
}

///|
fn RelayCore::handle_malformed_track(
  self : RelayCore,
  conn : RelayConnection,
  request_id : @session.RequestId,
  key : String,
) -> Unit {
  let mut actual_key = key
  match conn.upstream_fetch_jobs.get(request_id) {
    Some(job_id) =>
      match self.upstream_fetches.get(job_id) {
        Some(job) => actual_key = job.track_key
        None => ()
      }
    None => ()
  }
  self.remove_malformed_sources(conn, actual_key)
  self.handle_malformed_track_key(actual_key)
}

///|
fn RelayCore::remove_malformed_sources(
  self : RelayCore,
  conn : RelayConnection,
  key : String,
) -> Unit {
  let publisher_ids : Array[@session.RequestId] = []
  for request_id in sorted_request_id_keys(conn.publishers) {
    guard conn.publishers.get(request_id) is Some(publisher) else { continue }
    if publisher.track_key == key {
      publisher_ids.push(request_id)
    }
  }
  for request_id in sorted_request_ids(publisher_ids) {
    conn.publishers.remove(request_id)
    if !conn.closing && !self.port_failed(conn) {
      match self.stamp(conn).cancel_request(request_id) {
        Ok(_) => ()
        Err(Driver(_)) => self.queue_cleanup(conn.id)
        Err(Session(error)) => self.record_session_error(conn.id, error)
      }
    }
    self.remove_source_from_track(
      key,
      conn.id,
      request_id,
      @protocol.publish_done_malformed_track,
      true,
    )
  }
  let subscription_ids : Array[@session.RequestId] = []
  for request_id in sorted_request_id_keys(conn.upstream_subscriptions) {
    guard conn.upstream_subscriptions.get(request_id) is Some(subscription) else {
      continue
    }
    if subscription.track_key == key {
      subscription_ids.push(request_id)
    }
  }
  for request_id in sorted_request_ids(subscription_ids) {
    conn.upstream_subscriptions.remove(request_id)
    if !conn.closing && !self.port_failed(conn) {
      match self.stamp(conn).cancel_request(request_id) {
        Ok(_) => ()
        Err(Driver(_)) => self.queue_cleanup(conn.id)
        Err(Session(error)) => self.record_session_error(conn.id, error)
      }
    }
    self.remove_source_from_track(
      key,
      conn.id,
      request_id,
      @protocol.publish_done_malformed_track,
      true,
    )
  }
}

///|
fn RelayCore::handle_malformed_track_key(
  self : RelayCore,
  key : String,
) -> Unit {
  self.cancel_malformed_upstream_fetches(key)
  match self.tracks.get(key) {
    Some(hub) => self.terminate_malformed_links(hub)
    None => ()
  }
  self.terminate_malformed_outgoing_publishes(key)
  self.reset_malformed_downstream_fetches(key)
  self.reject_pending_subscriptions_for_track(
    key, @protocol.request_error_malformed_track,
  )
  self.cancel_upstream_subscriptions_without_demand(key)
  self.maybe_remove_empty_track(key)
}

///|
fn RelayCore::terminate_malformed_outgoing_publishes(
  self : RelayCore,
  key : String,
) -> Unit {
  for id in self.connection_ids() {
    guard self.connections.get(id) is Some(conn) else { continue }
    let request_ids : Array[@session.RequestId] = []
    for request_id in sorted_request_id_keys(conn.outgoing_publishes) {
      guard conn.outgoing_publishes.get(request_id) is Some(state) else {
        continue
      }
      if state.track_key == key && !state.link_created {
        request_ids.push(request_id)
      }
    }
    for request_id in sorted_request_ids(request_ids) {
      guard conn.outgoing_publishes.get(request_id) is Some(state) else {
        continue
      }
      let stream = match (state.accepted, state.request_stream) {
        (true, Some(stream)) => Some(stream)
        _ => None
      }
      match stream {
        Some(stream) => {
          conn.outgoing_publishes.remove(request_id)
          if conn.closing || self.port_failed(conn) {
            continue
          }
          match
            self
            .stamp(conn)
            .publish_done(stream, @protocol.publish_done_malformed_track, b"") {
            Ok(_) => ()
            Err(Driver(_)) => self.queue_cleanup(conn.id)
            Err(Session(error)) => self.record_session_error(conn.id, error)
          }
        }
        None => state.malformed = true
      }
    }
  }
}

///|
fn RelayCore::cancel_malformed_upstream_fetches(
  self : RelayCore,
  key : String,
) -> Unit {
  let job_ids : Array[Int64] = []
  for job_id in sorted_int64_keys(self.upstream_fetches) {
    guard self.upstream_fetches.get(job_id) is Some(job) else { continue }
    if !job.closed && job.track_key == key {
      job_ids.push(job_id)
    }
  }
  for job_id in @primitives.sorted_int64s(job_ids) {
    guard self.upstream_fetches.get(job_id) is Some(job) else { continue }
    if job.closed {
      continue
    }
    self.cancel_upstream_fetch_request(job)
    match self.connections.get(job.downstream_connection_id) {
      Some(downstream) =>
        if !downstream.closing && !self.port_failed(downstream) {
          if job.downstream_accepted {
            match
              self
              .stamp(downstream)
              .abort_fetch(
                job.downstream_request_id,
                @protocol.stream_reset_malformed_track,
              ) {
              Ok(_) => ()
              Err(Driver(_)) => self.queue_cleanup(downstream.id)
              Err(Session(error)) =>
                self.record_session_error(downstream.id, error)
            }
            self.drop_fetch_response(downstream, job.downstream_request_id)
          } else {
            self.reject_fetch_with_error(downstream, job.downstream_token, {
              code: @protocol.request_error_malformed_track,
              retry_interval: 0UL,
              reason: b"",
              redirect: b"",
            })
          }
        }
      None => ()
    }
    self.cleanup_upstream_fetch_job(job.id)
  }
}

///|
fn RelayCore::terminate_malformed_links(
  self : RelayCore,
  hub : HubTrack,
) -> Unit {
  for link_id in sorted_int64_keys(hub.links) {
    guard hub.links.get(link_id) is Some(link) else { continue }
    if !link.active || link.done_sent {
      continue
    }
    link.pending_done = Some({
      code: @protocol.publish_done_malformed_track,
      reason: b"",
    })
    match self.connections.get(link.connection_id) {
      Some(conn) => {
        self.drop_link_targets_with_code(
          conn, link, @protocol.stream_reset_malformed_track,
        )
        let fill_request_ids = remove_fill_mappings_for_link(conn, link.id)
        for request_id in fill_request_ids {
          if !conn.closing && !self.port_failed(conn) {
            match
              self
              .stamp(conn)
              .abort_fetch(request_id, @protocol.stream_reset_malformed_track) {
              Ok(_) => ()
              Err(Driver(_)) => self.queue_cleanup(conn.id)
              Err(Session(error)) => self.record_session_error(conn.id, error)
            }
          }
          self.drop_fetch_response(conn, request_id)
        }
        link.fill_pending = 0
        if link.pending_done is Some(_) {
          self.try_complete_link(link)
        }
      }
      None => ()
    }
  }
}

///|
fn RelayCore::reset_malformed_downstream_fetches(
  self : RelayCore,
  key : String,
) -> Unit {
  for connection_id in self.connection_ids() {
    guard self.connections.get(connection_id) is Some(conn) else { continue }
    if conn.closing || self.port_failed(conn) {
      continue
    }
    let request_ids : Array[@session.RequestId] = []
    for request_id in sorted_request_id_keys(conn.fetch_responses) {
      if conn.fill_request_links.contains(request_id) {
        continue
      }
      let matches = match conn.downstream_fetch_jobs.get(request_id) {
        Some(job_id) =>
          match self.upstream_fetches.get(job_id) {
            Some(job) => job.track_key == key
            None => false
          }
        None =>
          match self.stamp(conn).track_for_request(request_id) {
            Some(track) => track_key(track) == key
            None => false
          }
      }
      if matches {
        request_ids.push(request_id)
      }
    }
    for request_id in request_ids {
      match
        self
        .stamp(conn)
        .abort_fetch(request_id, @protocol.stream_reset_malformed_track) {
        Ok(_) => ()
        Err(Driver(_)) => self.queue_cleanup(conn.id)
        Err(Session(error)) => self.record_session_error(conn.id, error)
      }
      self.drop_fetch_response(conn, request_id)
    }
  }
}
