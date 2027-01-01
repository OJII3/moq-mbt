///|
/// @effects-api
fn Session::publish_application_namespace(
  self : Session,
  ns : @protocol.TrackNamespace,
) -> Result[Array[SessionAction], SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  if ns.is_reserved() {
    return Err(ReservedNamespace)
  }
  match self.broadcast_namespace_available(ns) {
    Ok(actions) => {
      append_unique_namespace(self.requests.application_namespaces, ns)
      Ok(self.finish_actions(actions))
    }
    Err(error) => Err(error)
  }
}

///|
/// @effects-api
fn Session::withdraw_application_namespace(
  self : Session,
  ns : @protocol.TrackNamespace,
) -> Result[Array[SessionAction], SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match self.plan_broadcast_namespace_done(ns) {
    Ok(plans) => {
      remove_namespace(self.requests.application_namespaces, ns)
      let actions : Array[SessionAction] = []
      self.commit_broadcast_namespace_done(ns, plans, actions)
      Ok(self.finish_actions(actions))
    }
    Err(error) => Err(error)
  }
}

///|
fn append_unique_namespace(
  namespaces : Array[@protocol.TrackNamespace],
  ns : @protocol.TrackNamespace,
) -> Unit {
  if !namespaces.contains(ns) {
    namespaces.push(ns)
  }
}

///|
fn remove_namespace(
  namespaces : Array[@protocol.TrackNamespace],
  ns : @protocol.TrackNamespace,
) -> Unit {
  if namespaces.search(ns) is Some(value) {
    ignore(namespaces.remove(value))
  }
}

///|
fn plan_namespace_available(
  prefix : @protocol.TrackNamespace,
  active : Array[@protocol.TrackNamespace],
  planned : Array[(@protocol.TrackNamespace, Bytes)],
  limit : UInt64,
  ns : @protocol.TrackNamespace,
) -> Result[Unit, SessionError] {
  if !namespace_has_prefix(ns, prefix) {
    return Ok(())
  }
  if active.contains(ns) {
    return Ok(())
  }
  for (existing, _) in planned {
    if existing == ns {
      return Ok(())
    }
  }
  if limit > 0UL && (active.length() + planned.length()).to_uint64() >= limit {
    return Err(BufferLimitExceeded)
  }
  let suffix = @protocol.TrackNamespace::{
    fields: ns.fields[prefix.fields.length():].to_owned(),
  }
  match @protocol.encode_namespace({ track_namespace: suffix, }) {
    Ok(bytes) => {
      planned.push((ns, bytes))
      Ok(())
    }
    Err(error) => Err(Encoding(error))
  }
}

///|
fn Session::commit_namespace_available(
  self : Session,
  stream : StreamId,
  planned : Array[(@protocol.TrackNamespace, Bytes)],
  actions : Array[SessionAction],
) -> Unit {
  let inbound = match self.requests.inbound_namespace_subscription(stream) {
    Some(value) => value
    None => return
  }
  let request_id = inbound.request_id
  for (ns, bytes) in planned {
    inbound.active_namespaces.push(ns)
    self.emit_notice(
      Namespace(
        PeerNamespaceDiscoveredNotice(
          InboundRequest::new(request_id, stream),
          ns,
        ),
      ),
    )
    actions.push(SendChunk(stream, bytes))
  }
}

///|
fn Session::plan_broadcast_namespace_available(
  self : Session,
  ns : @protocol.TrackNamespace,
) -> Result[
  Array[(StreamId, Array[(@protocol.TrackNamespace, Bytes)])],
  SessionError,
] {
  let plans : Array[(StreamId, Array[(@protocol.TrackNamespace, Bytes)])] = []
  for (stream, inbound) in self.requests.all_inbound_namespace_subscriptions() {
    if !inbound.core.state.is_accepted() {
      continue
    }
    let planned : Array[(@protocol.TrackNamespace, Bytes)] = []
    match
      plan_namespace_available(
        inbound.prefix,
        inbound.active_namespaces,
        planned,
        self.config.max_active_namespaces,
        ns,
      ) {
      Ok(_) => ()
      Err(error) => return Err(error)
    }
    if !planned.is_empty() {
      plans.push((stream, planned))
    }
  }
  Ok(plans)
}

///|
fn Session::commit_broadcast_namespace_available(
  self : Session,
  plans : Array[(StreamId, Array[(@protocol.TrackNamespace, Bytes)])],
  actions : Array[SessionAction],
) -> Unit {
  for (stream, planned) in plans {
    self.commit_namespace_available(stream, planned, actions)
  }
}

///|
fn Session::broadcast_namespace_available(
  self : Session,
  ns : @protocol.TrackNamespace,
) -> Result[Array[SessionAction], SessionError] {
  let plans = match self.plan_broadcast_namespace_available(ns) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  let actions : Array[SessionAction] = []
  self.commit_broadcast_namespace_available(plans, actions)
  Ok(actions)
}

///|
fn Session::plan_broadcast_namespace_done(
  self : Session,
  ns : @protocol.TrackNamespace,
) -> Result[Array[(StreamId, Bytes)], SessionError] {
  let plans : Array[(StreamId, Bytes)] = []
  for (stream, inbound) in self.requests.all_inbound_namespace_subscriptions() {
    if !inbound.active_namespaces.contains(ns) {
      continue
    }
    let suffix = @protocol.TrackNamespace::{
      fields: ns.fields[inbound.prefix.fields.length():].to_owned(),
    }
    match @protocol.encode_namespace_done({ track_namespace: suffix, }) {
      Ok(bytes) => plans.push((stream, bytes))
      Err(error) => return Err(Encoding(error))
    }
  }
  Ok(plans)
}

///|
fn Session::commit_broadcast_namespace_done(
  self : Session,
  ns : @protocol.TrackNamespace,
  plans : Array[(StreamId, Bytes)],
  actions : Array[SessionAction],
) -> Unit {
  for (stream, bytes) in plans {
    let inbound = match self.requests.inbound_namespace_subscription(stream) {
      Some(value) => value
      None => continue
    }
    match inbound.active_namespaces.search(ns) {
      Some(index) => ignore(inbound.active_namespaces.remove(index))
      None => ()
    }
    let request_id = inbound.request_id
    self.emit_notice(
      Namespace(
        PeerNamespaceNoLongerAvailableNotice(
          InboundRequest::new(request_id, stream),
          ns,
        ),
      ),
    )
    actions.push(SendChunk(stream, bytes))
  }
}

///|
fn Session::broadcast_namespace_done(
  self : Session,
  ns : @protocol.TrackNamespace,
) -> Result[Array[SessionAction], SessionError] {
  let plans = match self.plan_broadcast_namespace_done(ns) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  let actions : Array[SessionAction] = []
  self.commit_broadcast_namespace_done(ns, plans, actions)
  Ok(actions)
}
