///|
fn Session::peer_request_id_seen(
  self : Session,
  request_id : RequestId,
) -> Bool {
  self.requests.peer_request_id_seen(request_id)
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
  self.requests.register_peer_update(update_id, stream)
  Ok(())
}

///|
fn Session::release_peer_update_id(
  self : Session,
  update_id : RequestId,
) -> Unit {
  self.requests.release_peer_update(update_id, self.config.max_peer_update_ids)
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
  self.requests.release_peer_update_ids_for_stream(
    stream,
    self.config.max_peer_update_ids,
  )
}

///|
/// The effective local MAX_REQUEST_UPDATES value is the advertised option
/// value; an explicit option in the local Setup wins over the config default.
/// Zero means unlimited (Draft 22 §9.1.7).
fn setup_max_request_updates(setup : @protocol.Setup) -> UInt64 {
  let mut result = 0UL
  for option in setup.options {
    if option.kind == @protocol.setup_option_max_request_updates {
      match option.value {
        Integer(value) => result = value
        Data(_) => ()
        @protocol.OptionValue::.. => ()
      }
    }
  }
  result
}

///|
/// Add MAX_REQUEST_UPDATES from the config default when the caller's Setup
/// does not already carry it. An existing option (including an explicit zero)
/// is left untouched so Setup validation reports duplicates and invalid
/// values as before.
fn with_max_request_updates(
  setup : @protocol.Setup,
  default_limit : UInt64,
) -> @protocol.Setup {
  for option in setup.options {
    if option.kind == @protocol.setup_option_max_request_updates {
      return setup
    }
  }
  if default_limit == 0UL {
    return setup
  }
  let options : Array[@protocol.SetupOption] = []
  let mut inserted = false
  for option in setup.options {
    if !inserted && option.kind > @protocol.setup_option_max_request_updates {
      options.push({
        kind: @protocol.setup_option_max_request_updates,
        value: Integer(default_limit),
      })
      inserted = true
    }
    options.push(option)
  }
  if !inserted {
    options.push({
      kind: @protocol.setup_option_max_request_updates,
      value: Integer(default_limit),
    })
  }
  { options, }
}

///|
/// Draft 22 §9.1.7: receiving a REQUEST_UPDATE on a stream that already has
/// MAX_REQUEST_UPDATES outstanding updates MUST close the session with
/// TOO_MANY_REQUEST_UPDATES (0x1B).
fn Session::ensure_request_update_allowed(
  self : Session,
  outstanding : Int32,
) -> Result[Unit, SessionError] {
  let limit = self.local_max_request_updates
  if limit > 0UL && outstanding.to_uint64() >= limit {
    Err(TooManyRequestUpdates)
  } else {
    Ok(())
  }
}
