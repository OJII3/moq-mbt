///|
/// Prepare outbound Authorization Token parameters against a copy of the
/// outbound alias table without mutating the session. The caller encodes the
/// returned parameters and only then calls `commit_outbound_parameters`.
/// REGISTER that cannot fit the peer's advertised cache is sent as USE_VALUE
/// and not retained; USE_ALIAS of an unregistered alias is rejected. Resolved
/// duplicate (Token Type, Token Value) pairs are rejected with
/// `OutboundMalformedAuthToken`, and conflicting alias registrations return
/// `OutboundDuplicateAuthTokenAlias`.
///
/// USE_ALIAS on a different stream than an unacknowledged REGISTER is
/// rewritten to USE_VALUE. DELETE is rejected while the alias has an
/// unacknowledged REGISTER or USE_ALIAS. Only response messages acknowledge
/// aliases; pending state is released when a request stream ends, resets, or
/// is cancelled before a response.
fn Session::prepare_outbound_parameters(
  self : Session,
  stream : StreamId,
  parameters : Array[@protocol.MessageParameter],
) -> Result[PreparedOutboundParameters, SessionError] {
  let temp : Map[UInt64, OutboundAuthTokenEntry] = Map([])
  for (token_alias, entry) in self.auth_token_cache.outbound {
    temp[token_alias] = {
      token_type: entry.token_type,
      value: entry.value,
      registered: entry.registered,
      acknowledged: entry.acknowledged,
      pending_register_stream: entry.pending_register_stream,
      pending_use_streams: entry.pending_use_streams.copy(),
    }
  }
  let mut outbound_size = self.auth_token_cache.outbound_size_bytes
  let limit = self.peer_max_auth_token_cache_size
  let seen : Array[(UInt64, Bytes)] = []
  let result : Array[@protocol.MessageParameter] = []
  for parameter in parameters {
    match parameter {
      AuthorizationToken(token) =>
        match token {
          UseValue(token_type, value) => {
            if auth_token_seen(seen, token_type, value) {
              return Err(OutboundMalformedAuthToken)
            }
            seen.push((token_type, value))
            result.push(AuthorizationToken(UseValue(token_type, value)))
          }
          Register(token_alias, token_type, value) => {
            let size = 16UL + value.length().to_uint64()
            match temp.get(token_alias) {
              Some(entry) if entry.registered =>
                if entry.token_type == token_type && entry.value == value {
                  if auth_token_seen(seen, token_type, value) {
                    return Err(OutboundMalformedAuthToken)
                  }
                  seen.push((token_type, value))
                  result.push(AuthorizationToken(UseValue(token_type, value)))
                } else {
                  return Err(OutboundDuplicateAuthTokenAlias)
                }
              _ =>
                if auth_token_seen(seen, token_type, value) {
                  return Err(OutboundMalformedAuthToken)
                } else if auth_token_fits(limit, outbound_size, size) {
                  temp[token_alias] = {
                    token_type,
                    value,
                    registered: true,
                    acknowledged: false,
                    pending_register_stream: Some(stream),
                    pending_use_streams: [],
                  }
                  outbound_size = outbound_size + size
                  seen.push((token_type, value))
                  result.push(
                    AuthorizationToken(Register(token_alias, token_type, value)),
                  )
                } else {
                  ignore(temp.remove_and_get(token_alias))
                  seen.push((token_type, value))
                  result.push(AuthorizationToken(UseValue(token_type, value)))
                }
            }
          }
          UseAlias(token_alias) =>
            match temp.get(token_alias) {
              Some(entry) =>
                if !entry.registered {
                  ignore(temp.remove_and_get(token_alias))
                  return Err(OutboundUnknownAuthTokenAlias)
                } else if auth_token_seen(seen, entry.token_type, entry.value) {
                  return Err(OutboundMalformedAuthToken)
                } else if entry.acknowledged ||
                  entry.pending_register_stream == Some(stream) {
                  seen.push((entry.token_type, entry.value))
                  let uses = entry.pending_use_streams.copy()
                  uses.push(stream)
                  entry.pending_use_streams = uses
                  temp[token_alias] = entry
                  result.push(AuthorizationToken(UseAlias(token_alias)))
                } else {
                  seen.push((entry.token_type, entry.value))
                  result.push(
                    AuthorizationToken(UseValue(entry.token_type, entry.value)),
                  )
                }
              None => return Err(OutboundUnknownAuthTokenAlias)
            }
          Delete(token_alias) =>
            match temp.get(token_alias) {
              Some(entry) =>
                if !entry.registered {
                  ignore(temp.remove_and_get(token_alias))
                } else if !entry.acknowledged ||
                  !entry.pending_use_streams.is_empty() {
                  return Err(AuthTokenAliasUnacknowledged)
                } else {
                  ignore(temp.remove_and_get(token_alias))
                  let size = 16UL + entry.value.length().to_uint64()
                  if outbound_size >= size {
                    outbound_size = outbound_size - size
                  } else {
                    outbound_size = 0UL
                  }
                  result.push(AuthorizationToken(Delete(token_alias)))
                }
              None => return Err(OutboundUnknownAuthTokenAlias)
            }
          @protocol.AuthToken::.. => return Err(OutboundMalformedAuthToken)
        }
      _ => result.push(parameter)
    }
  }
  Ok({ parameters: result, outbound: temp, outbound_size_bytes: outbound_size, })
}

///|
/// Commit an outbound alias table after the message encoding succeeded.
fn Session::commit_outbound_parameters(
  self : Session,
  prepared : PreparedOutboundParameters,
) -> Unit {
  self.auth_token_cache.outbound = prepared.outbound
  self.auth_token_cache.outbound_size_bytes = prepared.outbound_size_bytes
}

///|
/// Synchronously validate outbound Authorization Token parameters without
/// committing alias state. The actual prepare/commit happens at message encode
/// time; this keeps local Outbound* errors synchronous at the API call.
fn Session::validate_outbound_parameters(
  self : Session,
  parameters : Array[@protocol.MessageParameter],
) -> Result[Unit, SessionError] {
  if !has_auth_token_parameter(parameters) {
    return Ok(())
  }
  match
    self.prepare_outbound_parameters(auth_token_validation_stream, parameters) {
    Ok(_) => Ok(())
    Err(error) => Err(error)
  }
}

///|
/// Acknowledge pending outbound alias operations when a response for a message
/// sent on `stream` arrives. SETUP-registered aliases are treated as
/// acknowledged once the handshake completes (peer SETUP received).
fn Session::acknowledge_outbound_auth_tokens(
  self : Session,
  stream : StreamId,
) -> Unit {
  let aliases : Array[UInt64] = []
  for (token_alias, _) in self.auth_token_cache.outbound {
    aliases.push(token_alias)
  }
  for token_alias in aliases {
    match self.auth_token_cache.outbound.get(token_alias) {
      Some(entry) => {
        let mut changed = false
        match entry.pending_register_stream {
          Some(pending) if pending == stream => {
            entry.acknowledged = true
            entry.pending_register_stream = None
            changed = true
          }
          _ => ()
        }
        let remaining : Array[StreamId] = []
        let mut removed = false
        for pending_stream in entry.pending_use_streams {
          if !removed && pending_stream == stream {
            removed = true
          } else {
            remaining.push(pending_stream)
          }
        }
        if removed {
          entry.pending_use_streams = remaining
          changed = true
        }
        if changed {
          self.auth_token_cache.outbound[token_alias] = entry
        }
      }
      None => ()
    }
  }
}

///|
/// Response messages that acknowledge an outbound request/update. Data-stream
/// messages such as PUBLISH_STATE_NOTIFY, PUBLISH_DONE, or REQUEST_UPDATE do
/// not acknowledge an alias REGISTER/USE_ALIAS.
fn control_message_acknowledges_auth_tokens(
  message : @protocol.ControlMessage,
) -> Bool {
  match message {
    SubscribeOk(_) | RequestOk(_) | RequestError(_) | FetchOk(_) => true
    _ => false
  }
}

///|
/// Release pending outbound alias state when a request stream ends, resets, or
/// is cancelled before a response. Pending USE_ALIAS entries for the stream are
/// removed. An unacknowledged REGISTER sent on the terminated stream is purged
/// from the local mapping (subsequent USE_ALIAS returns
/// OutboundUnknownAuthTokenAlias) because the peer may or may not have
/// registered it and no response can arrive on the terminated stream; the peer
/// may retain a stale cache entry until session end.
fn Session::release_outbound_auth_tokens_on_stream(
  self : Session,
  stream : StreamId,
) -> Unit {
  let aliases : Array[UInt64] = []
  for (token_alias, _) in self.auth_token_cache.outbound {
    aliases.push(token_alias)
  }
  for token_alias in aliases {
    match self.auth_token_cache.outbound.get(token_alias) {
      Some(entry) =>
        if !entry.acknowledged && entry.pending_register_stream == Some(stream) {
          ignore(self.auth_token_cache.outbound.remove_and_get(token_alias))
          let size = 16UL + entry.value.length().to_uint64()
          if self.auth_token_cache.outbound_size_bytes >= size {
            self.auth_token_cache.outbound_size_bytes = self.auth_token_cache.outbound_size_bytes -
              size
          } else {
            self.auth_token_cache.outbound_size_bytes = 0UL
          }
        } else {
          let remaining : Array[StreamId] = []
          let mut changed = false
          for pending in entry.pending_use_streams {
            if pending == stream {
              changed = true
            } else {
              remaining.push(pending)
            }
          }
          if entry.pending_register_stream == Some(stream) {
            entry.pending_register_stream = None
            changed = true
          }
          if changed {
            entry.pending_use_streams = remaining
            self.auth_token_cache.outbound[token_alias] = entry
          }
        }
      None => ()
    }
  }
}

///|
/// Normalize Authorization Token parameters stored as local metadata (for
/// example `register_published_track` parameters that are never sent on the
/// wire) to resolved USE_VALUE tokens without mutating the alias cache.
fn Session::normalize_local_auth_tokens(
  self : Session,
  parameters : Array[@protocol.MessageParameter],
) -> Result[Array[@protocol.MessageParameter], SessionError] {
  let result : Array[@protocol.MessageParameter] = []
  for parameter in parameters {
    match parameter {
      AuthorizationToken(token) =>
        match token {
          UseValue(token_type, value) | Register(_, token_type, value) =>
            result.push(AuthorizationToken(UseValue(token_type, value)))
          UseAlias(token_alias) =>
            match self.auth_token_cache.outbound.get(token_alias) {
              Some(entry) if entry.registered =>
                result.push(
                  AuthorizationToken(UseValue(entry.token_type, entry.value)),
                )
              _ => return Err(OutboundUnknownAuthTokenAlias)
            }
          Delete(_) => ()
          @protocol.AuthToken::.. => ()
        }
      _ => result.push(parameter)
    }
  }
  Ok(result)
}

///|
/// Resolve Authorization Token parameters for a desired subscription snapshot.
/// REGISTER/USE_ALIAS become USE_VALUE using the current outbound cache (or a
/// REGISTER earlier in the same parameter list), DELETE is dropped, duplicate
/// token values are removed, and all other parameters (including
/// FILL_PARAMETERS) are kept unchanged. An unresolved USE_ALIAS returns
/// `OutboundUnknownAuthTokenAlias` instead of silently dropping the token. The
/// snapshot therefore never depends on alias state in a future session.
fn Session::desired_subscription_parameters(
  self : Session,
  parameters : Array[@protocol.MessageParameter],
) -> Result[Array[@protocol.MessageParameter], SessionError] {
  let result : Array[@protocol.MessageParameter] = []
  let local_aliases : Map[UInt64, (UInt64, Bytes)] = Map([])
  let seen : Array[(UInt64, Bytes)] = []
  for parameter in parameters {
    match parameter {
      AuthorizationToken(token) =>
        match token {
          Register(token_alias, token_type, value) => {
            local_aliases[token_alias] = (token_type, value)
            if !auth_token_seen(seen, token_type, value) {
              seen.push((token_type, value))
              result.push(AuthorizationToken(UseValue(token_type, value)))
            }
          }
          UseValue(token_type, value) =>
            if !auth_token_seen(seen, token_type, value) {
              seen.push((token_type, value))
              result.push(AuthorizationToken(UseValue(token_type, value)))
            }
          UseAlias(token_alias) =>
            match local_aliases.get(token_alias) {
              Some((token_type, value)) =>
                if !auth_token_seen(seen, token_type, value) {
                  seen.push((token_type, value))
                  result.push(AuthorizationToken(UseValue(token_type, value)))
                }
              None =>
                match self.auth_token_cache.outbound.get(token_alias) {
                  Some(entry) if entry.registered =>
                    if !auth_token_seen(seen, entry.token_type, entry.value) {
                      seen.push((entry.token_type, entry.value))
                      result.push(
                        AuthorizationToken(
                          UseValue(entry.token_type, entry.value),
                        ),
                      )
                    }
                  _ => return Err(OutboundUnknownAuthTokenAlias)
                }
            }
          Delete(_) => ()
          @protocol.AuthToken::.. => ()
        }
      _ => result.push(parameter)
    }
  }
  Ok(result)
}

///|
/// Returns the peer-registered Authorization Tokens currently in the session
/// token cache, ordered by Token Alias. Entries remain until the peer deletes
/// them, including after they expire.
pub fn Session::auth_tokens(self : Session) -> Array[AuthTokenEntry] {
  let aliases : Array[UInt64] = []
  for (token_alias, _) in self.auth_token_cache.inbound {
    aliases.push(token_alias)
  }
  aliases.sort_by(fn(a, b) { compare_auth_token_alias(a, b) })
  let entries : Array[AuthTokenEntry] = []
  for token_alias in aliases {
    match self.auth_token_cache.inbound.get(token_alias) {
      Some(entry) =>
        entries.push({
          token_alias,
          token_type: entry.token_type,
          value: entry.value,
          expired: entry.expired,
        })
      None => ()
    }
  }
  entries
}

///|
/// Mark a peer-registered token_alias as expired. The token_alias and its cache size are
/// retained until the peer deletes it; future USE_ALIAS messages fail with
/// EXPIRED_AUTH_TOKEN (Draft 22 §8.9).
pub fn Session::expire_auth_token_alias(
  self : Session,
  token_alias : UInt64,
) -> Result[Unit, SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  match self.auth_token_cache.inbound.get(token_alias) {
    Some(entry) => {
      entry.expired = true
      self.auth_token_cache.inbound[token_alias] = entry
      Ok(())
    }
    None => Err(UnknownAuthTokenAlias)
  }
}
