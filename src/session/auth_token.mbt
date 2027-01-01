///|
/// A peer-registered Authorization Token alias entry returned by
/// `Session::auth_tokens`.
#derive(Debug, Eq)
pub(all) struct AuthTokenEntry {
  token_alias : UInt64
  token_type : UInt64
  value : Bytes
  expired : Bool
}

///|
priv struct InboundAuthTokenEntry {
  token_type : UInt64
  value : Bytes
  mut expired : Bool
}

///|
priv struct OutboundAuthTokenEntry {
  token_type : UInt64
  value : Bytes
  mut registered : Bool
  mut acknowledged : Bool
  mut pending_register_stream : StreamId?
  mut pending_use_streams : Array[StreamId]
}

///|
/// Transactional result of `prepare_outbound_parameters`. The outbound alias
/// cache is not mutated until `commit_outbound_parameters` is called after the
/// message has been encoded successfully.
priv struct PreparedOutboundParameters {
  parameters : Array[@protocol.MessageParameter]
  outbound : Map[UInt64, OutboundAuthTokenEntry]
  outbound_size_bytes : UInt64
}

///|
/// Per-session Authorization Token cache. The inbound cache holds tokens the
/// peer registered with this endpoint (bounded by our advertised
/// MAX_AUTH_TOKEN_CACHE_SIZE); the outbound cache tracks aliases this endpoint
/// registered with the peer (bounded by the peer's option). Alias spaces are
/// separate by direction (Draft 22 §8.9, §9.1.3).
priv struct AuthTokenCache {
  inbound : Map[UInt64, InboundAuthTokenEntry]
  mut inbound_size_bytes : UInt64
  mut outbound : Map[UInt64, OutboundAuthTokenEntry]
  mut outbound_size_bytes : UInt64
  mut local_setup_tokens : Array[@protocol.AuthToken]
  local_limit_bytes : UInt64
}

///|
fn AuthTokenCache::new(local_limit : UInt64) -> AuthTokenCache {
  {
    inbound: {},
    inbound_size_bytes: 0UL,
    outbound: {},
    outbound_size_bytes: 0UL,
    local_setup_tokens: [],
    local_limit_bytes: local_limit,
  }
}

///|
fn AuthTokenCache::clear(self : AuthTokenCache) -> Unit {
  self.inbound.clear()
  self.inbound_size_bytes = 0UL
  self.outbound.clear()
  self.outbound_size_bytes = 0UL
  self.local_setup_tokens.clear()
}

///|
fn auth_token_fits(limit : UInt64, used : UInt64, size : UInt64) -> Bool {
  used <= limit && size <= limit - used
}

///|
fn auth_token_seen(
  seen : Array[(UInt64, Bytes)],
  token_type : UInt64,
  value : Bytes,
) -> Bool {
  for (seen_type, seen_value) in seen {
    if seen_type == token_type && seen_value == value {
      return true
    }
  }
  false
}

///|
fn compare_auth_token_alias(a : UInt64, b : UInt64) -> Int32 {
  if a < b {
    -1
  } else if a > b {
    1
  } else {
    0
  }
}

///|
fn role_is_server(role : SessionRole) -> Bool {
  match role {
    Client => false
    Server => true
  }
}

///|
fn auth_token_request_error(code : UInt64) -> @protocol.RequestErrorMessage {
  { code, retry_interval: 0UL, reason: b"", redirect: b"", }
}

///|
/// Sentinel stream used only by synchronous outbound parameter validation.
let auth_token_validation_stream : StreamId = StreamId(-1L)

///|
fn has_auth_token_parameter(
  parameters : Array[@protocol.MessageParameter],
) -> Bool {
  for parameter in parameters {
    if parameter is AuthorizationToken(_) {
      return true
    }
  }
  false
}

///|
/// Validate the local SETUP tokens and build the initial outbound alias table.
/// Local client SETUP must not carry DELETE or USE_ALIAS because the server
/// closes with PROTOCOL_VIOLATION (Draft 22 §9.1.4).
fn AuthTokenCache::from_local_setup(
  role : SessionRole,
  setup : @protocol.Setup,
) -> Result[AuthTokenCache, SessionError] {
  let local_limit = @protocol.setup_max_auth_token_cache_size(setup)
  let tokens = match @protocol.setup_auth_tokens(setup) {
    Ok(value) => value
    Err(_) => return Err(Handshake(InvalidAuthTokenStructure))
  }
  let cache = AuthTokenCache::new(local_limit)
  cache.local_setup_tokens = tokens.copy()
  let seen : Array[(UInt64, Bytes)] = []
  for token in tokens {
    match token {
      Register(token_alias, token_type, value) => {
        if cache.outbound.contains(token_alias) {
          return Err(DuplicateAuthTokenAlias)
        }
        cache.outbound[token_alias] = {
          token_type,
          value,
          registered: false,
          acknowledged: false,
          pending_register_stream: None,
          pending_use_streams: [],
        }
        if auth_token_seen(seen, token_type, value) {
          return Err(MalformedAuthToken)
        }
        seen.push((token_type, value))
      }
      Delete(token_alias) => {
        if !role_is_server(role) {
          return Err(Handshake(InvalidAuthTokenAlias))
        }
        match cache.outbound.remove_and_get(token_alias) {
          Some(_) => ()
          None => return Err(UnknownAuthTokenAlias)
        }
      }
      UseAlias(token_alias) => {
        if !role_is_server(role) {
          return Err(Handshake(InvalidAuthTokenAlias))
        }
        match cache.outbound.get(token_alias) {
          Some(entry) =>
            if auth_token_seen(seen, entry.token_type, entry.value) {
              return Err(MalformedAuthToken)
            } else {
              seen.push((entry.token_type, entry.value))
            }
          None => return Err(UnknownAuthTokenAlias)
        }
      }
      UseValue(token_type, value) => {
        if auth_token_seen(seen, token_type, value) {
          return Err(MalformedAuthToken)
        }
        seen.push((token_type, value))
      }
      @protocol.AuthToken::.. =>
        return Err(Handshake(InvalidAuthTokenStructure))
    }
  }
  Ok(cache)
}

///|
/// Process peer SETUP AUTHORIZATION TOKEN options in wire order. REGISTER
/// over the local MAX_AUTH_TOKEN_CACHE_SIZE is treated as USE_VALUE instead of
/// failing the session (Draft 22 §9.1.4).
fn Session::apply_peer_setup_auth_tokens(
  self : Session,
  tokens : Array[@protocol.AuthToken],
) -> Result[Unit, SessionError] {
  let limit = self.auth_token_cache.local_limit_bytes
  let seen : Array[(UInt64, Bytes)] = []
  let downgraded : Map[UInt64, (UInt64, Bytes)] = Map([])
  for token in tokens {
    match token {
      Register(token_alias, token_type, value) => {
        if self.auth_token_cache.inbound.contains(token_alias) {
          return Err(DuplicateAuthTokenAlias)
        }
        let size = 16UL + value.length().to_uint64()
        if auth_token_fits(
            limit,
            self.auth_token_cache.inbound_size_bytes,
            size,
          ) {
          ignore(downgraded.remove_and_get(token_alias))
          self.auth_token_cache.inbound[token_alias] = {
            token_type,
            value,
            expired: false,
          }
          self.auth_token_cache.inbound_size_bytes = self.auth_token_cache.inbound_size_bytes +
            size
        } else {
          downgraded[token_alias] = (token_type, value)
        }
        if auth_token_seen(seen, token_type, value) {
          return Err(MalformedAuthToken)
        }
        seen.push((token_type, value))
      }
      Delete(token_alias) =>
        match self.auth_token_cache.inbound.remove_and_get(token_alias) {
          Some(entry) => {
            let size = 16UL + entry.value.length().to_uint64()
            if self.auth_token_cache.inbound_size_bytes >= size {
              self.auth_token_cache.inbound_size_bytes = self.auth_token_cache.inbound_size_bytes -
                size
            } else {
              self.auth_token_cache.inbound_size_bytes = 0UL
            }
          }
          None =>
            match downgraded.remove_and_get(token_alias) {
              Some(_) => ()
              None => return Err(UnknownAuthTokenAlias)
            }
        }
      UseAlias(token_alias) =>
        match self.auth_token_cache.inbound.get(token_alias) {
          Some(entry) =>
            if entry.expired {
              return Err(ExpiredAuthToken)
            } else if auth_token_seen(seen, entry.token_type, entry.value) {
              return Err(MalformedAuthToken)
            } else {
              seen.push((entry.token_type, entry.value))
            }
          None =>
            match downgraded.get(token_alias) {
              Some((token_type, value)) =>
                if auth_token_seen(seen, token_type, value) {
                  return Err(MalformedAuthToken)
                } else {
                  seen.push((token_type, value))
                }
              None => return Err(UnknownAuthTokenAlias)
            }
        }
      UseValue(token_type, value) => {
        if auth_token_seen(seen, token_type, value) {
          return Err(MalformedAuthToken)
        }
        seen.push((token_type, value))
      }
      @protocol.AuthToken::.. =>
        return Err(Handshake(InvalidAuthTokenStructure))
    }
  }
  Ok(())
}

///|
/// Simulate the peer's processing of our local SETUP tokens against the peer's
/// MAX_AUTH_TOKEN_CACHE_SIZE and purge aliases that failed to register
/// (Draft 22 §9.1.4).
fn Session::purge_local_setup_auth_aliases(self : Session) -> Unit {
  let limit = self.peer_max_auth_token_cache_size
  let simulated : Map[UInt64, UInt64] = Map([])
  let mut peer_used = 0UL
  for token in self.auth_token_cache.local_setup_tokens {
    match token {
      Register(token_alias, _, value) => {
        let size = 16UL + value.length().to_uint64()
        if auth_token_fits(limit, peer_used, size) {
          simulated[token_alias] = size
          peer_used = peer_used + size
        } else {
          ignore(simulated.remove_and_get(token_alias))
        }
      }
      Delete(token_alias) =>
        match simulated.remove_and_get(token_alias) {
          Some(size) =>
            if peer_used >= size {
              peer_used = peer_used - size
            } else {
              peer_used = 0UL
            }
          None => ()
        }
      UseAlias(_) | UseValue(_, _) => ()
      @protocol.AuthToken::.. => ()
    }
  }
  let aliases : Array[UInt64] = []
  for (token_alias, _) in self.auth_token_cache.outbound {
    aliases.push(token_alias)
  }
  for token_alias in aliases {
    match self.auth_token_cache.outbound.get(token_alias) {
      Some(entry) =>
        if simulated.contains(token_alias) {
          entry.registered = true
          entry.acknowledged = true
          entry.pending_register_stream = None
          entry.pending_use_streams = []
          self.auth_token_cache.outbound[token_alias] = entry
        } else {
          ignore(self.auth_token_cache.outbound.remove_and_get(token_alias))
        }
      None => ()
    }
  }
  self.auth_token_cache.outbound_size_bytes = peer_used
}

///|
priv enum InboundAuthTokenError {
  Close(SessionError)
  Reject(UInt64)
}

///|
/// Resolve one message's Authorization Token parameters against the inbound
/// cache. Returns canonical resolved UseValue parameters; DELETE entries are
/// removed. Cache mutations complete even when a later request-level rejection
/// is returned (Draft 22 §8.9).
fn Session::resolve_inbound_auth_tokens(
  self : Session,
  parameters : Array[@protocol.MessageParameter],
) -> Result[Array[@protocol.MessageParameter], InboundAuthTokenError] {
  let result : Array[@protocol.MessageParameter] = []
  let seen : Array[(UInt64, Bytes)] = []
  let mut request_error : UInt64? = None
  for parameter in parameters {
    match parameter {
      AuthorizationToken(token) =>
        match token {
          Register(token_alias, token_type, value) => {
            if self.auth_token_cache.inbound.contains(token_alias) {
              return Err(Close(DuplicateAuthTokenAlias))
            }
            let size = 16UL + value.length().to_uint64()
            if !auth_token_fits(
                self.auth_token_cache.local_limit_bytes,
                self.auth_token_cache.inbound_size_bytes,
                size,
              ) {
              return Err(Close(AuthTokenCacheOverflow))
            }
            self.auth_token_cache.inbound[token_alias] = {
              token_type,
              value,
              expired: false,
            }
            self.auth_token_cache.inbound_size_bytes = self.auth_token_cache.inbound_size_bytes +
              size
            if auth_token_seen(seen, token_type, value) {
              match request_error {
                None =>
                  request_error = Some(
                    @protocol.request_error_malformed_auth_token,
                  )
                Some(_) => ()
              }
            } else {
              seen.push((token_type, value))
            }
            result.push(AuthorizationToken(UseValue(token_type, value)))
          }
          Delete(token_alias) =>
            match self.auth_token_cache.inbound.remove_and_get(token_alias) {
              Some(entry) => {
                let size = 16UL + entry.value.length().to_uint64()
                if self.auth_token_cache.inbound_size_bytes >= size {
                  self.auth_token_cache.inbound_size_bytes = self.auth_token_cache.inbound_size_bytes -
                    size
                } else {
                  self.auth_token_cache.inbound_size_bytes = 0UL
                }
              }
              None => return Err(Close(UnknownAuthTokenAlias))
            }
          UseAlias(token_alias) =>
            match self.auth_token_cache.inbound.get(token_alias) {
              Some(entry) =>
                if entry.expired {
                  match request_error {
                    None =>
                      request_error = Some(
                        @protocol.request_error_expired_auth_token,
                      )
                    Some(_) => ()
                  }
                } else if auth_token_seen(seen, entry.token_type, entry.value) {
                  match request_error {
                    None =>
                      request_error = Some(
                        @protocol.request_error_malformed_auth_token,
                      )
                    Some(_) => ()
                  }
                } else {
                  seen.push((entry.token_type, entry.value))
                  result.push(
                    AuthorizationToken(UseValue(entry.token_type, entry.value)),
                  )
                }
              None => return Err(Close(UnknownAuthTokenAlias))
            }
          UseValue(token_type, value) => {
            if auth_token_seen(seen, token_type, value) {
              match request_error {
                None =>
                  request_error = Some(
                    @protocol.request_error_malformed_auth_token,
                  )
                Some(_) => ()
              }
            } else {
              seen.push((token_type, value))
            }
            result.push(AuthorizationToken(UseValue(token_type, value)))
          }
          @protocol.AuthToken::.. => return Err(Close(MalformedAuthToken))
        }
      _ => result.push(parameter)
    }
  }
  match request_error {
    Some(code) => Err(Reject(code))
    None => Ok(result)
  }
}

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
