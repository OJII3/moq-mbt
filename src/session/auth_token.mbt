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
