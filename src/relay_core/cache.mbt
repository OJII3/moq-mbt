///|
let cache_object_overhead_bytes : UInt64 = 64UL

///|
priv struct CachedObject {
  group_id : UInt64
  subgroup_id : UInt64?
  object_id : UInt64
  publisher_priority : Byte
  properties : Bytes
  payload : Bytes
  expires_at_ms : UInt64?
  datagram : Bool
}

///|
/// Draft 22 §12.1 condition 6: a duplicate Object is malformed only when its
/// Payload or immutable content differs. Mutable Object Properties may be
/// updated by a caching relay (§7.1), so only the nested Immutable Properties
/// blob is compared here.
fn CachedObject::same_immutable_content(
  self : CachedObject,
  other : CachedObject,
) -> Bool {
  if self.subgroup_id != other.subgroup_id ||
    self.publisher_priority != other.publisher_priority ||
    self.datagram != other.datagram ||
    self.payload != other.payload {
    return false
  }
  let left = match @protocol.immutable_properties(self.properties) {
    Ok(value) => value.unwrap_or(b"")
    Err(_) => self.properties
  }
  let right = match @protocol.immutable_properties(other.properties) {
    Ok(value) => value.unwrap_or(b"")
    Err(_) => other.properties
  }
  left == right
}

///|
priv enum CachePutOutcome {
  Stored
  Rejected
  Malformed
}

///|
priv struct TrackCache {
  objects : Map[String, CachedObject]
  order : Array[String]
  max_bytes : UInt64
  max_objects : UInt64
  mut bytes : UInt64
  mut tail : (UInt64, UInt64)?
  mut expiring_count : Int32
}

///|
fn TrackCache::with_limits(
  max_bytes : UInt64,
  max_objects : UInt64,
) -> TrackCache {
  {
    objects: {},
    order: [],
    max_bytes,
    max_objects,
    bytes: 0UL,
    tail: None,
    expiring_count: 0,
  }
}

///|
fn cached_object_bytes(object : CachedObject) -> UInt64 {
  cache_object_overhead_bytes +
  object.properties.length().to_uint64() +
  object.payload.length().to_uint64()
}

///|
fn TrackCache::clear(self : TrackCache) -> Unit {
  self.objects.clear()
  self.order.clear()
  self.bytes = 0UL
  self.tail = None
  self.expiring_count = 0
}

///|
/// Removes cached Objects whose cache duration has elapsed and returns the
/// number of bytes freed. The Largest Published Location is retained.
fn TrackCache::purge_expired(self : TrackCache, now_ms : UInt64) -> UInt64 {
  if self.expiring_count == 0 {
    return 0UL
  }
  let expired : Array[String] = []
  for (key, object) in self.objects {
    match object.expires_at_ms {
      Some(deadline) => if deadline <= now_ms { expired.push(key) }
      None => ()
    }
  }
  let mut freed = 0UL
  for key in expired {
    match self.objects.remove_and_get(key) {
      Some(object) => {
        let size = cached_object_bytes(object)
        freed = freed + size
        if object.expires_at_ms is Some(_) && self.expiring_count > 0 {
          self.expiring_count = self.expiring_count - 1
        }
        self.remove_order_key(key)
      }
      None => ()
    }
  }
  if freed >= self.bytes {
    self.bytes = 0UL
  } else {
    self.bytes = self.bytes - freed
  }
  freed
}

///|
fn TrackCache::remove_oldest(self : TrackCache) -> Unit {
  if self.order.is_empty() {
    return
  }
  let oldest = self.order.remove(0)
  match self.objects.remove_and_get(oldest) {
    Some(object) => {
      let size = cached_object_bytes(object)
      if size >= self.bytes {
        self.bytes = 0UL
      } else {
        self.bytes = self.bytes - size
      }
      if object.expires_at_ms is Some(_) && self.expiring_count > 0 {
        self.expiring_count = self.expiring_count - 1
      }
    }
    None => ()
  }
}

///|
fn TrackCache::remove_order_key(self : TrackCache, key : String) -> Unit {
  match self.order.search(key) {
    Some(index) => ignore(self.order.remove(index))
    None => ()
  }
}

///|
fn TrackCache::evict_over_limit(self : TrackCache) -> Unit {
  while (
          self.bytes > self.max_bytes ||
          self.order.length().to_uint64() > self.max_objects
        ) &&
        !self.order.is_empty() {
    self.remove_oldest()
  }
}

///|
fn TrackCache::advance_largest_published_location(
  self : TrackCache,
  group_id : UInt64,
  object_id : UInt64,
) -> Unit {
  self.tail = match self.tail {
    None => Some((group_id, object_id))
    Some((tail_group, tail_object)) =>
      if group_id > tail_group ||
        (group_id == tail_group && object_id > tail_object) {
        Some((group_id, object_id))
      } else {
        Some((tail_group, tail_object))
      }
  }
}

///|
fn TrackCache::put(self : TrackCache, object : CachedObject) -> Unit {
  let key = cache_object_key(object.group_id, object.object_id)
  let size = cached_object_bytes(object)
  let cacheable = self.max_objects > 0UL && size <= self.max_bytes
  let existing = self.objects.get(key)
  if cacheable {
    match existing {
      Some(old) => {
        let old_size = cached_object_bytes(old)
        if old_size >= self.bytes {
          self.bytes = 0UL
        } else {
          self.bytes = self.bytes - old_size
        }
        if old.expires_at_ms is Some(_) && self.expiring_count > 0 {
          self.expiring_count = self.expiring_count - 1
        }
        self.remove_order_key(key)
      }
      None => ()
    }
    if object.expires_at_ms is Some(_) {
      self.expiring_count = self.expiring_count + 1
    }
    self.order.push(key)
    self.objects[key] = object
    self.bytes = self.bytes + size
    self.evict_over_limit()
  } else {
    match existing {
      Some(old) => {
        let old_size = cached_object_bytes(old)
        if old_size >= self.bytes {
          self.bytes = 0UL
        } else {
          self.bytes = self.bytes - old_size
        }
        if old.expires_at_ms is Some(_) && self.expiring_count > 0 {
          self.expiring_count = self.expiring_count - 1
        }
        self.objects.remove(key)
        self.remove_order_key(key)
      }
      None => ()
    }
  }
  self.advance_largest_published_location(object.group_id, object.object_id)
}

///|
/// Replaces an already cached Object (for example after a duplicate Object
/// updates its mutable Object Properties) while keeping its cache position.
fn TrackCache::replace_cached_object(
  self : TrackCache,
  key : String,
  object : CachedObject,
) -> Unit {
  let existing = match self.objects.get(key) {
    Some(value) => value
    None => return
  }
  let old_size = cached_object_bytes(existing)
  let new_size = cached_object_bytes(object)
  if old_size >= self.bytes {
    self.bytes = 0UL
  } else {
    self.bytes = self.bytes - old_size
  }
  let cacheable = self.max_objects > 0UL && new_size <= self.max_bytes
  if cacheable {
    if existing.expires_at_ms is Some(_) && self.expiring_count > 0 {
      self.expiring_count = self.expiring_count - 1
    }
    if object.expires_at_ms is Some(_) {
      self.expiring_count = self.expiring_count + 1
    }
    self.objects[key] = object
    self.bytes = self.bytes + new_size
    self.evict_over_limit()
  } else {
    self.objects.remove(key)
    self.remove_order_key(key)
    if existing.expires_at_ms is Some(_) && self.expiring_count > 0 {
      self.expiring_count = self.expiring_count - 1
    }
  }
}

///|
fn sort_objects_for_fetch(
  objects : Array[CachedObject],
  descending : Bool,
) -> Unit {
  objects.sort_by(fn(a, b) {
    if a.group_id != b.group_id {
      if descending {
        if a.group_id > b.group_id {
          -1
        } else {
          1
        }
      } else if a.group_id < b.group_id {
        -1
      } else {
        1
      }
    } else if a.object_id < b.object_id {
      -1
    } else if a.object_id > b.object_id {
      1
    } else {
      0
    }
  })
}

///|
fn TrackCache::range_objects(
  self : TrackCache,
  start : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
  descending : Bool,
) -> Array[CachedObject] {
  let objects : Array[CachedObject] = []
  for (_, object) in self.objects {
    if @protocol.fetch_location_in_range(start, end, {
        group: object.group_id,
        object: object.object_id,
      }) {
      objects.push(object)
    }
  }
  sort_objects_for_fetch(objects, descending)
  objects
}

///|
fn TrackCache::oldest_location(self : TrackCache) -> (UInt64, UInt64)? {
  let mut result : (UInt64, UInt64)? = None
  for (_, object) in self.objects {
    result = match result {
      None => Some((object.group_id, object.object_id))
      Some((group_id, object_id)) =>
        if object.group_id < group_id ||
          (object.group_id == group_id && object.object_id < object_id) {
          Some((object.group_id, object.object_id))
        } else {
          Some((group_id, object_id))
        }
    }
  }
  result
}

///|
fn fetch_group_order_descending(
  parameters : Array[@protocol.MessageParameter],
) -> Bool {
  @protocol.fetch_group_order(parameters) == Descending
}

///|
fn rendezvous_timeout_ms(
  parameters : Array[@protocol.MessageParameter],
) -> UInt64? {
  for parameter in parameters {
    if parameter is RendezvousTimeout(value) {
      return Some(value)
    }
  }
  None
}

///|
fn fill_descending_from_parameters(
  parameters : Array[@protocol.MessageParameter],
  track_properties : Bytes,
) -> Bool {
  @protocol.fill_group_order(parameters, track_properties) == Descending
}

///|
/// Draft 22 §3.4/§9.20.15: parameters inside FILL_PARAMETERS override the
/// subscription parameters for the fill fetch stream. REQUEST_UPDATE's merged
/// parameters have FILL_PARAMETERS stripped, so read the inner GROUP_ORDER from
/// the raw update parameters and fall back to the merged parameters.
fn fill_descending_for_subscription_update(
  update_parameters : Array[@protocol.MessageParameter],
  merged_parameters : Array[@protocol.MessageParameter],
  track_properties : Bytes,
) -> Bool {
  @protocol.fill_group_order(
    update_parameters,
    track_properties,
    fallback=merged_parameters,
  ) ==
  Descending
}

///|
fn RelayCore::clear_track_cache(self : RelayCore, hub : HubTrack) -> Unit {
  let bytes = hub.cache.bytes
  hub.cache.clear()
  self.buffers.release(Cache, bytes)
}

///|
fn RelayCore::apply_cache_delta(
  self : RelayCore,
  before : UInt64,
  after : UInt64,
) -> Unit {
  if after >= before {
    self.buffers.add(Cache, after - before)
  } else {
    self.buffers.release(Cache, before - after)
  }
}

///|
fn RelayCore::propagate_largest_published_location(
  self : RelayCore,
  hub : HubTrack,
) -> Unit {
  let tail = match hub.largest_object {
    Some(value) => value
    None => return
  }
  for link_id in sorted_int64_keys(hub.links) {
    let link = match hub.links.get(link_id) {
      Some(value) => value
      None => continue
    }
    let conn = match self.connections.get(link.connection_id) {
      Some(value) => value
      None => continue
    }
    if conn.closing || self.port_failed(conn) {
      continue
    }
    let target_request_id = match link.kind {
      RegisteredSubscription =>
        match conn.registrations.get(link.id) {
          Some(reg) => Some(reg.request_id)
          None => None
        }
      OutgoingPublishSubscription(request_id) => Some(request_id)
    }
    match target_request_id {
      Some(request_id) =>
        match
          self
          .stamp(conn)
          .set_largest_published_location(request_id, tail.0, tail.1) {
          Ok(_) => ()
          Err(Driver(_)) => self.queue_cleanup(conn.id)
          Err(Session(error)) => self.record_session_error(conn.id, error)
        }
      None => ()
    }
  }
}

///|
fn RelayCore::purge_expired_cache(self : RelayCore, hub : HubTrack) -> Unit {
  let freed = hub.cache.purge_expired(self.now_ms)
  if freed > 0UL {
    self.buffers.release(Cache, freed)
  }
}

///|
fn RelayCore::purge_all_expired_caches(self : RelayCore) -> Unit {
  for key in sorted_string_keys(self.tracks) {
    guard self.tracks.get(key) is Some(hub) else { continue }
    self.purge_expired_cache(hub)
  }
}

///|
fn RelayCore::note_hub_largest_object(
  self : RelayCore,
  hub : HubTrack,
  group_id : UInt64,
  object_id : UInt64,
) -> Unit {
  let previous_group = match hub.largest_object {
    Some((group, _)) => Some(group)
    None => None
  }
  if hub.advance_largest_object(group_id, object_id) {
    self.propagate_largest_published_location(hub)
    match previous_group {
      Some(group) =>
        if group_id > group {
          self.clear_outstanding_new_groups(hub)
        }
      None => self.clear_outstanding_new_groups(hub)
    }
  }
}

///|
fn RelayCore::note_received_object_location(
  self : RelayCore,
  hub : HubTrack,
  group_id : UInt64,
  object_id : UInt64,
) -> Unit {
  hub.cache.advance_largest_published_location(group_id, object_id)
  self.note_hub_largest_object(hub, group_id, object_id)
}

///|
fn RelayCore::cache_put(
  self : RelayCore,
  hub : HubTrack,
  object : CachedObject,
  duration_ms : UInt64?,
) -> CachePutOutcome {
  let expires_at_ms = match duration_ms {
    Some(ms) => Some(@primitives.deadline_after(self.now_ms, ms))
    None => None
  }
  let object = { ..object, expires_at_ms, }
  let key = cache_object_key(object.group_id, object.object_id)
  match hub.cache.objects.get(key) {
    Some(existing) =>
      if !existing.same_immutable_content(object) {
        return Malformed
      } else {
        let expired = match existing.expires_at_ms {
          Some(deadline) => deadline <= self.now_ms
          None => false
        }
        if !expired {
          let before = hub.cache.bytes
          hub.cache.replace_cached_object(key, {
            ..existing,
            properties: object.properties,
          })
          let after = hub.cache.bytes
          self.apply_cache_delta(before, after)
          self.note_received_object_location(
            hub,
            object.group_id,
            object.object_id,
          )
          return Stored
        }
      }
    None => ()
  }
  self.purge_expired_cache(hub)
  match expires_at_ms {
    Some(deadline) if deadline <= self.now_ms => {
      self.note_received_object_location(hub, object.group_id, object.object_id)
      return Stored
    }
    _ => ()
  }
  let size = cached_object_bytes(object)
  let cacheable = hub.cache.max_objects > 0UL && size <= hub.cache.max_bytes
  if cacheable {
    if buffer_would_exceed(
        self.buffers.cache_bytes(),
        size,
        self.config.max_cache_bytes_total,
      ) ||
      buffer_would_exceed(
        self.retained_bytes(),
        size,
        self.config.max_buffered_bytes_total,
      ) {
      self.cache_rejected_objects = self.cache_rejected_objects + 1UL
      self.note_received_object_location(hub, object.group_id, object.object_id)
      return Rejected
    }
  }
  let before = hub.cache.bytes
  hub.cache.put(object)
  let after = hub.cache.bytes
  self.apply_cache_delta(before, after)
  self.note_received_object_location(hub, object.group_id, object.object_id)
  Stored
}
