///|
let cache_object_overhead_bytes : UInt64 = 64UL

///|
priv struct CachedObject {
  group_id : UInt64
  subgroup_id : UInt64
  object_id : UInt64
  publisher_priority : Byte
  properties : Bytes
  payload : Bytes
}

///|
priv struct TrackCache {
  objects : Map[String, CachedObject]
  order : Array[String]
  max_bytes : UInt64
  max_objects : UInt64
  mut bytes : UInt64
  mut tail : (UInt64, UInt64)?
}

///|
fn TrackCache::with_limits(
  max_bytes : UInt64,
  max_objects : UInt64,
) -> TrackCache {
  { objects: {}, order: [], max_bytes, max_objects, bytes: 0UL, tail: None, }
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
/// Advance the track's Largest Published Location, independently of whether
/// the Object is retained by the cache. Rejected or evicted Objects still
/// publish a location that SUBSCRIBE_OK, REQUEST_UPDATE, TRACK_STATUS, and
/// FETCH ranges must report.
fn TrackCache::advance_tail(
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
        self.remove_order_key(key)
      }
      None => ()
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
        self.objects.remove(key)
        self.remove_order_key(key)
      }
      None => ()
    }
  }
  self.advance_tail(object.group_id, object.object_id)
}

///|
fn location_in_fetch_range(
  group_id : UInt64,
  object_id : UInt64,
  start : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
) -> Bool {
  let after_start = group_id > start.group ||
    (group_id == start.group && object_id >= start.object)
  let before_end = group_id < end.group ||
    (group_id == end.group && (end.object == 0UL || object_id < end.object))
  after_start && before_end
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
    if location_in_fetch_range(object.group_id, object.object_id, start, end) {
      objects.push(object)
    }
  }
  sort_objects_for_fetch(objects, descending)
  objects
}

///|
/// The oldest (smallest) cached location, or None when the cache is empty.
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
  for parameter in parameters {
    if parameter.kind == 0x22UL {
      match parameter.value {
        Byte(2) => return true
        _ => return false
      }
    }
  }
  false
}

///|
fn rendezvous_timeout_ms(
  parameters : Array[@protocol.MessageParameter],
) -> UInt64? {
  for parameter in parameters {
    if parameter.kind == 0x04UL {
      match parameter.value {
        VarInt(value) => return Some(value)
        _ => return None
      }
    }
  }
  None
}

///|
fn fill_descending_from_parameters(
  parameters : Array[@protocol.MessageParameter],
) -> Bool {
  for parameter in parameters {
    if parameter.kind == 0x23UL {
      match parameter.value {
        FillParameters(inner) => return fetch_group_order_descending(inner)
        _ => ()
      }
    }
  }
  false
}

///|
/// Drop a track's retained cache and subtract its bytes from the relay's
/// aggregate cache budget.
fn RelayCore::clear_track_cache(self : RelayCore, hub : HubTrack) -> Unit {
  let bytes = hub.cache.bytes
  hub.cache.clear()
  if bytes >= self.cache_bytes {
    self.cache_bytes = 0UL
  } else {
    self.cache_bytes = self.cache_bytes - bytes
  }
}

///|
/// Insert one Object into a track cache while respecting the aggregate cache
/// budget. When the budget is exhausted the Object is not cached (it is still
/// forwarded to live links) and `cache_rejected_objects` is incremented. The
/// Largest Published Location still advances so responses and FETCH ranges do
/// not fall back to a stale location.
fn RelayCore::cache_put(
  self : RelayCore,
  hub : HubTrack,
  object : CachedObject,
) -> Unit {
  let key = cache_object_key(object.group_id, object.object_id)
  let size = cached_object_bytes(object)
  let existing = hub.cache.objects.get(key)
  let cacheable = hub.cache.max_objects > 0UL && size <= hub.cache.max_bytes
  if cacheable {
    // Replacing an existing cache entry only consumes the aggregate budget by
    // the growth over its old size; a smaller replacement frees budget.
    let increase = match existing {
      Some(old) => {
        let old_size = cached_object_bytes(old)
        if size > old_size {
          size - old_size
        } else {
          0UL
        }
      }
      None => size
    }
    if buffer_would_exceed(
        self.cache_bytes,
        increase,
        self.config.max_cache_bytes_total,
      ) {
      self.cache_rejected_objects = self.cache_rejected_objects + 1UL
      hub.cache.advance_tail(object.group_id, object.object_id)
      return
    }
  }
  let before = hub.cache.bytes
  hub.cache.put(object)
  let after = hub.cache.bytes
  if after >= before {
    self.cache_bytes = self.cache_bytes + (after - before)
  } else {
    let freed = before - after
    self.cache_bytes = if freed >= self.cache_bytes {
      0UL
    } else {
      self.cache_bytes - freed
    }
  }
}
