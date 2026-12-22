///|
let cache_object_overhead_bytes : UInt64 = 64UL

///|
let default_cache_bytes_per_track : UInt64 = 64UL * 1024UL * 1024UL

///|
let default_cached_objects_per_track : UInt64 = 65536UL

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
fn TrackCache::new() -> TrackCache {
  TrackCache::with_limits(
    default_cache_bytes_per_track, default_cached_objects_per_track,
  )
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
  self.tail = match self.tail {
    None => Some((object.group_id, object.object_id))
    Some((group_id, object_id)) =>
      if object.group_id > group_id ||
        (object.group_id == group_id && object.object_id > object_id) {
        Some((object.group_id, object.object_id))
      } else {
        Some((group_id, object_id))
      }
  }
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
fn TrackCache::max_location(
  self : TrackCache,
  start : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
) -> (UInt64, UInt64)? {
  let mut result : (UInt64, UInt64)? = None
  for (_, object) in self.objects {
    if location_in_fetch_range(object.group_id, object.object_id, start, end) {
      result = match result {
        None => Some((object.group_id, object.object_id))
        Some((group_id, object_id)) =>
          if object.group_id > group_id ||
            (object.group_id == group_id && object.object_id > object_id) {
            Some((object.group_id, object.object_id))
          } else {
            Some((group_id, object_id))
          }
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
