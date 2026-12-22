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
  mut tail : (UInt64, UInt64)?
}

///|
fn TrackCache::new() -> TrackCache {
  { objects: {}, tail: None, }
}

///|
fn TrackCache::put(self : TrackCache, object : CachedObject) -> Unit {
  self.objects[cache_object_key(object.group_id, object.object_id)] = object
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
