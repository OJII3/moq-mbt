///|
/// Limits for one `TrackHistory`.
///
/// Count limits treat zero as unlimited. Byte limits treat zero as a capacity
/// of zero, so no object fits.
pub(all) struct TrackHistoryConfig {
  /// Maximum stored objects per track. Zero means unlimited. Default 1024.
  max_objects_per_track : Int32
  /// Maximum stored bytes per track, counting each object's properties and
  /// payload bytes. Zero means no object fits. Default 4 MiB.
  max_bytes_per_track : Int64
  /// Maximum number of tracks. Zero means unlimited. Default 64.
  max_tracks : Int32
  /// Maximum stored bytes across all tracks with the same size accounting as
  /// `max_bytes_per_track`. Zero means no object fits. Default 32 MiB.
  max_bytes_total : Int64
}

///|
/// Default `TrackHistoryConfig`: 1024 objects and 4 MiB per track, 64 tracks,
/// 32 MiB total.
pub fn TrackHistoryConfig::default() -> TrackHistoryConfig {
  {
    max_objects_per_track: 1024,
    max_bytes_per_track: 4L * 1024L * 1024L,
    max_tracks: 64,
    max_bytes_total: 32L * 1024L * 1024L,
  }
}

///|
/// Bounded in-memory object history keyed by track.
///
/// Objects are indexed by `(group_id, object_id)`; appending the same location
/// replaces the stored object. Appends that would exceed a configured limit
/// return false and leave the history unchanged.
struct TrackHistory {
  config : TrackHistoryConfig
  track_keys : Array[String]
  track_objects : Array[Array[@protocol.FetchObject]]
  track_bytes : Array[Int64]
  track_latest : Array[(UInt64, UInt64)]
  mut bytes : Int64
  mut object_total : Int32
}

///|
/// Create an empty history with `config`, or the default limits when omitted.
pub fn TrackHistory::new(
  config~ : TrackHistoryConfig = TrackHistoryConfig::default(),
) -> TrackHistory {
  {
    config,
    track_keys: [],
    track_objects: [],
    track_bytes: [],
    track_latest: [],
    bytes: 0L,
    object_total: 0,
  }
}

///|
fn history_track_key(track : @protocol.TrackName) -> String {
  let fields : Array[String] = []
  for field in track.namespace_fields {
    fields.push("\{field.length()}:\{@moq_core.hex_encode(field)}")
  }
  "\{track.namespace_fields.length()}[\{fields.join("/")}]|\{track.name.length()}:\{@moq_core.hex_encode(track.name)}"
}

///|
fn history_object_size(object : @protocol.FetchObject) -> Int64 {
  object.properties.length().to_int64() + object.payload.length().to_int64()
}

///|
fn history_objects_bytes(objects : Array[@protocol.FetchObject]) -> Int64 {
  let mut total = 0L
  for object in objects {
    total = total + history_object_size(object)
  }
  total
}

///|
fn history_location_greater(
  group_id : UInt64,
  object_id : UInt64,
  latest : (UInt64, UInt64)?,
) -> Bool {
  match latest {
    None => true
    Some((latest_group, latest_object)) =>
      group_id > latest_group ||
      (group_id == latest_group && object_id > latest_object)
  }
}

///|
/// The half-open range convention shared with `Session::fill_fetch_bounds`:
/// `start` is inclusive, and `end` excludes locations at or after it. An
/// `end.object` of zero ends after the whole `end.group`, matching the
/// protocol's end-of-group encoding.
fn history_location_in_range(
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
fn history_compare_u64(a : UInt64, b : UInt64) -> Int32 {
  if a < b {
    -1
  } else if a > b {
    1
  } else {
    0
  }
}

///|
fn history_compare_objects(
  a : @protocol.FetchObject,
  b : @protocol.FetchObject,
  descending : Bool,
) -> Int32 {
  if a.group_id != b.group_id {
    let comparison = history_compare_u64(a.group_id, b.group_id)
    if descending {
      0 - comparison
    } else {
      comparison
    }
  } else {
    history_compare_u64(a.object_id, b.object_id)
  }
}

///|
fn history_find_object(
  objects : Array[@protocol.FetchObject],
  group_id : UInt64,
  object_id : UInt64,
) -> Int32? {
  for index = 0; index < objects.length(); index = index + 1 {
    let object = objects[index]
    if object.group_id == group_id && object.object_id == object_id {
      return Some(index)
    }
  }
  None
}

///|
/// Store `object` under `track` at its `(group_id, object_id)` location.
///
/// Replacing an existing location counts only the size delta against the byte
/// limits. Returns false without changing the history when the object would
/// exceed the per-track object limit, either byte limit, or `max_tracks` for a
/// new track.
pub fn TrackHistory::append(
  self : TrackHistory,
  track : @protocol.TrackName,
  object : @protocol.FetchObject,
) -> Bool {
  let track_key = history_track_key(track)
  let size = history_object_size(object)
  let config = self.config
  if config.max_bytes_per_track <= 0L || config.max_bytes_total <= 0L {
    return false
  }
  match self.track_keys.search(track_key) {
    Some(track_index) => {
      let objects = self.track_objects[track_index]
      let existing = history_find_object(
        objects,
        object.group_id,
        object.object_id,
      )
      let old_size = match existing {
        Some(object_index) => history_object_size(objects[object_index])
        None => 0L
      }
      let delta = size - old_size
      let new_track_bytes = self.track_bytes[track_index] + delta
      let new_total_bytes = self.bytes + delta
      let new_count = objects.length() + (if existing is None { 1 } else { 0 })
      if config.max_objects_per_track > 0 &&
        new_count > config.max_objects_per_track.to_int() {
        return false
      }
      if new_track_bytes > config.max_bytes_per_track {
        return false
      }
      if new_total_bytes > config.max_bytes_total {
        return false
      }
      match existing {
        Some(object_index) => objects[object_index] = object
        None => {
          objects.push(object)
          self.object_total = self.object_total + 1
        }
      }
      self.track_bytes[track_index] = new_track_bytes
      self.bytes = new_total_bytes
      if history_location_greater(
          object.group_id,
          object.object_id,
          Some(self.track_latest[track_index]),
        ) {
        self.track_latest[track_index] = (object.group_id, object.object_id)
      }
      true
    }
    None => {
      if config.max_tracks > 0 &&
        self.track_keys.length() >= config.max_tracks.to_int() {
        return false
      }
      if size > config.max_bytes_per_track ||
        self.bytes + size > config.max_bytes_total {
        return false
      }
      self.track_keys.push(track_key)
      self.track_objects.push([object])
      self.track_bytes.push(size)
      self.track_latest.push((object.group_id, object.object_id))
      self.object_total = self.object_total + 1
      self.bytes = self.bytes + size
      true
    }
  }
}

///|
/// The largest stored `(group_id, object_id)` for `track`, or None when the
/// track is absent.
pub fn TrackHistory::latest(
  self : TrackHistory,
  track : @protocol.TrackName,
) -> (UInt64, UInt64)? {
  match self.track_keys.search(history_track_key(track)) {
    Some(track_index) => Some(self.track_latest[track_index])
    None => None
  }
}

///|
/// Whether `track` has at least one stored object.
pub fn TrackHistory::contains(
  self : TrackHistory,
  track : @protocol.TrackName,
) -> Bool {
  self.track_keys.search(history_track_key(track)) is Some(_)
}

///|
/// Remove every object stored for `track`.
pub fn TrackHistory::remove(
  self : TrackHistory,
  track : @protocol.TrackName,
) -> Unit {
  match self.track_keys.search(history_track_key(track)) {
    Some(track_index) => {
      let objects = self.track_objects.remove(track_index)
      ignore(self.track_keys.remove(track_index))
      ignore(self.track_bytes.remove(track_index))
      ignore(self.track_latest.remove(track_index))
      self.bytes = self.bytes - history_objects_bytes(objects)
      self.object_total = self.object_total - objects.length()
    }
    None => ()
  }
}

///|
/// Objects in the half-open range `[start, end)` using the same location
/// convention as `Session::fill_fetch_bounds`.
///
/// Ascending order is `(group, object)` ascending. Descending order reverses
/// group order while keeping object order ascending within each group.
pub fn TrackHistory::range(
  self : TrackHistory,
  track : @protocol.TrackName,
  start : @protocol.FetchLocation,
  end : @protocol.FetchLocation,
  descending~ : Bool = false,
) -> Array[@protocol.FetchObject] {
  let result : Array[@protocol.FetchObject] = []
  match self.track_keys.search(history_track_key(track)) {
    Some(track_index) =>
      for object in self.track_objects[track_index] {
        if history_location_in_range(
            object.group_id,
            object.object_id,
            start,
            end,
          ) {
          result.push(object)
        }
      }
    None => ()
  }
  result.sort_by(fn(a, b) { history_compare_objects(a, b, descending) })
  result
}

///|
/// Total number of stored objects across all tracks.
pub fn TrackHistory::object_count(self : TrackHistory) -> Int32 {
  self.object_total
}

///|
/// Total stored bytes across all tracks.
pub fn TrackHistory::total_bytes(self : TrackHistory) -> Int64 {
  self.bytes
}
