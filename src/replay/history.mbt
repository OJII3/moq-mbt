///|
/// Count and byte limits treat zero as a capacity of zero: a zero count limit
/// stores no objects or tracks, and a zero byte limit stores no bytes.
pub(all) struct TrackHistoryConfig {
  /// Maximum stored objects per track. Zero stores no objects.
  max_objects_per_track : UInt64
  /// Maximum stored bytes per track, counting each object's properties and
  /// payload bytes. Zero stores no bytes.
  max_bytes_per_track : UInt64
  /// Maximum number of tracks. Zero stores no tracks.
  max_tracks : UInt64
  /// Maximum stored bytes across all tracks with the same size accounting as
  /// `max_bytes_per_track`. Zero stores no bytes.
  max_bytes_total : UInt64
}

///|
#warnings("-missing_doc")
pub fn TrackHistoryConfig::default() -> TrackHistoryConfig {
  {
    max_objects_per_track: 1024UL,
    max_bytes_per_track: 4UL * 1024UL * 1024UL,
    max_tracks: 64UL,
    max_bytes_total: 32UL * 1024UL * 1024UL,
  }
}

///|
priv struct TrackEntry {
  objects : Map[String, @protocol.FetchObject]
  mut bytes : UInt64
  mut latest : (UInt64, UInt64)
}

///|
struct TrackHistory {
  config : TrackHistoryConfig
  tracks : Map[String, TrackEntry]
  mut bytes : UInt64
  mut object_total : Int32
}

///|
#warnings("-missing_doc")
pub fn TrackHistory::new(
  config~ : TrackHistoryConfig = TrackHistoryConfig::default(),
) -> TrackHistory {
  { config, tracks: {}, bytes: 0UL, object_total: 0, }
}

///|
fn history_track_key(track : @protocol.TrackName) -> String {
  @primitives.track_name_key(track.namespace_fields, track.name)
}

///|
fn history_object_key(group_id : UInt64, object_id : UInt64) -> String {
  @primitives.object_location_key(group_id, object_id)
}

///|
fn history_object_size(object : @protocol.FetchObject) -> UInt64 {
  object.properties.length().to_uint64() + object.payload.length().to_uint64()
}

///|
fn history_location_greater(
  group_id : UInt64,
  object_id : UInt64,
  latest : (UInt64, UInt64),
) -> Bool {
  let (latest_group, latest_object) = latest
  group_id > latest_group ||
  (group_id == latest_group && object_id > latest_object)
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
/// Replacing an existing location counts only the size delta against the byte
/// limits. Returns false without changing the history when the object would
/// exceed the per-track object limit, either byte limit, or `max_tracks` for a
/// new track. Zero limits allow no objects or tracks.
pub fn TrackHistory::append(
  self : TrackHistory,
  track : @protocol.TrackName,
  object : @protocol.FetchObject,
) -> Bool {
  let track_key = history_track_key(track)
  let object_key = history_object_key(object.group_id, object.object_id)
  let size = history_object_size(object)
  let config = self.config
  if config.max_bytes_per_track == 0UL || config.max_bytes_total == 0UL {
    return false
  }
  match self.tracks.get(track_key) {
    Some(entry) => {
      let existing = entry.objects.get(object_key)
      let old_size = match existing {
        Some(old) => history_object_size(old)
        None => 0UL
      }
      let new_track_bytes = match existing {
        Some(_) => entry.bytes - old_size + size
        None => entry.bytes + size
      }
      let new_total_bytes = match existing {
        Some(_) => self.bytes - old_size + size
        None => self.bytes + size
      }
      let new_count = entry.objects.length() +
        (if existing is None { 1 } else { 0 })
      if config.max_objects_per_track == 0UL ||
        new_count.to_uint64() > config.max_objects_per_track {
        return false
      }
      if new_track_bytes > config.max_bytes_per_track ||
        new_total_bytes > config.max_bytes_total {
        return false
      }
      entry.objects[object_key] = object
      if existing is None {
        self.object_total = self.object_total + 1
      }
      entry.bytes = new_track_bytes
      self.bytes = new_total_bytes
      if history_location_greater(
          object.group_id,
          object.object_id,
          entry.latest,
        ) {
        entry.latest = (object.group_id, object.object_id)
      }
      true
    }
    None => {
      if config.max_tracks == 0UL ||
        self.tracks.length().to_uint64() >= config.max_tracks {
        return false
      }
      if config.max_objects_per_track == 0UL {
        return false
      }
      if size > config.max_bytes_per_track ||
        self.bytes + size > config.max_bytes_total {
        return false
      }
      let objects : Map[String, @protocol.FetchObject] = Map([])
      objects[object_key] = object
      self.tracks[track_key] = {
        objects,
        bytes: size,
        latest: (object.group_id, object.object_id),
      }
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
  match self.tracks.get(history_track_key(track)) {
    Some(entry) => Some(entry.latest)
    None => None
  }
}

///|
#warnings("-missing_doc")
pub fn TrackHistory::contains(
  self : TrackHistory,
  track : @protocol.TrackName,
) -> Bool {
  self.tracks.contains(history_track_key(track))
}

///|
#warnings("-missing_doc")
pub fn TrackHistory::remove(
  self : TrackHistory,
  track : @protocol.TrackName,
) -> Unit {
  match self.tracks.remove_and_get(history_track_key(track)) {
    Some(entry) => {
      self.bytes = self.bytes - entry.bytes
      self.object_total = self.object_total - entry.objects.length()
    }
    None => ()
  }
}

///|
/// Objects in the half-open range `[start, end)`: `start` is inclusive and
/// `end` excludes locations at or after it. An `end.object` of zero ends after
/// the whole `end.group`, matching the protocol's end-of-group encoding.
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
  match self.tracks.get(history_track_key(track)) {
    Some(entry) => {
      let keys : Array[String] = []
      for (key, _) in entry.objects {
        keys.push(key)
      }
      keys.sort_by(fn(a, b) { a.compare(b) })
      for key in keys {
        guard entry.objects.get(key) is Some(object) else { continue }
        if @protocol.fetch_location_in_range(start, end, {
            group: object.group_id,
            object: object.object_id,
          }) {
          result.push(object)
        }
      }
    }
    None => ()
  }
  result.sort_by(fn(a, b) { history_compare_objects(a, b, descending) })
  result
}

///|
#warnings("-missing_doc")
pub fn TrackHistory::object_count(self : TrackHistory) -> Int32 {
  self.object_total
}

///|
#warnings("-missing_doc")
pub fn TrackHistory::total_bytes(self : TrackHistory) -> UInt64 {
  self.bytes
}
