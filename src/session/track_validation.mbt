///|
/// Sorted, non-overlapping inclusive ranges of IDs used to track received IDs
/// and communicated Prior Gap ranges.
priv struct GapIntervalSet {
  mut ranges : Array[(UInt64, UInt64)]
}

///|
fn GapIntervalSet::new() -> GapIntervalSet {
  { ranges: [], }
}

///|
fn GapIntervalSet::contains(self : GapIntervalSet, value : UInt64) -> Bool {
  for range in self.ranges {
    let (start, end) = range
    if value >= start && value <= end {
      return true
    }
  }
  false
}

///|
fn GapIntervalSet::overlaps(
  self : GapIntervalSet,
  start : UInt64,
  end : UInt64,
) -> Bool {
  if start > end {
    return false
  }
  for range in self.ranges {
    let (range_start, range_end) = range
    if range_start <= end && start <= range_end {
      return true
    }
  }
  false
}

///|
/// Result of inserting an inclusive range: `GapUnchanged` when the new range
/// is already contained in the set, otherwise the merged range plus the
/// existing ranges it replaced.
priv enum GapInsertOutcome {
  GapUnchanged
  GapInserted(UInt64, UInt64, Array[(UInt64, UInt64)])
}

///|
/// Inserts an inclusive range, merging overlapping and adjacent ranges.
fn GapIntervalSet::insert(
  self : GapIntervalSet,
  start : UInt64,
  end : UInt64,
) -> GapInsertOutcome {
  if start > end {
    return GapUnchanged
  }
  for range in self.ranges {
    let (range_start, range_end) = range
    if range_start <= start && end <= range_end {
      return GapUnchanged
    }
  }
  let mut merged_start = start
  let mut merged_end = end
  let result : Array[(UInt64, UInt64)] = []
  let removed : Array[(UInt64, UInt64)] = []
  let mut inserted = false
  for range in self.ranges {
    let (range_start, range_end) = range
    let before = range_end < merged_start && merged_start - range_end > 1UL
    let after = range_start > merged_end && range_start - merged_end > 1UL
    if before {
      result.push(range)
    } else if after {
      if !inserted {
        result.push((merged_start, merged_end))
        inserted = true
      }
      result.push(range)
    } else {
      removed.push(range)
      if range_start < merged_start {
        merged_start = range_start
      }
      if range_end > merged_end {
        merged_end = range_end
      }
    }
  }
  if !inserted {
    result.push((merged_start, merged_end))
  }
  self.ranges = result
  GapInserted(merged_start, merged_end, removed)
}

///|
fn GapIntervalSet::remove_range(
  self : GapIntervalSet,
  start : UInt64,
  end : UInt64,
) -> Bool {
  let result : Array[(UInt64, UInt64)] = []
  let mut removed = false
  for range in self.ranges {
    let (range_start, range_end) = range
    if range_start == start && range_end == end {
      removed = true
    } else {
      result.push(range)
    }
  }
  if removed {
    self.ranges = result
  }
  removed
}

///|
fn GapIntervalSet::is_empty(self : GapIntervalSet) -> Bool {
  self.ranges.is_empty()
}

///|
/// Identifies one charged validation entry so FIFO eviction can remove it from
/// its owning state and keep the entry count and buffer accounting exact.
#derive(Eq)
priv enum TrackValidationEntry {
  ValidationSeenObject(UInt64, UInt64)
  ValidationSubgroupPriority(UInt64, UInt64)
  ValidationSubgroupFinal(UInt64, UInt64)
  ValidationGroupFinal(UInt64)
  ValidationTrackFinal
  ValidationPriorGroupGap(UInt64)
  ValidationReceivedGroupRange(UInt64, UInt64)
  ValidationReceivedObjectRange(UInt64, UInt64, UInt64)
  ValidationCommunicatedGroupRange(UInt64, UInt64)
  ValidationCommunicatedObjectRange(UInt64, UInt64, UInt64)
}

///|
priv enum GapRangeKind {
  ReceivedGroupRangeKind
  ReceivedObjectRangeKind(UInt64)
  CommunicatedGroupRangeKind
  CommunicatedObjectRangeKind(UInt64)
}

///|
fn gap_range_entry(
  kind : GapRangeKind,
  start : UInt64,
  end : UInt64,
) -> TrackValidationEntry {
  match kind {
    ReceivedGroupRangeKind => ValidationReceivedGroupRange(start, end)
    ReceivedObjectRangeKind(group_id) =>
      ValidationReceivedObjectRange(group_id, start, end)
    CommunicatedGroupRangeKind => ValidationCommunicatedGroupRange(start, end)
    CommunicatedObjectRangeKind(group_id) =>
      ValidationCommunicatedObjectRange(group_id, start, end)
  }
}

///|
/// The immutable content of a received Object, used to detect duplicates that
/// differ (Draft 22 §12.1 condition 6) and delivery mode changes (condition 7).
priv struct SeenObject {
  payload_len : Int32
  payload_hash : (UInt64, UInt64)
  immutable_properties : Bytes
  subgroup_id : UInt64?
  publisher_priority : Byte
  status : @protocol.ObjectStatus
  delivery_mode : ObjectDeliveryMode
}

///|
/// Per-track malformed-track detection state (Draft 22 §10.7-§10.9, §12.1).
priv struct TrackValidationState {
  mut malformed : Bool
  subgroup_priorities : Map[UInt64, Map[UInt64, Byte]]
  subgroup_finals : Map[UInt64, Map[UInt64, UInt64]]
  group_finals : Map[UInt64, UInt64]
  mut track_final : (UInt64, UInt64)?
  seen_objects : Map[UInt64, Map[UInt64, SeenObject]]
  received_group_ids : GapIntervalSet
  received_object_ids : Map[UInt64, GapIntervalSet]
  prior_group_gap_by_group : Map[UInt64, UInt64]
  communicated_group_gaps : GapIntervalSet
  communicated_object_gaps : Map[UInt64, GapIntervalSet]
  /// Charged entries in insertion order with the session-global sequence
  /// number. This FIFO is the single owner of the per-track validation
  /// budget; the session derives its total from these queues.
  mut order : Array[(UInt64, TrackValidationEntry)]
}

///|
fn TrackValidationState::new() -> TrackValidationState {
  {
    malformed: false,
    subgroup_priorities: {},
    subgroup_finals: {},
    group_finals: {},
    track_final: None,
    seen_objects: {},
    received_group_ids: GapIntervalSet::new(),
    received_object_ids: {},
    prior_group_gap_by_group: {},
    communicated_group_gaps: GapIntervalSet::new(),
    communicated_object_gaps: {},
    order: [],
  }
}

///|
fn TrackValidationState::charge(
  self : TrackValidationState,
  seq : UInt64,
  entry : TrackValidationEntry,
) -> Unit {
  self.order.push((seq, entry))
}

///|
/// Removes a charged entry from the FIFO and its map. Returns true when the
/// FIFO contained the entry, which releases the buffer budget even if the map
/// entry was already gone.
fn TrackValidationState::remove_charged(
  self : TrackValidationState,
  entry : TrackValidationEntry,
) -> Bool {
  let kept : Array[(UInt64, TrackValidationEntry)] = []
  let mut removed = false
  for item in self.order {
    if !removed && item.1 == entry {
      removed = true
    } else {
      kept.push(item)
    }
  }
  if removed {
    self.order = kept
  }
  ignore(self.remove_entry(entry))
  removed
}

///|
/// Evicts the oldest charged entry of this track. Returns false when the FIFO
/// is empty.
fn TrackValidationState::evict_front(self : TrackValidationState) -> Bool {
  if self.order.is_empty() {
    return false
  }
  let (_, entry) = self.order.remove(0)
  ignore(self.remove_entry(entry))
  true
}

///|
fn TrackValidationState::entry_count(self : TrackValidationState) -> UInt64 {
  self.order.length().to_uint64()
}

///|
fn TrackValidationState::oldest_seq(self : TrackValidationState) -> UInt64? {
  match self.order.get(0) {
    Some(item) => Some(item.0)
    None => None
  }
}

///|
fn normal_object_status() -> @protocol.ObjectStatus {
  Normal
}

///|
fn object_delivery_mode_subgroup() -> ObjectDeliveryMode {
  Subgroup
}

///|
fn object_delivery_mode_datagram() -> ObjectDeliveryMode {
  Datagram
}

///|
fn new_u64_byte_map() -> Map[UInt64, Byte] {
  {}
}

///|
fn new_u64_u64_map() -> Map[UInt64, UInt64] {
  {}
}

///|
fn new_u64_seen_map() -> Map[UInt64, SeenObject] {
  {}
}

///|
/// Canonical session-local key for a Track Name, independent of field splits.
fn track_validation_key(track : @protocol.TrackName) -> String {
  let fields : Array[String] = []
  for field in track.namespace_fields {
    fields.push("\{field.length()}:\{@primitives.hex_encode(field)}")
  }
  "\{track.namespace_fields.length()}[\{fields.join("/")}]|\{track.name.length()}:\{@primitives.hex_encode(track.name)}"
}

///|
fn Session::track_validation_state(
  self : Session,
  track : @protocol.TrackName,
) -> TrackValidationState {
  let key = track_validation_key(track)
  match self.track_validations.get(key) {
    Some(state) => state
    None => {
      let state = TrackValidationState::new()
      self.track_validations[key] = state
      state
    }
  }
}

///|
fn Session::charge_track_validation_entry(
  self : Session,
  state : TrackValidationState,
  _key : String,
  entry : TrackValidationEntry,
) -> Unit {
  let seq = self.track_validation_next_seq
  self.track_validation_next_seq = seq + 1UL
  state.charge(seq, entry)
  self.buffer_counter.add_u64(session_retained_entry_cost)
  self.evict_track_validation_if_needed()
}

///|
fn Session::uncharge_track_validation_entry(
  self : Session,
  state : TrackValidationState,
  entry : TrackValidationEntry,
) -> Unit {
  if state.remove_charged(entry) {
    self.buffer_counter.subtract_u64(session_retained_entry_cost)
  }
}

///|
/// Total charged validation entries across tracks, derived from each track's
/// FIFO so there is no separate counter to keep in sync.
fn Session::track_validation_entries(self : Session) -> UInt64 {
  let mut total = 0UL
  for (_, state) in self.track_validations {
    total = total + state.entry_count()
  }
  total
}

///|
fn TrackValidationState::remove_entry(
  self : TrackValidationState,
  entry : TrackValidationEntry,
) -> Bool {
  match entry {
    ValidationSeenObject(group_id, object_id) =>
      match self.seen_objects.get(group_id) {
        Some(objects) =>
          if objects.contains(object_id) {
            objects.remove(object_id)
            if objects.is_empty() {
              self.seen_objects.remove(group_id)
            }
            true
          } else {
            false
          }
        None => false
      }
    ValidationSubgroupPriority(group_id, subgroup_id) =>
      match self.subgroup_priorities.get(group_id) {
        Some(priorities) =>
          if priorities.contains(subgroup_id) {
            priorities.remove(subgroup_id)
            if priorities.is_empty() {
              self.subgroup_priorities.remove(group_id)
            }
            true
          } else {
            false
          }
        None => false
      }
    ValidationSubgroupFinal(group_id, subgroup_id) =>
      match self.subgroup_finals.get(group_id) {
        Some(finals) =>
          if finals.contains(subgroup_id) {
            finals.remove(subgroup_id)
            if finals.is_empty() {
              self.subgroup_finals.remove(group_id)
            }
            true
          } else {
            false
          }
        None => false
      }
    ValidationGroupFinal(group_id) =>
      if self.group_finals.contains(group_id) {
        self.group_finals.remove(group_id)
        true
      } else {
        false
      }
    ValidationTrackFinal =>
      match self.track_final {
        Some(_) => {
          self.track_final = None
          true
        }
        None => false
      }
    ValidationPriorGroupGap(group_id) =>
      if self.prior_group_gap_by_group.contains(group_id) {
        self.prior_group_gap_by_group.remove(group_id)
        true
      } else {
        false
      }
    ValidationReceivedGroupRange(start, end) =>
      self.received_group_ids.remove_range(start, end)
    ValidationReceivedObjectRange(group_id, start, end) =>
      match self.received_object_ids.get(group_id) {
        Some(set) =>
          if set.remove_range(start, end) {
            if set.is_empty() {
              self.received_object_ids.remove(group_id)
            }
            true
          } else {
            false
          }
        None => false
      }
    ValidationCommunicatedGroupRange(start, end) =>
      self.communicated_group_gaps.remove_range(start, end)
    ValidationCommunicatedObjectRange(group_id, start, end) =>
      match self.communicated_object_gaps.get(group_id) {
        Some(set) =>
          if set.remove_range(start, end) {
            if set.is_empty() {
              self.communicated_object_gaps.remove(group_id)
            }
            true
          } else {
            false
          }
        None => false
      }
  }
}

///|
fn Session::record_gap_range(
  self : Session,
  state : TrackValidationState,
  key : String,
  set : GapIntervalSet,
  start : UInt64,
  end : UInt64,
  kind : GapRangeKind,
) -> Unit {
  match set.insert(start, end) {
    GapUnchanged => ()
    GapInserted(new_start, new_end, removed) => {
      for range in removed {
        let (removed_start, removed_end) = range
        self.uncharge_track_validation_entry(
          state,
          gap_range_entry(kind, removed_start, removed_end),
        )
      }
      self.charge_track_validation_entry(
        state,
        key,
        gap_range_entry(kind, new_start, new_end),
      )
    }
  }
}

///|
fn Session::evict_track_validation_if_needed(self : Session) -> Unit {
  let limit = self.config.max_track_validation_entries
  if limit == 0UL {
    return
  }
  while self.track_validation_entries() > limit {
    let mut oldest_key : String? = None
    let mut oldest_seq = 0UL
    for (key, state) in self.track_validations {
      match state.oldest_seq() {
        Some(seq) =>
          match oldest_key {
            None => {
              oldest_key = Some(key)
              oldest_seq = seq
            }
            Some(_) =>
              if seq < oldest_seq {
                oldest_key = Some(key)
                oldest_seq = seq
              }
          }
        None => ()
      }
    }
    match oldest_key {
      Some(key) =>
        match self.track_validations.get(key) {
          Some(state) =>
            if state.evict_front() {
              self.buffer_counter.subtract_u64(session_retained_entry_cost)
            } else {
              return
            }
          None => return
        }
      None => return
    }
  }
}

///|
fn Session::track_validation_in_use(
  self : Session,
  track : @protocol.TrackName,
) -> Bool {
  for (_, request) in self.requests.track_requests.requests {
    if request.kind == Subscribing &&
      request.track == track &&
      !request.core.lifetime.cancelled &&
      !request.is_fully_terminal() {
      return true
    }
  }
  for (_, fetch) in self.requests.fetch.fetches {
    if fetch.track == track &&
      fetch.locally_initiated &&
      !fetch.core.lifetime.cancelled &&
      !fetch.core.state.is_terminal() {
      return true
    }
  }
  false
}

///|
/// Drops per-track validation state once no active object-receiving subscription
/// or locally initiated fetch references the track. Local Publishing requests and
/// peer-initiated fetches do not keep the state alive. A later request starts a
/// fresh detection window.
fn Session::prune_track_validation(
  self : Session,
  track : @protocol.TrackName,
) -> Unit {
  if self.track_validation_in_use(track) {
    return
  }
  let key = track_validation_key(track)
  match self.track_validations.get(key) {
    Some(state) => {
      self.track_validations.remove(key)
      let entries = state.entry_count()
      if entries > 0UL {
        self.buffer_counter.subtract_u64(entries * session_retained_entry_cost)
      }
    }
    None => ()
  }
}

///|
fn payload_fingerprint(payload : Bytes) -> (UInt64, UInt64) {
  let mut h1 = 0xcbf29ce484222325UL
  let mut h2 = 0x9e3779b97f4a7c15UL
  for index in 0..<payload.length() {
    let value = payload[index].to_uint64()
    h1 = (h1 ^ value) * 0x100000001b3UL
    h2 = (h2 ^ (value + 0x9e3779b97f4a7c15UL)) * 0x9e3779b97f4a7c15UL
  }
  (h1, h2)
}

///|
fn malformed_reason_for_object_property_cause(
  cause : @protocol.CodecError,
) -> MalformedTrackReason {
  match cause {
    NestedImmutableProperties | DuplicateImmutableProperties =>
      InvalidImmutableProperties
    MalformedPriorGroupIdGap => InvalidPriorGroupIdGap
    MalformedPriorObjectIdGap => InvalidPriorObjectIdGap
    _ => InvalidObjectProperties
  }
}

///|
fn malformed_reason_for_track_property_cause(
  cause : @protocol.CodecError,
) -> MalformedTrackReason {
  match cause {
    NestedImmutableProperties | DuplicateImmutableProperties =>
      InvalidImmutableProperties
    MalformedPriorGroupIdGap => InvalidPriorGroupIdGap
    MalformedPriorObjectIdGap => InvalidPriorObjectIdGap
    _ => InvalidTrackProperties
  }
}

///|
/// Result of validating one received Object against the malformed-track
/// conditions.
priv enum ObjectValidation {
  Valid
  Malformed(MalformedTrackReason)
  AlreadyMalformed
}

///|
/// Validates one received Object against Draft 22 §10.7-§10.9 and §12.1 before
/// it is delivered, recording its state when valid.
fn Session::validate_received_object(
  self : Session,
  track : @protocol.TrackName,
  group_id : UInt64,
  object_id : UInt64,
  subgroup_id : UInt64?,
  publisher_priority : Byte,
  status : @protocol.ObjectStatus,
  properties : Bytes,
  payload : Bytes,
  delivery_mode : ObjectDeliveryMode,
) -> ObjectValidation {
  let key = track_validation_key(track)
  let state = self.track_validation_state(track)
  if state.malformed {
    return AlreadyMalformed
  }
  let immutable = match @protocol.immutable_properties(properties) {
    Err(error) =>
      return Malformed(
        malformed_reason_for_object_property_cause(error.cause()),
      )
    Ok(value) => value.unwrap_or(b"")
  }
  let group_gap = match @protocol.prior_group_id_gap(properties) {
    Err(error) =>
      return Malformed(
        malformed_reason_for_object_property_cause(error.cause()),
      )
    Ok(value) => value
  }
  let object_gap = match @protocol.prior_object_id_gap(properties) {
    Err(error) =>
      return Malformed(
        malformed_reason_for_object_property_cause(error.cause()),
      )
    Ok(value) => value
  }
  if state.communicated_group_gaps.contains(group_id) {
    return Malformed(InvalidPriorGroupIdGap)
  }
  match group_gap {
    Some(gap) => {
      if gap > group_id {
        return Malformed(InvalidPriorGroupIdGap)
      }
      match state.prior_group_gap_by_group.get(group_id) {
        Some(existing) =>
          if existing != gap {
            return Malformed(InvalidPriorGroupIdGap)
          }
        None => ()
      }
      if gap > 0UL &&
        state.received_group_ids.overlaps(group_id - gap, group_id - 1UL) {
        return Malformed(InvalidPriorGroupIdGap)
      }
    }
    None => ()
  }
  match state.communicated_object_gaps.get(group_id) {
    Some(set) =>
      if set.contains(object_id) {
        return Malformed(InvalidPriorObjectIdGap)
      }
    None => ()
  }
  match object_gap {
    Some(gap) => {
      if gap > object_id {
        return Malformed(InvalidPriorObjectIdGap)
      }
      if gap > 0UL {
        match state.received_object_ids.get(group_id) {
          Some(set) =>
            if set.overlaps(object_id - gap, object_id - 1UL) {
              return Malformed(InvalidPriorObjectIdGap)
            }
          None => ()
        }
      }
    }
    None => ()
  }
  match subgroup_id {
    Some(subgroup) => {
      match state.subgroup_priorities.get(group_id) {
        Some(priorities) =>
          match priorities.get(subgroup) {
            Some(existing) =>
              if existing != publisher_priority {
                return Malformed(SubgroupPriorityMismatch(group_id, subgroup))
              }
            None => ()
          }
        None => ()
      }
      match state.subgroup_finals.get(group_id) {
        Some(finals) =>
          match finals.get(subgroup) {
            Some(final_id) =>
              if object_id > final_id {
                return Malformed(
                  ObjectIdPastSubgroupFinal(group_id, subgroup, object_id),
                )
              }
            None => ()
          }
        None => ()
      }
    }
    None => ()
  }
  match state.group_finals.get(group_id) {
    Some(final_id) =>
      if object_id > final_id {
        return Malformed(ObjectIdPastGroupFinal(group_id, object_id))
      }
    None => ()
  }
  match state.track_final {
    Some((final_group, final_object)) =>
      if group_id > final_group ||
        (group_id == final_group && object_id > final_object) {
        return Malformed(ObjectIdPastTrackFinal(group_id, object_id))
      }
    None => ()
  }
  let hash = payload_fingerprint(payload)
  let existing = match state.seen_objects.get(group_id) {
    Some(objects) => objects.get(object_id)
    None => None
  }
  match existing {
    Some(seen) => {
      if seen.delivery_mode != delivery_mode {
        return Malformed(
          DeliveryModeChanged(
            group_id,
            object_id,
            seen.delivery_mode,
            delivery_mode,
          ),
        )
      }
      if seen.subgroup_id != subgroup_id ||
        seen.publisher_priority != publisher_priority {
        return Malformed(DuplicateObjectDiffers(group_id, object_id))
      }
      if seen.payload_len != payload.length() ||
        seen.payload_hash != hash ||
        seen.immutable_properties != immutable ||
        seen.status != status {
        return Malformed(DuplicateObjectDiffers(group_id, object_id))
      }
    }
    None => ()
  }
  match group_gap {
    Some(gap) => {
      if state.prior_group_gap_by_group.get(group_id) is None {
        state.prior_group_gap_by_group[group_id] = gap
        self.charge_track_validation_entry(
          state,
          key,
          ValidationPriorGroupGap(group_id),
        )
      }
      if gap > 0UL {
        self.record_gap_range(
          state,
          key,
          state.communicated_group_gaps,
          group_id - gap,
          group_id - 1UL,
          CommunicatedGroupRangeKind,
        )
      }
    }
    None => ()
  }
  match object_gap {
    Some(gap) =>
      if gap > 0UL {
        let set = state.communicated_object_gaps.get_or_init(group_id, fn() {
          GapIntervalSet::new()
        })
        self.record_gap_range(
          state,
          key,
          set,
          object_id - gap,
          object_id - 1UL,
          CommunicatedObjectRangeKind(group_id),
        )
      }
    None => ()
  }
  self.record_gap_range(
    state,
    key,
    state.received_group_ids,
    group_id,
    group_id,
    ReceivedGroupRangeKind,
  )
  let received = state.received_object_ids.get_or_init(group_id, fn() {
    GapIntervalSet::new()
  })
  self.record_gap_range(
    state,
    key,
    received,
    object_id,
    object_id,
    ReceivedObjectRangeKind(group_id),
  )
  match subgroup_id {
    Some(subgroup) => {
      let priorities = state.subgroup_priorities.get_or_init(group_id, fn() {
        new_u64_byte_map()
      })
      if priorities.get(subgroup) is None {
        priorities[subgroup] = publisher_priority
        self.charge_track_validation_entry(
          state,
          key,
          ValidationSubgroupPriority(group_id, subgroup),
        )
      }
    }
    None => ()
  }
  match status {
    EndOfGroup =>
      if state.group_finals.get(group_id) is None {
        state.group_finals[group_id] = object_id
        self.charge_track_validation_entry(
          state,
          key,
          ValidationGroupFinal(group_id),
        )
      }
    EndOfTrack =>
      match state.track_final {
        None => {
          state.track_final = Some((group_id, object_id))
          self.charge_track_validation_entry(state, key, ValidationTrackFinal)
        }
        Some((final_group, final_object)) =>
          if group_id > final_group ||
            (group_id == final_group && object_id > final_object) {
            state.track_final = Some((group_id, object_id))
          }
      }
    _ => ()
  }
  match existing {
    None => {
      let objects = state.seen_objects.get_or_init(group_id, fn() {
        new_u64_seen_map()
      })
      objects[object_id] = {
        payload_len: payload.length(),
        payload_hash: hash,
        immutable_properties: immutable,
        subgroup_id,
        publisher_priority,
        status,
        delivery_mode,
      }
      self.charge_track_validation_entry(
        state,
        key,
        ValidationSeenObject(group_id, object_id),
      )
    }
    Some(_) => ()
  }
  Valid
}

///|
/// Records the last Object of a FIN-terminated Subgroup stream and reports a
/// condition 3 mismatch when a different final was already recorded.
fn Session::record_subgroup_final(
  self : Session,
  track : @protocol.TrackName,
  group_id : UInt64,
  subgroup_id : UInt64,
  last_object_id : UInt64,
) -> MalformedTrackReason? {
  let key = track_validation_key(track)
  let state = self.track_validation_state(track)
  let finals = state.subgroup_finals.get_or_init(group_id, fn() {
    new_u64_u64_map()
  })
  match finals.get(subgroup_id) {
    Some(existing) =>
      if existing != last_object_id {
        Some(
          SubgroupFinalMismatch(group_id, subgroup_id, existing, last_object_id),
        )
      } else {
        None
      }
    None => {
      finals[subgroup_id] = last_object_id
      self.charge_track_validation_entry(
        state,
        key,
        ValidationSubgroupFinal(group_id, subgroup_id),
      )
      None
    }
  }
}

///|
fn Session::record_group_final(
  self : Session,
  track : @protocol.TrackName,
  group_id : UInt64,
  last_object_id : UInt64,
) -> Unit {
  let key = track_validation_key(track)
  let state = self.track_validation_state(track)
  if state.group_finals.get(group_id) is None {
    state.group_finals[group_id] = last_object_id
    self.charge_track_validation_entry(
      state,
      key,
      ValidationGroupFinal(group_id),
    )
  }
}

///|
/// Records the last Object of a completed FETCH whose response indicated End of
/// Track (Draft 22 §12.1 condition 5).

///|
fn request_default_priority(request : ClientRequest) -> Byte {
  match @protocol.default_publisher_priority(request.properties) {
    Ok(value) => value
    Err(_) => @protocol.default_priority
  }
}

///|
/// Emits an ObjectReceivedNotice for the valid frames decoded so far, if the
/// request can still receive Object data.
fn Session::emit_object_frames_notice(
  self : Session,
  request_id : RequestId,
  stream : StreamId,
  request : ClientRequest,
  header : @protocol.SubgroupHeader,
  frames : Array[@protocol.SubgroupFrame]?,
) -> Unit {
  match frames {
    Some(values) if !values.is_empty() && request.can_receive_object_data() =>
      self.emit_notice(
        Object(
          ObjectReceivedNotice(
            request_id,
            stream,
            request.track,
            header,
            values,
          ),
        ),
      )
    _ => ()
  }
}

///|
/// Returns malformed-track actions for an Object Properties decode failure on a
/// subscription request, or None when the error is not an Object Properties
/// failure or has no owning subscription.
fn Session::object_properties_decode_malformed(
  self : Session,
  request_id : RequestId,
  error : @protocol.DecodeError,
  stream : StreamId,
  request : ClientRequest,
  header : @protocol.SubgroupHeader,
  frames : Array[@protocol.SubgroupFrame]?,
) -> Array[SessionAction]? {
  if error.field != ObjectPropertiesField {
    return None
  }
  if request.kind != Subscribing || request.core.lifetime.cancelled {
    return None
  }
  self.emit_object_frames_notice(request_id, stream, request, header, frames)
  let reason = malformed_reason_for_object_property_cause(error.cause())
  Some(
    self.handle_malformed_track(request.track, reason, Some(request_id), false),
  )
}

///|
fn Session::object_stream_decode_error(
  self : Session,
  request_id : RequestId,
  error : @protocol.DecodeError,
  stream : StreamId,
  header : @protocol.SubgroupHeader,
  frames : Array[@protocol.SubgroupFrame]?,
) -> Result[Array[SessionAction], SessionError] {
  match self.requests.track_request(request_id) {
    Some(request) =>
      match
        self.object_properties_decode_malformed(
          request_id, error, stream, request, header, frames,
        ) {
        Some(actions) => Ok(actions)
        None => Err(Decode(error))
      }
    None => Err(Decode(error))
  }
}

///|
fn Session::track_properties_decode_malformed(
  self : Session,
  track : @protocol.TrackName,
  error : @protocol.DecodeError,
  notice_request : RequestId?,
  notice_is_fetch : Bool,
) -> Array[SessionAction]? {
  if error.field != ObjectPropertiesField {
    return None
  }
  match error.cause() {
    InvalidTrackPropertyValue => return None
    _ => ()
  }
  let reason = malformed_reason_for_track_property_cause(error.cause())
  Some(
    self.handle_malformed_track(track, reason, notice_request, notice_is_fetch),
  )
}

///|
fn Session::fetch_object_properties_decode_malformed(
  self : Session,
  fetch : ClientFetch,
  error : @protocol.DecodeError,
) -> Array[SessionAction]? {
  if error.field != ObjectPropertiesField {
    return None
  }
  let reason = malformed_reason_for_object_property_cause(error.cause())
  Some(
    self.handle_malformed_track(
      fetch.track,
      reason,
      Some(fetch.request_id),
      true,
    ),
  )
}

///|
fn Session::record_fetch_track_final(
  self : Session,
  track : @protocol.TrackName,
  group_id : UInt64,
  object_id : UInt64,
) -> Unit {
  let key = track_validation_key(track)
  let state = self.track_validation_state(track)
  match state.track_final {
    None => {
      state.track_final = Some((group_id, object_id))
      self.charge_track_validation_entry(state, key, ValidationTrackFinal)
    }
    Some((final_group, final_object)) =>
      if group_id > final_group ||
        (group_id == final_group && object_id > final_object) {
        state.track_final = Some((group_id, object_id))
      }
  }
}
