///|
/// Thin handle for one outgoing Object group. The session owns the group state
/// (Group ID, Object ID cursor, finish and abort flags) in
/// `ObjectGroupState`; the writer carries only the session and its token.
struct ObjectGroupWriter {
  session : Session
  mut token : ObjectStreamToken
}

///|
/// Matches the token reported by `StreamOpened` for this group; `rotate`
/// replaces it with the next group's token.
pub fn ObjectGroupWriter::token(self : ObjectGroupWriter) -> ObjectStreamToken {
  self.token
}

///|
/// The Group ID this writer currently targets.
pub fn ObjectGroupWriter::group_id(self : ObjectGroupWriter) -> UInt64 {
  match self.session.objects.group_states.get(self.token) {
    Some(state) => state.group_id
    None => 0UL
  }
}

///|
fn Session::new_object_group_writer(
  self : Session,
  subscription_stream : StreamId,
  group_id : UInt64,
  token : ObjectStreamToken,
  has_properties : Bool,
) -> ObjectGroupWriter {
  self.objects.group_states[token] = {
    subscription_stream,
    group_id,
    has_properties,
    next_object_id: 0UL,
    finished: false,
    aborted: false,
  }
  { session: self, token, }
}

///|
/// The returned actions contain the `OpenStream` request. Use `token()` to
/// match the `StreamOpened` event for this group. Wait for `StreamOpened`
/// before submitting Objects; earlier sends return `ObjectStreamNotReady`
/// without retaining payload. For a local publication, prefer
/// `open_next_object_group`, which allocates the Group ID from the session
/// cursor; an explicit Group ID is for callers that manage Group IDs
/// themselves.
#warnings("-unused_default_value")
/// @effects-api
fn Session::open_object_group(
  self : Session,
  subscription_stream : StreamId,
  group_id : UInt64,
  end_of_group~ : Bool = false,
  has_properties~ : Bool = false,
) -> Result[(ObjectGroupWriter, Array[SessionAction]), SessionError] {
  let (token, actions) = match
    self.open_group(subscription_stream, group_id, end_of_group, has_properties) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  Ok(
    (
      self.new_object_group_writer(
        subscription_stream, group_id, token, has_properties,
      ),
      actions,
    ),
  )
}

///|
/// Opens the next Object group for a local publication using the session's
/// Group ID cursor, which `publish_track` initializes. The writer's `rotate`
/// continues the same cursor. A failed open consumes the allocated Group ID.
#warnings("-unused_default_value")
/// @effects-api
fn Session::open_next_object_group(
  self : Session,
  subscription_stream : StreamId,
  end_of_group~ : Bool = false,
  has_properties~ : Bool = false,
) -> Result[(ObjectGroupWriter, Array[SessionAction]), SessionError] {
  match self.ensure_open() {
    Ok(_) => ()
    Err(error) => return Err(error)
  }
  let group_id = match
    self.allocate_group_id_for_subscription_stream(subscription_stream) {
    Ok(Some(value)) => value
    Ok(None) => return Err(UnexpectedMessage)
    Err(error) => return Err(error)
  }
  let (token, actions) = match
    self.open_group(subscription_stream, group_id, end_of_group, has_properties) {
    Ok(value) => value
    Err(error) => return Err(error)
  }
  Ok(
    (
      self.new_object_group_writer(
        subscription_stream, group_id, token, has_properties,
      ),
      actions,
    ),
  )
}

///|
/// The Object ID is allocated by the writer. Timed operations use the latest
/// `Clock` event; raw Sans-I/O sessions need a fresh monotonic `Clock` event
/// immediately before this operation.
/// @effects-api
fn ObjectGroupWriter::send(
  self : ObjectGroupWriter,
  payload : Bytes,
) -> Result[Array[SessionAction], SessionError] {
  let object_id = match self.session.objects.group_states.get(self.token) {
    Some(state) => state.next_object_id
    None => return Err(ObjectStreamNotReady)
  }
  self.send_frame({ object_id, status: Normal, properties: b"", payload, })
}

///|
/// `frame.object_id` must be the writer's next Object ID. Raw Sans-I/O sessions
/// need a fresh `Clock` before sending; `SessionDriver` supplies it.
/// @effects-api
fn ObjectGroupWriter::send_frame(
  self : ObjectGroupWriter,
  frame : @protocol.SubgroupFrame,
) -> Result[Array[SessionAction], SessionError] {
  let state = match self.session.objects.group_states.get(self.token) {
    Some(state) => state
    None => return Err(ObjectStreamNotReady)
  }
  if state.finished || state.aborted {
    return Err(UnexpectedMessage)
  }
  if frame.object_id != state.next_object_id {
    return Err(Track(ObjectIdNotIncreasing))
  }
  match self.session.send_object_for_token(self.token, frame) {
    Ok(actions) => {
      state.next_object_id = state.next_object_id + 1UL
      Ok(actions)
    }
    Err(error) => Err(error)
  }
}

///|
/// The returned actions contain the FIN and the next `OpenStream`. For a local
/// publication the next Group ID comes from the session cursor; other writers
/// continue with `group_id + 1`. The finish preconditions are checked before
/// the Group ID cursor is advanced, and a failure after the next group is
/// opened rolls back its pending stream, links, cursor advance, and notices,
/// leaving the writer usable on error.
/// @effects-api
fn ObjectGroupWriter::rotate(
  self : ObjectGroupWriter,
) -> Result[Array[SessionAction], SessionError] {
  let state = match self.session.objects.group_states.get(self.token) {
    Some(state) => state
    None => return Err(ObjectStreamNotReady)
  }
  let subscription_stream = state.subscription_stream
  let has_properties = state.has_properties
  let notice_start = self.session.notices.length()
  match self.session.check_finish_group(self.token) {
    Err(error) => return Err(error)
    Ok(_) => ()
  }
  let cursor_track = self.session.subscription_track(subscription_stream)
  let previous_cursor = match cursor_track {
    Some(track) => self.session.requests.group_id_cursor(track)
    None => None
  }
  let next_group_id = match
    self.session.allocate_group_id_for_subscription_stream(subscription_stream) {
    Ok(Some(value)) => value
    Ok(None) =>
      if state.group_id == 0xffffffffffffffffUL {
        return Err(GroupIdExhausted)
      } else {
        state.group_id + 1UL
      }
    Err(error) => return Err(error)
  }
  let (next_token, open_actions) = match
    self.session.open_group(
      subscription_stream, next_group_id, false, has_properties,
    ) {
    Ok(value) => value
    Err(error) => {
      self.session.restore_group_id_cursor(cursor_track, previous_cursor)
      self.session.rollback_notices(notice_start)
      return Err(error)
    }
  }
  let finish_actions = match self.session.finish_group_for_token(self.token) {
    Ok(value) => value
    Err(error) => {
      ignore(self.session.remove_pending_object_token(next_token))
      self.session.restore_group_id_cursor(cursor_track, previous_cursor)
      self.session.rollback_notices(notice_start)
      return Err(error)
    }
  }
  self.session.objects.group_states.remove(self.token)
  self.session.objects.group_states[next_token] = {
    subscription_stream,
    group_id: next_group_id,
    has_properties,
    next_object_id: 0UL,
    finished: false,
    aborted: false,
  }
  self.token = next_token
  Ok(finish_actions + open_actions)
}

///|
/// The Subgroup delivery timer starts at the latest `Clock` event; raw Sans-I/O
/// sessions need a fresh `Clock` immediately beforehand.
/// @effects-api
fn ObjectGroupWriter::finish(
  self : ObjectGroupWriter,
) -> Result[Array[SessionAction], SessionError] {
  let state = match self.session.objects.group_states.get(self.token) {
    Some(state) => state
    None => return Err(ObjectStreamNotReady)
  }
  if state.finished || state.aborted {
    return Err(UnexpectedMessage)
  }
  match self.session.finish_group_for_token(self.token) {
    Ok(actions) => {
      state.finished = true
      Ok(actions)
    }
    Err(error) => Err(error)
  }
}

///|
/// Aborts the group, including after FIN was requested while delivery is
/// pending. Repeated aborts and aborts after the stream has completed are
/// harmless.
/// @effects-api
fn ObjectGroupWriter::abort(
  self : ObjectGroupWriter,
  code : UInt64,
) -> Result[Array[SessionAction], SessionError] {
  let state = match self.session.objects.group_states.get(self.token) {
    Some(state) => state
    None => return Ok([])
  }
  if state.aborted {
    return Ok([])
  }
  match self.session.check_abort_group(self.token) {
    Err(error) => return Err(error)
    Ok(_) => ()
  }
  state.aborted = true
  self.session.abort_group(self.token, state.finished, code)
}

///|
fn Session::finish_pending_group(
  self : Session,
  token : ObjectStreamToken,
) -> Result[Array[SessionAction], SessionError] {
  match self.objects.pending(token) {
    Some(pending) => {
      match
        self.require_delivery_timeout_capability(
          pending.subscription_stream,
          @protocol.track_property_subgroup_delivery_timeout,
        ) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      match self.ensure_delivery_clock(pending.subscription_stream) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
      pending.finish_requested = true
      let now_ms = self.current_time()
      pending.finish_time_ms = Some(now_ms)
      self.deadlines.set(
        PendingObjectFinish(token),
        self.subgroup_deadline(pending.subscription_stream, now_ms),
      )
      Ok([])
    }
    None => Err(UnknownStream)
  }
}

///|
fn Session::cancel_pending_group(
  self : Session,
  token : ObjectStreamToken,
  code : UInt64,
) -> Result[Array[SessionAction], SessionError] {
  match self.objects.pending(token) {
    Some(pending) => {
      pending.cancelled_error_code = Some(code)
      self.deadlines.clear_key(PendingObjectFinish(token))
      self.objects.group_states.remove(token)
      Ok([])
    }
    None => Err(UnknownStream)
  }
}

///|
fn Session::abort_outgoing_object_stream(
  self : Session,
  stream : StreamId,
  code : UInt64,
) -> Result[Array[SessionAction], SessionError] {
  guard self.streams.outgoing(stream) is Some(outgoing) else {
    return Err(UnknownStream)
  }
  let subscription_stream = outgoing.subscription_stream
  self.close_outgoing_object_stream(stream)
  self.emit_notice(Stream(StreamSendFinishedNotice(stream, Reset)))
  let extra = self.finish_failed_subscription(subscription_stream)
  Ok(self.finish_actions([AbortSend(stream, code)] + extra))
}
