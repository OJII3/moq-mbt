///|
/// Request-stream GOAWAY state per `StreamId`: the received message (for
/// migration material) and whether this session already sent one on the
/// stream. Deadlines live in `DeadlineRegistry`.
priv struct RequestGoAwayState {
  messages : Map[StreamId, @protocol.GoAwayMessage]
  sent : Map[StreamId, Bool]
}

///|
fn RequestGoAwayState::new() -> RequestGoAwayState {
  { messages: {}, sent: {}, }
}

///|
fn RequestGoAwayState::clear(self : RequestGoAwayState) -> Unit {
  self.messages.clear()
  self.sent.clear()
}

///|
fn RequestGoAwayState::has_request_goaway(
  self : RequestGoAwayState,
  stream : StreamId,
) -> Bool {
  self.messages.get(stream) is Some(_)
}

///|
fn RequestGoAwayState::mark_request_goaway(
  self : RequestGoAwayState,
  stream : StreamId,
  message : @protocol.GoAwayMessage,
) -> Unit {
  self.messages[stream] = message
}

///|
fn RequestGoAwayState::request_goaway_message(
  self : RequestGoAwayState,
  stream : StreamId,
) -> @protocol.GoAwayMessage? {
  self.messages.get(stream)
}

///|
fn RequestGoAwayState::mark_sent_request_goaway(
  self : RequestGoAwayState,
  stream : StreamId,
) -> Unit {
  self.sent[stream] = true
}

///|
fn RequestGoAwayState::has_sent_request_goaway(
  self : RequestGoAwayState,
  stream : StreamId,
) -> Bool {
  self.sent.get(stream) is Some(_)
}

///|
fn RequestGoAwayState::clear_request_goaway(
  self : RequestGoAwayState,
  stream : StreamId,
) -> Unit {
  self.messages.remove(stream)
  self.sent.remove(stream)
}

///|
fn RequestGoAwayState::entries(
  self : RequestGoAwayState,
) -> Array[(StreamId, @protocol.GoAwayMessage)] {
  let items : Array[(StreamId, @protocol.GoAwayMessage)] = []
  for (stream, message) in self.messages {
    items.push((stream, message))
  }
  items
}
