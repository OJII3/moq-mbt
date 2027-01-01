///|
fn Session::release_inbound_buffer(self : Session, stream : StreamId) -> Unit {
  self.streams.release_inbound_buffer(stream)
}

///|
fn Session::release_unclassified_buffer(
  self : Session,
  stream : StreamId,
) -> Unit {
  self.streams.release_unclassified_buffer(stream)
}

///|
fn Session::release_incoming_object_stream(
  self : Session,
  stream : StreamId,
) -> Unit {
  self.requests.unlink_child_stream(stream)
  self.streams.release_incoming(stream)
}

///|
fn Session::release_inbound_fetch_stream(
  self : Session,
  stream : StreamId,
) -> Unit {
  self.requests.unlink_child_stream(stream)
  self.streams.release_inbound_fetch(stream)
}
