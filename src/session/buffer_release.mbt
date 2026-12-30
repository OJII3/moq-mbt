///|
fn Session::release_inbound_buffer(self : Session, stream : StreamId) -> Unit {
  self.router.release_inbound_buffer(stream)
}

///|
fn Session::release_unclassified_buffer(
  self : Session,
  stream : StreamId,
) -> Unit {
  match self.router.unclassified_buffer(stream) {
    Some(buffer) => buffer.clear()
    None => ()
  }
  self.router.remove_unclassified_buffer(stream)
}

///|
fn Session::release_incoming_object_stream(
  self : Session,
  stream : StreamId,
) -> Unit {
  self.objects.release_incoming(stream)
}

///|
fn Session::release_inbound_fetch_stream(
  self : Session,
  stream : StreamId,
) -> Unit {
  match self.requests.inbound_fetch_stream(stream) {
    Some(data) => data.buffer.clear()
    None => ()
  }
  self.requests.fetch.inbound_fetch_streams.remove(stream)
}
