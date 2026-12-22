///|
test "abort_object_stream aborts an outgoing stream and releases the subscription" {
  let publisher = publisher_started()
  let header = publisher_header(0, true)
  ignore(publisher_open(publisher, 40, 50, header))
  assert_eq(
    publisher.abort_object_stream(StreamId(50), 7UL),
    Ok([AbortSend(StreamId(50), 7UL)]),
  )
  assert_eq(publisher.take_notices(), [
    Stream(StreamSendFinishedNotice(50, Reset)),
  ])
  assert_eq(
    publisher.send_object(StreamId(50), publisher_frame(0, b"late")),
    Err(UnknownStream),
  )
  assert_eq(publisher.finish_object_stream(StreamId(50)), Err(UnknownStream))
  assert_eq(
    publisher.abort_object_stream(StreamId(50), 7UL),
    Err(UnknownStream),
  )
  let done = @protocol.PublishDoneMessage::{
    code: 0UL,
    stream_count: 1UL,
    reason: b"",
  }
  assert_eq(
    publisher.publish_done(StreamId(40), 0UL, b""),
    Ok([SendFin(StreamId(40), @protocol.encode_publish_done(done).unwrap())]),
  )
  assert_eq(publisher.take_notices(), [
    Publish(PublishDoneNotice(RequestId(1UL), done)),
  ])
}

///|
test "abort_object_stream rejects a closed session" {
  let publisher = publisher_started()
  ignore(publisher.close(0UL, b""))
  assert_eq(
    publisher.abort_object_stream(StreamId(50), 7UL),
    Err(SessionClosed),
  )
}
