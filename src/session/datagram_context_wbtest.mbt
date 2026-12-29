///|
test "datagram_track resolves the sending track of each Datagram token" {
  let publisher = publisher_started()
  let (token, _) = publisher
    .send_object_datagram(StreamId(40), update_datagram(1UL, 0UL, b"payload"))
    .unwrap()
  assert_eq(publisher.datagram_track(token), Some(publisher_track()))
  let (tokens, _) = publisher
    .send_object_datagram_for_track(
      publisher_track(),
      update_datagram(1UL, 1UL, b"payload"),
    )
    .unwrap()
  assert_true(tokens.length() > 0)
  for token in tokens {
    assert_eq(publisher.datagram_track(token), Some(publisher_track()))
  }
  assert_eq(publisher.datagram_track(DatagramToken(999UL)), None)
}

///|
test "datagram_track evicts the oldest token past max_datagram_token_tracks" {
  let config = SessionConfig::{
    ..SessionConfig::default(),
    max_datagram_token_tracks: 2UL,
  }
  let publisher = publisher_started(config~)
  let tokens : Array[DatagramToken] = []
  for object_id in 0UL..<3UL {
    let (token, _) = publisher
      .send_object_datagram(
        StreamId(40),
        update_datagram(1UL, object_id, b"payload"),
      )
      .unwrap()
    tokens.push(token)
  }
  assert_eq(publisher.datagram_track(tokens[0]), None)
  assert_eq(publisher.datagram_track(tokens[1]), Some(publisher_track()))
  assert_eq(publisher.datagram_track(tokens[2]), Some(publisher_track()))
}

///|
test "datagram_track keeps every token when max_datagram_token_tracks is zero" {
  let config = SessionConfig::{
    ..SessionConfig::default(),
    max_datagram_token_tracks: 0UL,
  }
  let publisher = publisher_started(config~)
  let tokens : Array[DatagramToken] = []
  for object_id in 0UL..<3UL {
    let (token, _) = publisher
      .send_object_datagram(
        StreamId(40),
        update_datagram(1UL, object_id, b"payload"),
      )
      .unwrap()
    tokens.push(token)
  }
  for token in tokens {
    assert_eq(publisher.datagram_track(token), Some(publisher_track()))
  }
}

///|
test "re-recording a Datagram token does not duplicate its eviction order" {
  let registry = ObjectStreamRegistry::new()
  let first = DatagramToken(0UL)
  let second = DatagramToken(1UL)
  let third = DatagramToken(2UL)
  let track = publisher_track()
  registry.record_datagram_track(first, track, 2UL)
  registry.record_datagram_track(second, track, 2UL)
  registry.record_datagram_track(first, track, 2UL)
  registry.record_datagram_track(third, track, 2UL)
  assert_eq(registry.datagram_track(first), None)
  assert_eq(registry.datagram_track(second), Some(track))
  assert_eq(registry.datagram_track(third), Some(track))
}

///|
test "SessionConfig default keeps 256 Datagram token tracks" {
  assert_eq(SessionConfig::default().max_datagram_token_tracks, 256UL)
}
