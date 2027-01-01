///|
test "publish_track initial_group_id seeds the allocation cursor" {
  let publisher = publisher_started(initial_group_id=100UL)
  assert_eq(publisher.next_group_id(publisher_track()), Some(100UL))
  assert_eq(publisher.allocate_group_id(publisher_track()), Ok(100UL))
  assert_eq(publisher.next_group_id(publisher_track()), Some(101UL))
  assert_eq(publisher.allocate_group_id(publisher_track()), Ok(101UL))
  assert_eq(publisher.next_group_id(publisher_track()), Some(102UL))
}

///|
test "open_next_object_group uses and advances the cursor" {
  let publisher = publisher_started(initial_group_id=7UL)
  let (group, actions) = publisher.open_next_object_group(StreamId(40)).unwrap()
  assert_eq(group.group_id(), 7UL)
  assert_eq(publisher.next_group_id(publisher_track()), Some(8UL))
  let token = match actions {
    [OpenStream(Unidirectional, Object(token))] => token
    _ => fail("expected one object stream open")
  }
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50))))
  ignore(publisher.take_notices())
  ignore(group.send(b"first"))
  let rotate = group.rotate().unwrap()
  let next_token = match rotate {
    [SendFin(StreamId(50), _), OpenStream(Unidirectional, Object(token))] =>
      token
    _ => fail("expected FIN and the next OpenStream")
  }
  assert_eq(group.group_id(), 8UL)
  assert_eq(publisher.next_group_id(publisher_track()), Some(9UL))
  let opened = publisher
    .receive(StreamOpened(Object(next_token), StreamId(52)))
    .unwrap()
  let actions = opened + group.send(b"second").unwrap()
  let (group_id, ids) = writer_object_ids(actions)
  assert_eq(group_id, 8UL)
  assert_eq(ids, [0UL])
}

///|
test "explicit group open advances the allocation cursor" {
  let publisher = publisher_started(initial_group_id=10UL)
  let (group, _token) = publisher.open_object_group(StreamId(40), 20UL).unwrap()
  assert_eq(group.group_id(), 20UL)
  assert_eq(publisher.next_group_id(publisher_track()), Some(21UL))
  assert_eq(publisher.allocate_group_id(publisher_track()), Ok(21UL))
  assert_eq(publisher.next_group_id(publisher_track()), Some(22UL))
}

///|
test "rotate continues from the cursor after an explicit higher group" {
  let publisher = publisher_started(initial_group_id=5UL)
  let (group, actions) = publisher.open_next_object_group(StreamId(40)).unwrap()
  let token = match actions {
    [OpenStream(Unidirectional, Object(token))] => token
    _ => fail("expected one object stream open")
  }
  ignore(publisher.open_object_group(StreamId(40), 20UL).unwrap())
  assert_eq(publisher.next_group_id(publisher_track()), Some(21UL))
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50))))
  ignore(publisher.take_notices())
  ignore(group.send(b"first"))
  let rotate = group.rotate().unwrap()
  let next_token = match rotate {
    [SendFin(StreamId(50), _), OpenStream(Unidirectional, Object(token))] =>
      token
    _ => fail("expected FIN and the next OpenStream")
  }
  assert_eq(group.group_id(), 21UL)
  assert_eq(publisher.next_group_id(publisher_track()), Some(22UL))
  let opened = publisher
    .receive(StreamOpened(Object(next_token), StreamId(52)))
    .unwrap()
  let actions = opened + group.send(b"second").unwrap()
  let (group_id, ids) = writer_object_ids(actions)
  assert_eq(group_id, 21UL)
  assert_eq(ids, [0UL])
}

///|
test "group id allocation reports exhaustion" {
  let publisher = publisher_started(initial_group_id=0xffffffffffffffffUL)
  assert_eq(
    publisher.next_group_id(publisher_track()),
    Some(0xffffffffffffffffUL),
  )
  assert_eq(
    publisher.allocate_group_id(publisher_track()),
    Err(GroupIdExhausted),
  )
  assert_true(
    publisher.open_next_object_group(StreamId(40)) is Err(GroupIdExhausted),
  )
}

///|
test "group id allocation requires a local publication" {
  let publisher = client_session_ready()
  assert_eq(publisher.next_group_id(publisher_track()), None)
  assert_eq(publisher.allocate_group_id(publisher_track()), Err(UnknownRequest))
}

///|
test "local publications of the same track share the group id cursor" {
  let publisher = publisher_started(initial_group_id=5UL)
  ignore(publisher.register_published_track(publisher_track()).unwrap())
  assert_eq(publisher.next_group_id(publisher_track()), Some(5UL))
  assert_eq(publisher.allocate_group_id(publisher_track()), Ok(5UL))
  assert_eq(publisher.next_group_id(publisher_track()), Some(6UL))
  let (group, _actions) = publisher
    .open_next_object_group(StreamId(40))
    .unwrap()
  assert_eq(group.group_id(), 6UL)
  assert_eq(publisher.next_group_id(publisher_track()), Some(7UL))
}

///|
test "track cursor survives publication end and new publications" {
  let publisher = client_session_ready()
  let track = publisher_track()
  let (first, _) = publisher.register_published_track(track).unwrap()
  let (second, _) = publisher.register_published_track(track).unwrap()
  assert_eq(publisher.allocate_group_id(track), Ok(0UL))
  assert_eq(publisher.remove_published_track(first), Ok(()))
  assert_eq(publisher.next_group_id(track), Some(1UL))
  assert_eq(publisher.allocate_group_id(track), Ok(1UL))
  assert_eq(publisher.remove_published_track(second), Ok(()))
  assert_eq(publisher.next_group_id(track), Some(2UL))
  assert_eq(publisher.allocate_group_id(track), Err(UnknownRequest))
  let (third, _) = publisher.register_published_track(track).unwrap()
  assert_eq(publisher.next_group_id(track), Some(2UL))
  assert_eq(publisher.allocate_group_id(track), Ok(2UL))
  ignore(publisher.remove_published_track(third))
}

///|
test "register_published_track initial_group_id seeds the cursor" {
  let publisher = client_session_ready()
  ignore(
    publisher
    .register_published_track(publisher_track(), initial_group_id=42UL)
    .unwrap(),
  )
  assert_eq(publisher.next_group_id(publisher_track()), Some(42UL))
  assert_eq(publisher.allocate_group_id(publisher_track()), Ok(42UL))
}

///|
test "an explicit lower group does not move the cursor backwards" {
  let publisher = publisher_started(initial_group_id=10UL)
  assert_eq(publisher.allocate_group_id(publisher_track()), Ok(10UL))
  let (group, _token) = publisher.open_object_group(StreamId(40), 5UL).unwrap()
  assert_eq(group.group_id(), 5UL)
  assert_eq(publisher.next_group_id(publisher_track()), Some(11UL))
}

///|
test "direct open_object_stream advances the cursor" {
  let publisher = publisher_started(initial_group_id=10UL)
  ignore(
    publisher
    .open_object_stream(StreamId(40), publisher_header(25UL, true))
    .unwrap(),
  )
  assert_eq(publisher.next_group_id(publisher_track()), Some(26UL))
}

///|
test "published location observation advances the cursor" {
  let publisher = publisher_started(initial_group_id=10UL)
  ignore(
    publisher.set_largest_published_location(RequestId(0), 30UL, 0UL).unwrap(),
  )
  assert_eq(publisher.next_group_id(publisher_track()), Some(31UL))
  assert_eq(publisher.allocate_group_id(publisher_track()), Ok(31UL))
}

///|
test "rotate reports exhaustion before finishing the current group" {
  let publisher = publisher_started()
  let (group, _token) = publisher
    .open_object_group(StreamId(40), 0xffffffffffffffffUL)
    .unwrap()
  assert_eq(
    publisher.next_group_id(publisher_track()),
    Some(0xffffffffffffffffUL),
  )
  assert_eq(group.rotate(), Err(GroupIdExhausted))
  assert_eq(group.finish(), Ok([]))
}

///|
test "failed rotate does not advance the group id cursor" {
  let publisher = publisher_started(initial_group_id=5UL)
  let (group, actions) = publisher.open_next_object_group(StreamId(40)).unwrap()
  let token = match actions {
    [OpenStream(Unidirectional, Object(token))] => token
    _ => fail("expected one object stream open")
  }
  ignore(publisher.receive(StreamOpened(Object(token), StreamId(50))))
  ignore(publisher.take_notices())
  assert_eq(group.finish(), Ok([SendFin(StreamId(50), b"")]))
  assert_eq(publisher.next_group_id(publisher_track()), Some(6UL))
  assert_eq(group.rotate(), Err(UnexpectedMessage))
  assert_eq(publisher.next_group_id(publisher_track()), Some(6UL))
  assert_eq(publisher.take_notices(), [])
  assert_true(publisher.objects.pending_object_streams.is_empty())
}

///|
test "initial_group_id_from_epoch_ms reserves 1024 groups per millisecond" {
  assert_eq(initial_group_id_from_epoch_ms(1UL), 1024UL)
  assert_eq(initial_group_id_from_epoch_ms(3UL), 3072UL)
  assert_eq(
    initial_group_id_from_epoch_ms(0xffffffffffffffffUL),
    0xffffffffffffffffUL,
  )
}
