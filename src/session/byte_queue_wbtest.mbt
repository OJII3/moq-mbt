///|
test "ByteQueue appends chunks and consumes prefixes without changing bytes" {
  let queue = ByteQueue::new()
  assert_true(queue.is_empty())
  queue.append(b"ab")
  queue.append(b"")
  queue.append(b"cdef")
  assert_eq(queue.length(), 6)
  assert_eq(queue.to_bytes(), b"abcdef")
  assert_eq(queue.peek_prefix(4), b"abcd")
  assert_eq(queue.peek_range(2, 3), b"cde")
  queue.consume(2)
  assert_eq(queue.length(), 4)
  assert_eq(queue.to_bytes(), b"cdef")
  assert_eq(queue.peek_prefix(1), b"c")
  queue.consume(4)
  assert_true(queue.is_empty())
  assert_eq(queue.to_bytes(), b"")
}

///|
test "ByteQueue keeps compaction and remainder handoff consistent" {
  let source = ByteQueue::new()
  source.append(b"abcdef")
  source.consume(2)
  assert_eq(source.peek_range(1, 3), b"def")
  let destination = ByteQueue::new()
  destination.append(b"01")
  let remainder = destination.take_remainder()
  assert_true(destination.is_empty())
  assert_eq(remainder.length(), 2)
  let replacement = ByteQueue::new()
  replacement.append(b"xy")
  destination.replace_with(replacement)
  assert_true(replacement.is_empty())
  assert_eq(destination.to_bytes(), b"xy")
  assert_eq(remainder.to_bytes(), b"01")
  assert_eq(source.to_bytes(), b"cdef")
}

///|
test "ByteQueue take_remainder keeps the shared counter total unchanged" {
  let counter = BufferCounter::new()
  let queue = ByteQueue::tracked(counter)
  queue.append(b"abc")
  assert_eq(counter.bytes, 3UL)
  let remainder = queue.take_remainder()
  assert_true(queue.is_empty())
  assert_eq(counter.bytes, 3UL)
  assert_eq(remainder.retained_bytes(), 3)
  remainder.clear()
  assert_eq(counter.bytes, 0UL)
}

///|
test "ByteQueue peek_vi64 decodes across chunks and rejects truncation" {
  let values = [
    0UL, 127UL, 128UL, 16384UL, 72057594037927936UL, 18446744073709551615UL,
  ]
  for value in values {
    let encoded = @protocol.encode_vi64(value)
    let queue = ByteQueue::new()
    for i = 0; i < encoded.length(); i = i + 1 {
      queue.append(encoded[i:i + 1].to_owned())
    }
    assert_eq(queue.peek_vi64(0), Some((value, encoded.length())))
    assert_eq(queue.length(), encoded.length())

    let truncated = ByteQueue::new()
    for i = 0; i + 1 < encoded.length(); i = i + 1 {
      truncated.append(encoded[i:i + 1].to_owned())
    }
    assert_eq(truncated.peek_vi64(0), None)

    let prefixed = ByteQueue::new()
    prefixed.append(b"\x00")
    for i = 0; i < encoded.length(); i = i + 1 {
      prefixed.append(encoded[i:i + 1].to_owned())
    }
    assert_eq(prefixed.peek_vi64(1), Some((value, encoded.length())))
    assert_eq(prefixed.peek_vi64(prefixed.length()), None)
    assert_eq(prefixed.peek_vi64(prefixed.length() + 1), None)
  }
}

///|
fn assert_frame_scan_matches(
  actual : FrameScanResult,
  expected : FrameScanResult,
) -> Unit raise {
  match actual {
    FrameScanIncomplete(actual_length) =>
      match expected {
        FrameScanIncomplete(expected_length) =>
          assert_eq(actual_length, expected_length)
        _ => fail("frame scan mismatch")
      }
    FrameScanReady(actual_scan) =>
      match expected {
        FrameScanReady(expected_scan) => {
          assert_eq(
            actual_scan.header_validation_length,
            expected_scan.header_validation_length,
          )
          assert_eq(actual_scan.total_length, expected_scan.total_length)
        }
        _ => fail("frame scan mismatch")
      }
    FrameScanInvalid(_) => fail("unexpected invalid frame scan")
  }
}

///|
test "ByteQueue subgroup frame scans agree across chunk splits" {
  let header = @protocol.SubgroupHeader::{
    track_alias: 1UL,
    group_id: 2UL,
    subgroup_id_mode: Explicit(3UL),
    publisher_priority: Some(7),
    end_of_group: false,
    first_object: true,
    has_properties: true,
  }
  let frame = @protocol.SubgroupFrame::{
    object_id: 4UL,
    status: Normal,
    properties: @protocol.encode_vi64(2UL) + @protocol.encode_vi64(150UL),
    payload: b"payload",
  }
  let wire = @protocol.encode_subgroup_frame(header, None, frame).unwrap()
  for cut = 0; cut <= wire.length(); cut = cut + 1 {
    let contiguous = ByteQueue::new()
    contiguous.append(wire[:cut].to_owned())
    let split = ByteQueue::new()
    for i = 0; i < cut; i = i + 1 {
      split.append(wire[i:i + 1].to_owned())
    }
    assert_frame_scan_matches(
      scan_subgroup_frame(contiguous, true),
      scan_subgroup_frame(split, true),
    )
  }
  let full = ByteQueue::new()
  full.append(wire)
  match scan_subgroup_frame(full, true) {
    FrameScanReady(scan) => assert_eq(scan.total_length, wire.length())
    _ => fail("expected ready subgroup frame scan")
  }
}

///|
fn encode_fetch_range_end(
  group_id : UInt64,
  object_id : UInt64,
  kind : @protocol.FetchRangeKind,
) -> Bytes {
  @protocol.FetchDataEncoder::new(Ascending)
  .encode(FetchDataRangeEnd({ group_id, object_id, kind, }))
  .unwrap()
}

///|
test "ByteQueue fetch frame scans agree across chunk splits" {
  let object = @protocol.FetchObject::{
    group_id: 5UL,
    subgroup_id: Some(2UL),
    object_id: 4UL,
    publisher_priority: 7,
    datagram_forwarding: false,
    properties: b"\x02\x0f",
    payload: b"fetch",
  }
  let encoder = @protocol.FetchDataEncoder::new(Ascending)
  let object_wire = encoder.encode(FetchDataObject(object)).unwrap()
  for
    wire in [
      object_wire,
      encode_fetch_range_end(0UL, 0UL, EndOfNonExistentRange),
      encode_fetch_range_end(1UL, 2UL, EndOfUnknownRange),
      encode_fetch_range_end(3UL, 4UL, EndOfTimedOutRange),
    ] {
    for cut = 0; cut <= wire.length(); cut = cut + 1 {
      let contiguous = ByteQueue::new()
      contiguous.append(wire[:cut].to_owned())
      let split = ByteQueue::new()
      for i = 0; i < cut; i = i + 1 {
        split.append(wire[i:i + 1].to_owned())
      }
      assert_frame_scan_matches(
        scan_fetch_data_frame(contiguous),
        scan_fetch_data_frame(split),
      )
    }
    let full = ByteQueue::new()
    full.append(wire)
    match scan_fetch_data_frame(full) {
      FrameScanReady(scan) => assert_eq(scan.total_length, wire.length())
      _ => fail("expected ready fetch frame scan")
    }
  }
}

///|
test "ByteQueue views fall back when a range spans chunks" {
  let queue = ByteQueue::new()
  queue.append(b"abc")
  queue.append(b"def")
  assert_true(
    queue.peek_contiguous_view(0, 3) is Some(view) && view.to_owned() == b"abc",
  )
  assert_true(queue.peek_contiguous_view(1, 3) is None)
  assert_eq(queue.peek_prefix_view(4).to_owned(), b"abcd")
  assert_eq(queue.peek_prefix_view(3).to_owned(), b"abc")
  queue.consume(1)
  assert_true(
    queue.peek_contiguous_view(0, 2) is Some(view) && view.to_owned() == b"bc",
  )
  assert_eq(queue.peek_prefix_view(5).to_owned(), b"bcdef")
}

///|
test "ByteQueue handles many one-byte appends and partial consumes" {
  let expected = Bytes::makei(1024, fn(i) { (i % 251).to_byte() })
  let queue = ByteQueue::new()
  for i = 0; i < expected.length(); i = i + 1 {
    queue.append(expected[i:i + 1].to_owned())
  }
  assert_eq(queue.length(), expected.length())
  assert_eq(queue.to_bytes(), expected)
  queue.consume(17)
  queue.append(expected[:5].to_owned())
  assert_eq(queue.length(), expected.length() - 12)
  assert_eq(queue.peek_prefix(20), expected[17:37].to_owned())
  assert_eq(
    queue.to_bytes(),
    expected[17:].to_owned() + expected[:5].to_owned(),
  )
}

///|
test "ByteQueue peek_vi64 keeps chunks intact with a bounded prefix" {
  let encoded = @protocol.encode_vi64(72057594037927936UL)
  let queue = ByteQueue::new()
  for i = 0; i < 9; i = i + 1 {
    queue.append(b"\x00")
  }
  for i = 0; i < encoded.length(); i = i + 1 {
    queue.append(encoded[i:i + 1].to_owned())
  }
  let chunks_before = queue.chunks.length()
  assert_eq(queue.peek_vi64(9), Some((72057594037927936UL, encoded.length())))
  assert_eq(queue.peek_vi64(8), Some((0UL, 1)))
  assert_eq(queue.peek_vi64(queue.length()), None)
  assert_eq(queue.peek_vi64(queue.length() + 1), None)
  assert_eq(queue.chunks.length(), chunks_before)
  assert_eq(queue.length(), 9 + encoded.length())
}

///|
test "ByteQueue peek_next_control_frame avoids flattening fragmented buffers" {
  let wire = @protocol.encode_goaway({
    uri: Bytes::make(64, 0x61),
    timeout_ms: 0UL,
  }).unwrap()
  let queue = ByteQueue::new()
  for i = 0; i < wire.length(); i = i + 1 {
    queue.append(wire[i:i + 1].to_owned())
    let chunks_before = queue.chunks.length()
    match peek_next_control_frame(queue, ControlStream) {
      Complete(message, consumed) => {
        assert_eq(i + 1, wire.length())
        assert_eq(consumed, wire.length())
        assert_true(message is GoAway(_))
      }
      Incomplete(needed) => assert_true(needed > queue.length())
      Invalid(_) => fail("unexpected invalid control frame")
    }
    assert_eq(queue.chunks.length(), chunks_before)
  }
}

///|
fn assert_subgroup_scan_matches_protocol(
  scan : FrameScanResult,
  expected : @protocol.DecodeResult[@protocol.FrameExtent],
) -> Unit raise {
  match scan {
    FrameScanIncomplete(needed) =>
      match expected {
        Incomplete(expected_needed) => assert_eq(needed, expected_needed)
        _ => fail("expected incomplete subgroup scan")
      }
    FrameScanReady(actual) =>
      match expected {
        Complete(extent, _) => {
          assert_eq(
            actual.header_validation_length,
            extent.header_validation_length,
          )
          assert_eq(actual.total_length, extent.total_length)
        }
        _ => fail("expected complete subgroup scan")
      }
    FrameScanInvalid(_) => fail("unexpected invalid subgroup scan")
  }
}

///|
fn assert_fetch_scan_matches_protocol(
  scan : FrameScanResult,
  expected : @protocol.DecodeResult[@protocol.FrameExtent],
) -> Unit raise {
  match scan {
    FrameScanIncomplete(needed) =>
      match expected {
        Incomplete(expected_needed) => assert_eq(needed, expected_needed)
        _ => fail("expected incomplete fetch scan")
      }
    FrameScanReady(actual) =>
      match expected {
        Complete(extent, _) => {
          assert_eq(
            actual.header_validation_length,
            extent.header_validation_length,
          )
          assert_eq(actual.total_length, extent.total_length)
        }
        _ => fail("expected complete fetch scan")
      }
    FrameScanInvalid(_) => fail("unexpected invalid fetch scan")
  }
}

///|
test "ByteQueue subgroup scan reports protocol needed without flattening" {
  let header = @protocol.SubgroupHeader::{
    track_alias: 1UL,
    group_id: 2UL,
    subgroup_id_mode: Explicit(3UL),
    publisher_priority: Some(7),
    end_of_group: false,
    first_object: true,
    has_properties: true,
  }
  let frame = @protocol.SubgroupFrame::{
    object_id: 4UL,
    status: Normal,
    properties: @protocol.encode_vi64(2UL) + @protocol.encode_vi64(150UL),
    payload: b"payload",
  }
  let wire = @protocol.encode_subgroup_frame(header, None, frame).unwrap()
  for cut = 0; cut <= wire.length(); cut = cut + 1 {
    let queue = ByteQueue::new()
    for i = 0; i < cut; i = i + 1 {
      queue.append(wire[i:i + 1].to_owned())
    }
    let chunks_before = queue.chunks.length()
    let scan = scan_subgroup_frame(queue, true)
    assert_eq(queue.chunks.length(), chunks_before)
    assert_subgroup_scan_matches_protocol(
      scan,
      @protocol.scan_subgroup_frame_view(wire[:cut], true),
    )
  }
}

///|
test "ByteQueue fetch scan reports protocol needed without flattening" {
  let object = @protocol.FetchObject::{
    group_id: 5UL,
    subgroup_id: Some(2UL),
    object_id: 4UL,
    publisher_priority: 7,
    datagram_forwarding: false,
    properties: b"\x02\x0f",
    payload: b"fetch",
  }
  let wire = @protocol.FetchDataEncoder::new(Ascending)
    .encode(FetchDataObject(object))
    .unwrap()
  for cut = 0; cut <= wire.length(); cut = cut + 1 {
    let queue = ByteQueue::new()
    for i = 0; i < cut; i = i + 1 {
      queue.append(wire[i:i + 1].to_owned())
    }
    let chunks_before = queue.chunks.length()
    let scan = scan_fetch_data_frame(queue)
    assert_eq(queue.chunks.length(), chunks_before)
    assert_fetch_scan_matches_protocol(
      scan,
      @protocol.scan_fetch_data_frame_view(wire[:cut]),
    )
  }
}
