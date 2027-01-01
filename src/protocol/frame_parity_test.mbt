///|
fn parity_random_bytes(seed : UInt64, length : Int32) -> Bytes {
  let bytes : Array[Byte] = []
  let mut state = seed
  for _ in 0..<length {
    state = state * 6364136223846793005UL + 1442695040888963407UL
    bytes.push((state >> 33).to_byte())
  }
  Bytes::from_array(bytes)
}

///|
fn parity_subgroup_header(has_properties : Bool) -> @protocol.SubgroupHeader {
  {
    track_alias: 1UL,
    group_id: 0UL,
    subgroup_id_mode: Zero,
    publisher_priority: Some(1),
    end_of_group: false,
    first_object: false,
    has_properties,
  }
}

///|
test "subgroup scanner and decoder agree on framing acceptance" {
  for has_properties in [false, true] {
    for seed = 0; seed < 200; seed = seed + 1 {
      for length = 0; length <= 10; length = length + 1 {
        let bytes = parity_random_bytes(
          seed.to_uint64() * 1000UL + length.to_uint64(),
          length,
        )
        let scan = @protocol.scan_subgroup_frame_view(bytes, has_properties)
        let decode = @protocol.SubgroupDecoder::new(
          parity_subgroup_header(has_properties),
        ).decode_next(bytes)
        match scan {
          Invalid(_) => assert_true(decode is Invalid(_))
          Incomplete(_) =>
            assert_true(decode is Incomplete(_) || decode is Invalid(_))
          Complete(extent, _) => {
            assert_true(extent.total_length >= extent.header_validation_length)
            match decode {
              Complete(_, consumed) => assert_eq(consumed, extent.total_length)
              Invalid(_) => ()
              Incomplete(_) => assert_true(extent.total_length > length)
            }
          }
        }
      }
    }
  }
}

///|
test "fetch data scanner and decoder agree on framing acceptance" {
  for seed = 0; seed < 300; seed = seed + 1 {
    for length = 0; length <= 12; length = length + 1 {
      let bytes = parity_random_bytes(
        seed.to_uint64() * 1000UL + length.to_uint64() + 7UL,
        length,
      )
      let scan = @protocol.scan_fetch_data_frame_view(bytes)
      let decode = @protocol.FetchDataDecoder::new(Ascending).decode_next(bytes)
      match scan {
        Invalid(_) => assert_true(decode is Invalid(_))
        Incomplete(_) =>
          assert_true(decode is Incomplete(_) || decode is Invalid(_))
        Complete(extent, _) => {
          assert_true(extent.total_length >= extent.header_validation_length)
          match decode {
            Complete(_, consumed) => assert_eq(consumed, extent.total_length)
            Invalid(_) => ()
            Incomplete(_) => assert_true(extent.total_length > length)
          }
        }
      }
    }
  }
}

///|
test "datagram track alias peek agrees with datagram decoding" {
  for seed = 0; seed < 200; seed = seed + 1 {
    for length = 0; length <= 10; length = length + 1 {
      let bytes = parity_random_bytes(
        seed.to_uint64() * 1000UL + length.to_uint64() + 13UL,
        length,
      )
      let track_alias = @protocol.peek_object_datagram_track_alias(bytes)
      match @protocol.decode_datagram(bytes) {
        Complete(Object(datagram), _) =>
          assert_eq(track_alias, Some(datagram.track_alias))
        Complete(Padding, _) => assert_eq(track_alias, None)
        Invalid(_) => ()
        Incomplete(_) => ()
        Complete(@protocol.ReceivedDatagram::.., _) => ()
      }
    }
  }
}

///|
test "publish identity peek agrees with PUBLISH decoding" {
  let track = @protocol.TrackName::{ namespace_fields: [b"demo"], name: b"v", }
  let publish = @protocol.encode_publish({
    request_id: 7UL,
    track,
    track_alias: 1UL,
    parameters: [],
    properties: b"",
  }).unwrap()
  assert_eq(@protocol.peek_publish_identity_view(publish), Some((7UL, track)))
  // Malformed Track Properties still leave the identity prefix peekable.
  let malformed_payload = @protocol.encode_vi64(7UL) +
    @protocol.encode_vi64(1UL) +
    @protocol.encode_vi64(4UL) +
    b"demo" +
    @protocol.encode_vi64(1UL) +
    b"v" +
    @protocol.encode_vi64(1UL) +
    @protocol.encode_vi64(0UL) +
    b"\x02"
  let malformed = test_control_frame(0x1dUL, malformed_payload)
  assert_eq(@protocol.peek_publish_identity_view(malformed), Some((7UL, track)))
  assert_true(@protocol.decode_control(malformed) is Invalid(_))
  for seed = 0; seed < 200; seed = seed + 1 {
    for length = 0; length <= 16; length = length + 1 {
      let bytes = parity_random_bytes(
        seed.to_uint64() * 1000UL + length.to_uint64() + 29UL,
        length,
      )
      match @protocol.decode_control(bytes) {
        Complete(Publish(message), _) =>
          assert_eq(
            @protocol.peek_publish_identity_view(bytes),
            Some((message.request_id, message.track)),
          )
        _ => ()
      }
    }
  }
}
