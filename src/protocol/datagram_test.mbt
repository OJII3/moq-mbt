///|
fn object_datagram(
  object_id : UInt64,
  payload : Bytes,
) -> @protocol.ObjectDatagram {
  {
    track_alias: 1,
    group_id: 2,
    object_id,
    publisher_priority: None,
    end_of_group: false,
    properties: b"",
    status: Normal,
    payload,
  }
}

///|
test "Draft 22 OBJECT_DATAGRAM matches golden bytes and round trips" {
  let with_fields = @protocol.ObjectDatagram::{
    track_alias: 7,
    group_id: 100,
    object_id: 9,
    publisher_priority: Some(200),
    end_of_group: true,
    properties: b"\x02\x2a",
    status: Normal,
    payload: b"\x01\x02\x03\x04\x05",
  }
  let with_fields_wire = b"\x03\x07\x64\x09\xc8\x02\x02\x2a\x01\x02\x03\x04\x05"
  assert_eq(@protocol.encode_object_datagram(with_fields), Ok(with_fields_wire))
  assert_eq(
    @protocol.decode_object_datagram(with_fields_wire),
    Complete(with_fields, with_fields_wire.length()),
  )

  let empty : @protocol.ObjectDatagram = { ..object_datagram(0, b""), }
  let empty_wire = b"\x2c\x01\x02\x00"
  assert_eq(@protocol.encode_object_datagram(empty), Ok(empty_wire))
  assert_eq(
    @protocol.decode_object_datagram(empty_wire),
    Complete(empty, empty_wire.length()),
  )
  assert_eq(
    @protocol.encode_object_datagram({ ..empty, status: EndOfGroup, }),
    Ok(b"\x2c\x01\x02\x03"),
  )
  assert_eq(
    @protocol.encode_object_datagram({ ..empty, status: EndOfTrack, }),
    Ok(b"\x2c\x01\x02\x04"),
  )
}

///|
test "Draft 22 OBJECT_DATAGRAM supports every valid type-bit combination" {
  for has_properties in [false, true] {
    for end_of_group in [false, true] {
      for zero_object_id in [false, true] {
        for default_priority in [false, true] {
          let value = @protocol.ObjectDatagram::{
            track_alias: 3,
            group_id: 5,
            object_id: if zero_object_id {
              0UL
            } else {
              7UL
            },
            publisher_priority: if default_priority {
              None
            } else {
              Some(0x80)
            },
            end_of_group,
            properties: if has_properties {
              b"\x02\x2a"
            } else {
              b""
            },
            status: Normal,
            payload: b"payload",
          }
          let mut expected_type = 0UL
          if has_properties {
            expected_type = expected_type | 0x01UL
          }
          if end_of_group {
            expected_type = expected_type | 0x02UL
          }
          if zero_object_id {
            expected_type = expected_type | 0x04UL
          }
          if default_priority {
            expected_type = expected_type | 0x08UL
          }
          let wire = @protocol.encode_object_datagram(value).unwrap()
          assert_eq(@protocol.decode_vi64(wire), Complete(expected_type, 1))
          assert_eq(
            @protocol.decode_object_datagram(wire),
            Complete(value, wire.length()),
          )
        }
      }
    }
  }

  for status in [@protocol.Normal, EndOfGroup, EndOfTrack] {
    for has_properties in [false, true] {
      if status == Normal || !has_properties {
        for zero_object_id in [false, true] {
          for default_priority in [false, true] {
            let value = @protocol.ObjectDatagram::{
              track_alias: 3,
              group_id: 5,
              object_id: if zero_object_id {
                0UL
              } else {
                7UL
              },
              publisher_priority: if default_priority {
                None
              } else {
                Some(0x80)
              },
              end_of_group: false,
              properties: if has_properties {
                b"\x02\x2a"
              } else {
                b""
              },
              status,
              payload: b"",
            }
            let mut expected_type = 0x20UL
            if has_properties {
              expected_type = expected_type | 0x01UL
            }
            if zero_object_id {
              expected_type = expected_type | 0x04UL
            }
            if default_priority {
              expected_type = expected_type | 0x08UL
            }
            let wire = @protocol.encode_object_datagram(value).unwrap()
            assert_eq(@protocol.decode_vi64(wire), Complete(expected_type, 1))
            assert_eq(
              @protocol.decode_object_datagram(wire),
              Complete(value, wire.length()),
            )
          }
        }
      }
    }
  }
}

///|
test "Draft 22 OBJECT_DATAGRAM covers vi64 and properties length boundaries" {
  for
    value in [
      0UL, 127UL, 128UL, 16383UL, 16384UL, 2097151UL, 2097152UL, 268435455UL, 268435456UL,
      0xffffffffffffffffUL,
    ] {
    let datagram = @protocol.ObjectDatagram::{
      track_alias: value,
      group_id: value,
      object_id: value,
      publisher_priority: Some(0xff),
      end_of_group: false,
      properties: b"",
      status: Normal,
      payload: b"x",
    }
    let wire = @protocol.encode_object_datagram(datagram).unwrap()
    assert_eq(
      @protocol.decode_object_datagram(wire),
      Complete(datagram, wire.length()),
    )
  }

  for length in [127, 128] {
    let datagram : @protocol.ObjectDatagram = {
      ..object_datagram(3, b"x"),
      properties: b"\x01" +
      @protocol.encode_vi64((length - 2).to_uint64()) +
      Bytes::from_array(Array::make(length - 2, 0xaa)),
    }
    let wire = @protocol.encode_object_datagram(datagram).unwrap()
    assert_eq(
      @protocol.decode_object_datagram(wire),
      Complete(datagram, wire.length()),
    )
  }
}

///|
test "Draft 22 padding datagrams are distinguished and consumed as one datagram" {
  let padding_datagrams = [
    b"\xf0\x13\x2b\x3e\x29", b"\xf0\x13\x2b\x3e\x29\x00\x00",
  ]
  for padding in padding_datagrams {
    assert_eq(
      @protocol.decode_datagram(padding),
      Complete(Padding, padding.length()),
    )
    assert_decode_cause(
      @protocol.decode_object_datagram(padding),
      InvalidDatagram,
    )
  }
  let nonzero_padding = b"\xf0\x13\x2b\x3e\x29\xff\x80\x01"
  assert_eq(
    @protocol.decode_datagram(nonzero_padding),
    Complete(Padding, nonzero_padding.length()),
  )
  assert_decode_cause(@protocol.decode_datagram(b"\x30"), InvalidDatagram)
}

///|
test "Draft 22 OBJECT_DATAGRAM validates type range and property KVP syntax" {
  assert_true(@protocol.decode_datagram(b"\x41\x0c\x01\x02x") is Invalid(_))
  assert_true(@protocol.decode_datagram(b"\x81\x0c\x01\x02x") is Invalid(_))

  for invalid_properties in [b"\x02", b"\x01", b"\x01\x02x"] {
    let datagram : @protocol.ObjectDatagram = {
      ..object_datagram(1, b"payload"),
      properties: invalid_properties,
    }
    assert_encode_cause(
      @protocol.encode_object_datagram(datagram),
      InvalidTrackProperties,
    )
  }

  let overflowing_properties = @protocol.encode_vi64(0xffffffffffffffffUL) +
    @protocol.encode_vi64(0UL) +
    @protocol.encode_vi64(1UL)
  let even_type_without_varint_value = b"\x02"
  let odd_type_without_length = b"\x01"
  let odd_type_with_overrunning_length = b"\x01\x02x"
  let malformed_properties = [
    even_type_without_varint_value, odd_type_without_length, odd_type_with_overrunning_length,
    overflowing_properties,
  ]
  for properties in malformed_properties {
    let wire = b"\x0d\x01\x02" +
      @protocol.encode_vi64(properties.length().to_uint64()) +
      properties
    assert_true(@protocol.decode_datagram(wire) is Invalid(_))
  }

  let max_value = Bytes::from_array(Array::make(65535, 0xaa))
  let max_properties = @protocol.encode_vi64(0x39UL) +
    @protocol.encode_vi64(65535UL) +
    max_value
  let max_datagram : @protocol.ObjectDatagram = {
    ..object_datagram(1, b"payload"),
    properties: max_properties,
  }
  let max_wire = @protocol.encode_object_datagram(max_datagram).unwrap()
  assert_eq(
    @protocol.decode_object_datagram(max_wire),
    Complete(max_datagram, max_wire.length()),
  )

  let oversized_value = Bytes::from_array(Array::make(65536, 0xaa))
  let oversized_properties = @protocol.encode_vi64(0x39UL) +
    @protocol.encode_vi64(65536UL) +
    oversized_value
  let oversized_datagram : @protocol.ObjectDatagram = {
    ..object_datagram(1, b"payload"),
    properties: oversized_properties,
  }
  assert_encode_cause(
    @protocol.encode_object_datagram(oversized_datagram),
    InvalidTrackProperties,
  )
  let wire = b"\x0d\x01\x02" +
    @protocol.encode_vi64(oversized_properties.length().to_uint64()) +
    oversized_properties +
    b"payload"
  assert_true(@protocol.decode_datagram(wire) is Invalid(_))

  for
    properties in [
      overflowing_properties,
      @protocol.encode_vi64(0x39UL) +
      @protocol.encode_vi64(65536UL) +
      oversized_value,
    ] {
    assert_encode_cause(
      @protocol.encode_object_datagram({
        ..object_datagram(1, b"payload"),
        properties,
      }),
      InvalidTrackProperties,
    )
  }

  let unknown_properties = b"\x40\x01\x7f\x01x"
  let wire = b"\x0d\x01\x02" +
    @protocol.encode_vi64(unknown_properties.length().to_uint64()) +
    unknown_properties +
    b"payload"
  assert_true(@protocol.decode_datagram(wire) is Complete(_, _))
}

///|
test "Draft 22 OBJECT_DATAGRAM rejects malformed fields and incomplete headers" {
  for
    invalid in [
      b"\x10\x01\x02\x03payload", b"\x22\x01\x02\x03", b"\x30\x01\x02\x03", b"\x0d\x01\x02\x00x",
      b"\x2d\x01\x02\x01\xaa\x03", b"\x2c\x01\x02\x05", b"\x2c\x01\x02\x03x", b"\x0c\x01\x02",
      b"\x0d\x01\x02\x01",
    ] {
    assert_true(@protocol.decode_datagram(invalid) is Invalid(_))
  }

  for
    incomplete in [
      b"", b"\x00", b"\x00\x01", b"\x00\x01\x02", b"\x00\x01\x02\x03", b"\x2c\x01\x02",
      b"\x0d\x01\x02", b"\xf0\x13",
    ] {
    assert_true(@protocol.decode_datagram(incomplete) is Incomplete(_))
  }

  let invalid_end_of_group : @protocol.ObjectDatagram = {
    ..object_datagram(0, b""),
    end_of_group: true,
  }
  assert_encode_cause(
    @protocol.encode_object_datagram(invalid_end_of_group),
    InvalidDatagram,
  )
  assert_encode_cause(
    @protocol.encode_object_datagram({
      ..object_datagram(1, b"payload"),
      status: EndOfGroup,
    }),
    InvalidDatagram,
  )
}
