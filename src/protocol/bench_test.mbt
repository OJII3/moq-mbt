///|
fn bench_header() -> @protocol.SubgroupHeader {
  {
    track_alias: 1,
    group_id: 0,
    subgroup_id_mode: Zero,
    publisher_priority: None,
    end_of_group: true,
    first_object: true,
    has_properties: false,
  }
}

///|
fn bench_frame(object_id : UInt64, payload : Bytes) -> @protocol.SubgroupFrame {
  { object_id, status: Normal, properties: b"", payload, }
}

///|
test "bench protocol encode_vi64 mixed widths" (b : @bench.T) {
  let values : Array[UInt64] = []
  for i in 0..<1024 {
    values.push((i.to_uint64() * 0x100000001b3UL) & 0xffffffffffffffffUL)
  }
  b.bench(fn() {
    let mut total = 0
    for value in values {
      let bytes = @protocol.encode_vi64(value)
      total += bytes[0].to_int() + bytes[bytes.length() - 1].to_int()
    }
    b.keep(total)
  })
}

///|
test "bench protocol encode_subgroup_frame 4KiB" (b : @bench.T) {
  let header = bench_header()
  let frame = bench_frame(0UL, Bytes::make(4096, 0x5a))
  b.bench(fn() {
    let bytes = @protocol.encode_subgroup_frame(header, None, frame).unwrap()
    b.keep(bytes[bytes.length() - 1].to_int())
  })
}

///|
test "bench protocol encode_subgroup_stream 8x1KiB" (b : @bench.T) {
  let header = bench_header()
  let payload = Bytes::make(1024, 0x33)
  let frames : Array[@protocol.SubgroupFrame] = []
  for i in 0..<8 {
    frames.push(bench_frame(i.to_uint64(), payload))
  }
  b.bench(fn() {
    let bytes = @protocol.encode_subgroup_stream(header, frames).unwrap()
    b.keep(bytes[bytes.length() - 1].to_int())
  })
}

///|
test "bench protocol decode_datagram with properties" (b : @bench.T) {
  let properties = b"\x02\x2a\x04\x00"
  let datagram = @protocol.ObjectDatagram::{
    track_alias: 1UL,
    group_id: 7UL,
    object_id: 9UL,
    publisher_priority: Some(128),
    end_of_group: false,
    properties,
    status: Normal,
    payload: Bytes::make(256, 0x7a),
  }
  let wire = @protocol.encode_object_datagram(datagram).unwrap()
  b.bench(fn() {
    match @protocol.decode_datagram(wire) {
      Complete(Object(value), consumed) =>
        b.keep(value.payload.length() + consumed)
      _ => b.keep(0)
    }
  })
}

///|
test "bench protocol decode_subgroup_frame 4KiB" (b : @bench.T) {
  let header = bench_header()
  let frame = bench_frame(0UL, Bytes::make(4096, 0x42))
  let wire = @protocol.encode_subgroup_frame(header, None, frame).unwrap()
  let view = wire[:]
  let decoder = @protocol.SubgroupDecoder::new(header)
  b.bench(fn() {
    match decoder.decode_next_view(view) {
      Complete(value, _) => b.keep(value.payload.length())
      _ => b.keep(0)
    }
  })
}
