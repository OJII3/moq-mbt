///|
type Vi64Decoded = (UInt64, Int32)?

///|
fn byte_to_uint64(
  value : Byte,
) -> UInt64 where {
  proof_ensure: result => result == vi64_u64_of_int32(byte_to_int(value)),
  proof_axiomatized: true,
} {
  value.to_uint64()
}

///|
fn uint64_to_byte(
  value : UInt64,
) -> Byte where {
  proof_require: value <= 255UL,
  proof_ensure: result => vi64_u64_of_int32(byte_to_int(result)) == value,
  proof_axiomatized: true,
} {
  value.to_byte()
}

///|
fn int32_to_uint64(
  value : Int32,
) -> UInt64 where {
  proof_require: 0 <= value,
  proof_ensure: result => result == vi64_u64_of_int32(value),
  proof_axiomatized: true,
} {
  value.to_uint64()
}

///|
#trust_unsafe
fn fixed_array_to_bytes(
  data : FixedArray[Byte],
) -> Bytes where {
  proof_ensure: result => vi64_bytes_from_array_post(data, result),
  proof_axiomatized: true,
} {
  data.unsafe_reinterpret_as_bytes()
}

///|
fn vi64_byte_code(
  value : UInt64,
  width : Int32,
  index : Int32,
) -> UInt64 where {
  proof_require: encoded_width_post(value, width),
  proof_ensure: result => vi64_encoded_byte_is(value, width, index, result),
  proof_ensure: result => result <= 255UL,
} {
  if index <= 0 {
    if width == 1 {
      value
    } else if width == 2 {
      128UL + value / 256UL
    } else if width == 3 {
      192UL + value / 65536UL
    } else if width == 4 {
      224UL + value / 16777216UL
    } else if width == 5 {
      240UL + value / 4294967296UL
    } else if width == 6 {
      248UL + value / 1099511627776UL
    } else if width == 7 {
      252UL + value / 281474976710656UL
    } else if width == 8 {
      254UL + value / 72057594037927936UL
    } else {
      255UL
    }
  } else if width - 1 - index <= 0 {
    value % 256UL
  } else if width - 1 - index == 1 {
    value / 256UL % 256UL
  } else if width - 1 - index == 2 {
    value / 65536UL % 256UL
  } else if width - 1 - index == 3 {
    value / 16777216UL % 256UL
  } else if width - 1 - index == 4 {
    value / 4294967296UL % 256UL
  } else if width - 1 - index == 5 {
    value / 1099511627776UL % 256UL
  } else if width - 1 - index == 6 {
    value / 281474976710656UL % 256UL
  } else if width - 1 - index == 7 {
    value / 72057594037927936UL % 256UL
  } else {
    0UL
  }
}

///|
fn vi64_initial_code(
  first : Int32,
  width : Int32,
) -> Int32 where {
  proof_require: decoded_width_post(first, width),
  proof_ensure: result => vi64_initial_value_is(first, width, result),
  proof_ensure: result => 0 <= result,
} {
  if width == 1 {
    first
  } else if width == 2 {
    first - 128
  } else if width == 3 {
    first - 192
  } else if width == 4 {
    first - 224
  } else if width == 5 {
    first - 240
  } else if width == 6 {
    first - 248
  } else if width == 7 {
    first - 252
  } else if width == 8 {
    first - 254
  } else {
    first - 255
  }
}

///|
/// Returns the number of bytes needed to encode `value` as a Draft 22 vi64.
pub fn encoded_width(
  value : UInt64,
) -> Int32 where {
  proof_ensure: result => encoded_width_post(value, result),
} {
  if value < 128UL {
    1
  } else if value < 16384UL {
    2
  } else if value < 2097152UL {
    3
  } else if value < 268435456UL {
    4
  } else if value < 34359738368UL {
    5
  } else if value < 4398046511104UL {
    6
  } else if value < 562949953421312UL {
    7
  } else if value < 72057594037927936UL {
    8
  } else {
    9
  }
}

///|
/// Returns the number of bytes consumed by a Draft 22 vi64 whose first byte is
/// `first`.
pub fn decoded_width(
  first : Int32,
) -> Int32 where {
  proof_require: 0 <= first && first <= 255,
  proof_ensure: result => decoded_width_post(first, result),
} {
  if first < 128 {
    1
  } else if first < 192 {
    2
  } else if first < 224 {
    3
  } else if first < 240 {
    4
  } else if first < 248 {
    5
  } else if first < 252 {
    6
  } else if first < 254 {
    7
  } else if first < 255 {
    8
  } else {
    9
  }
}

///|
/// A validated vi64 encoded width, always in 1..=9.
#derive(Debug, Eq)
pub(all) struct Vi64Width {
  priv value : Int32
}

///|
/// Returns the width in bytes.
pub fn Vi64Width::to_int(self : Vi64Width) -> Int32 {
  self.value
}

///|
#warnings("-missing_doc")
pub fn Vi64Width::from_encoded(value : UInt64) -> Vi64Width {
  { value: encoded_width(value), }
}

///|
#warnings("-missing_doc")
pub fn Vi64Width::from_decoded(first : Int32) -> Vi64Width {
  { value: decoded_width(first), }
}

///|
/// The caller must provide room for `encoded_width(value)` bytes.
pub fn write_vi64_at(
  data : FixedArray[Byte],
  offset : Int32,
  value : UInt64,
) -> Int32 where {
  proof_require: 0 <= offset &&
  (∃ width : Int32,
    encoded_width_post(value, width) && offset + width <= data.length()),
  proof_ensure: result => vi64_write_post(data, offset, value, result),
} {
  let width = encoded_width(value)
  for step = 1; step < width; step = step + 1 {
    let i = width - step
    data[offset + i] = uint64_to_byte(vi64_byte_code(value, width, i))
  } where {
    proof_invariant: vi64_write_loop_inv(data, offset, value, width, step),
  }
  data[offset] = uint64_to_byte(vi64_byte_code(value, width, 0))
  width
}

///|
/// Encode `value` with the Draft 22 variable-length prefix form. The shortest
/// width is always chosen.
#trust_unsafe
pub fn encode_vi64(
  value : UInt64,
) -> Bytes where {
  proof_ensure: result => vi64_encode_post(value, result),
} {
  let width = encoded_width(value)
  let data = FixedArray::make(width, b'\x00')
  let written = write_vi64_at(data, 0, value)
  proof_assert written == width
  fixed_array_to_bytes(data)
}

///|
/// Returns the value and the offset just past the integer, or `None` when the
/// integer is truncated.
///
/// Draft 22 permits non-minimal (overlong) encodings, so a value that fits in a
/// shorter width is still accepted when the prefix selects a wider width.
pub fn decode_vi64_view(
  input : BytesView,
  offset : Int32,
  limit : Int32,
) -> Vi64Decoded where {
  proof_require: limit <= input.length(),
  proof_ensure: result => vi64_decode_post(input, offset, limit, result),
} {
  if offset < 0 || offset >= limit {
    None
  } else {
    let first = input[offset].to_int()
    let width = decoded_width(first)
    if limit - offset < width {
      None
    } else {
      let init = vi64_initial_code(first, width)
      let mut value = int32_to_uint64(init)
      for i = 1; i < width; i = i + 1 {
        value = value * 256UL + byte_to_uint64(input[offset + i])
      } where {
        proof_invariant: vi64_decode_loop_inv(
          input, offset, limit, width, init, i, value,
        ),
      }
      Some((value, offset + width))
    }
  }
}

///|
/// See `decode_vi64_view` for the truncation and overlong-encoding rules.
pub fn decode_vi64(input : Bytes, offset : Int32, limit : Int32) -> Vi64Decoded {
  decode_vi64_view(input, offset, limit)
}
