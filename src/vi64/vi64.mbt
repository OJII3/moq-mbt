///|
#proof_pure
fn pow128(n : Int32) -> UInt64 {
  if n <= 0 {
    1UL
  } else if n == 1 {
    128UL
  } else if n == 2 {
    16384UL
  } else if n == 3 {
    2097152UL
  } else if n == 4 {
    268435456UL
  } else if n == 5 {
    34359738368UL
  } else if n == 6 {
    4398046511104UL
  } else if n == 7 {
    562949953421312UL
  } else if n == 8 {
    72057594037927936UL
  } else {
    9223372036854775808UL
  }
}

///|
/// Number of bytes the Draft 22 vi64 width loop assigns to `value`.
pub fn encoded_width(
  value : UInt64,
) -> Int32 where {
  proof_ensure: result => encoded_width_post(value, result),
} {
  let mut result = 1
  for width = 1; width < 9; {
    if value >= pow128(width) {
      result = width + 1
    }
    continue width + 1
  } nobreak {
    result
  } where {
    proof_invariant: encoded_width_loop_inv(value, width, result),
  }
}

///|
/// Number of bytes the Draft 22 vi64 decoder consumes for a first byte.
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
/// Number of bytes as a plain Int32.
pub fn Vi64Width::to_int(self : Vi64Width) -> Int32 {
  self.value
}

///|
/// Width of the shortest encoding of `value` as a validated width.
pub fn encoded_width_of(value : UInt64) -> Vi64Width {
  { value: encoded_width(value), }
}

///|
/// Decoded width selected by `first` as a validated width.
pub fn decoded_width_of(first : Int32) -> Vi64Width {
  { value: decoded_width(first), }
}

///|
/// Write the shortest encoding of `value` into `data` at `offset` and return
/// the number of bytes written. The caller must provide room for
/// `encoded_width(value)` bytes.
pub fn write_vi64_at(
  data : FixedArray[Byte],
  offset : Int32,
  value : UInt64,
) -> Int32 {
  let width = encoded_width(value)
  match width {
    1 => data[offset] = value.to_byte()
    2 => {
      data[offset] = (0x80UL | (value >> 8)).to_byte()
      data[offset + 1] = value.to_byte()
    }
    3 => {
      data[offset] = (0xc0UL | (value >> 16)).to_byte()
      data[offset + 1] = (value >> 8).to_byte()
      data[offset + 2] = value.to_byte()
    }
    4 => {
      data[offset] = (0xe0UL | (value >> 24)).to_byte()
      data[offset + 1] = (value >> 16).to_byte()
      data[offset + 2] = (value >> 8).to_byte()
      data[offset + 3] = value.to_byte()
    }
    _ => {
      for i = width - 1; i > 0; i = i - 1 {
        data[offset + i] = (value >> (8 * (width - 1 - i))).to_byte()
      }
      data[offset] = if width == 9 {
        0xff
      } else {
        let prefix = (0xff << (9 - width)) & 0xff
        (prefix | (value >> (8 * (width - 1))).to_int()).to_byte()
      }
    }
  }
  width
}

///|
/// Encode `value` with the Draft 22 variable-length prefix form. The shortest
/// width is always chosen.
#trust_unsafe
pub fn encode_vi64(value : UInt64) -> Bytes {
  let width = encoded_width(value)
  let data = FixedArray::make(width, b'\x00')
  ignore(write_vi64_at(data, 0, value))
  data.unsafe_reinterpret_as_bytes()
}

///|
/// Decode one vi64 from `input` starting at `offset` and stopping at `end`.
/// Returns the value and the offset just past the integer, or `None` when the
/// integer is truncated.
///
/// Draft 22 permits non-minimal (overlong) encodings, so a value that fits in a
/// shorter width is still accepted when the prefix selects a wider width.
pub fn decode_vi64_view(
  input : BytesView,
  offset : Int32,
  end : Int32,
) -> (UInt64, Int32)? {
  if offset < 0 || offset >= end {
    return None
  }
  let first = input[offset].to_int()
  let width = decoded_width(first)
  if end - offset < width {
    return None
  }
  let mut value = (first & (0xff >> width)).to_uint64()
  for i = 1; i < width; i = i + 1 {
    value = (value << 8) | input[offset + i].to_uint64()
  }
  Some((value, offset + width))
}

///|
/// Decode one vi64 from `input` starting at `offset` and stopping at `end`.
/// See `decode_vi64_view` for the overlong-encoding rule.
pub fn decode_vi64(
  input : Bytes,
  offset : Int32,
  end : Int32,
) -> (UInt64, Int32)? {
  decode_vi64_view(input, offset, end)
}
