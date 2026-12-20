///|
/// Start group for Draft 22 §9.20.9 `RelativeStart(groups_back)`:
/// `largest_group + 1 - groups_back`, clamped to `[0, 2^64 - 1]`.
pub fn relative_start_group(
  largest_group : UInt64,
  groups_back : UInt64,
) -> UInt64 where {
  proof_ensure: result => {
    relative_start_group_post(largest_group, groups_back, result)
  },
} {
  if largest_group == 0xffffffffffffffffUL {
    if groups_back == 0UL {
      0xffffffffffffffffUL
    } else {
      largest_group - (groups_back - 1UL)
    }
  } else {
    let next = largest_group + 1UL
    if groups_back >= next {
      0UL
    } else {
      next - groups_back
    }
  }
}
