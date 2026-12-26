///|
/// Return a new array containing the values in ascending signed order. The
/// input array is not modified.
pub fn sorted_int64s(values : Array[Int64]) -> Array[Int64] {
  let sorted = values.copy()
  sorted.sort_by(fn(a, b) { if a < b { -1 } else if a > b { 1 } else { 0 } })
  sorted
}
