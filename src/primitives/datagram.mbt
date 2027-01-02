///|
/// Datagram send capability reported by a transport adapter. Maximum payload
/// length is in bytes.
#derive(Debug, Eq)
pub(all) struct DatagramSendCapability {
  enabled : Bool
  max_length : Int32
}

///|
pub extend DatagramSendCapability with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend DatagramSendCapability with Eq::{equal, not_equal}
