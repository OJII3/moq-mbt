///|
/// Direction of a QUIC or WebTransport stream. This is the canonical type
/// re-exported by the transport, session, and HTTP/3 packages.
#warnings("-missing_doc")
#derive(Debug, Eq)
#non_exhaustive
pub(all) enum StreamDirection {
  Unidirectional
  Bidirectional
}

///|
pub extend StreamDirection with @moonbitlang/core/debug.Debug::{to_repr}

///|
pub extend StreamDirection with Eq::{equal, not_equal}
