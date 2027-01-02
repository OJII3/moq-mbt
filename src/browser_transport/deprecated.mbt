///|
/// Deprecated: use `@session.setup_for_webtransport` instead. Removed in 0.17.0.
#deprecated("Use @session.setup_for_webtransport instead; removed in 0.17.0.")
#warnings("-missing_doc")
pub fn setup_for_webtransport(setup : @protocol.Setup) -> @protocol.Setup {
  @session.setup_for_webtransport(setup)
}
