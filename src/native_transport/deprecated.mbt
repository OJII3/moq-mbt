///|
/// Deprecated: use `NativeClient::connect` instead. Removed in 0.16.0.
#deprecated("Use NativeClient::connect instead; removed in 0.16.0.")
#warnings("-missing_doc")
pub fn NativeClient::open(
  host : String,
  port : Int32,
  setup : @protocol.Setup,
  trust~ : Trust = System,
  transport_config~ : TransportConfig = TransportConfig::default(),
  session_config~ : @session.SessionConfig = @session.SessionConfig::default(),
  driver_config~ : @driver.SessionDriverConfig = @driver.SessionDriverConfig::default(),
  handshake_timeout_ms~ : UInt64 = 10000UL,
  clock~ : () -> UInt64 = fn() { monotonic_now_ms() },
) -> Result[NativeClient[Connection], NativeClientError] {
  NativeClient::connect(
    host,
    port,
    setup,
    trust~,
    transport_config~,
    session_config~,
    driver_config~,
    handshake_timeout_ms=Some(handshake_timeout_ms),
    clock~,
  )
}
