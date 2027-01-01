///|
/// Return a copy of `setup` without the Native-only PATH and AUTHORITY options.
/// WebTransport carries those values in the CONNECT URL instead, so browser and
/// native WebTransport clients both use this transform.
pub fn setup_for_webtransport(setup : @protocol.Setup) -> @protocol.Setup {
  let options : Array[@protocol.SetupOption] = []
  for option in setup.options {
    if option.kind != @protocol.setup_option_path &&
      option.kind != @protocol.setup_option_authority {
      options.push(option)
    }
  }
  { options, }
}
