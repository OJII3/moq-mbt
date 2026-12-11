name = "OJII3/moq-mbt"

version = "0.5.1"

readme = "README.md"

repository = "https://github.com/OJII3/moq-mbt"

license = "MIT"

keywords = [ "moq", "quic", "webtransport", "media" ]

description = "Media over QUIC (MoQ) Transport implementation in MoonBit"

source = "src"

preferred_target = "native"

// Keep every compiler warning enabled and fix warnings in code. The proof-only
// loop lints stay off because they also apply to test and runtime loops outside
// the verified core. `pub_struct_all_private` stays off because public handles
// such as `ClientSession` are intentionally opaque: callers must go through the
// methods, so every field is private.

warnings = "+all-missing_invariant-missing_reasoning-pub_struct_all_private"

import {
  "mizchi/js_core@0.13.1",
  "mizchi/js_web@0.13.2",
  "mizchi/js_builtin@0.13.1",
}
