name = "OJII3/moq-mbt"

version = "0.13.0"

readme = "README.md"

repository = "https://github.com/OJII3/moq-mbt"

license = "MIT"

keywords = [ "moq", "quic", "webtransport", "media" ]

description = "Media over QUIC (MoQ) Transport implementation in MoonBit"

source = "src"

preferred_target = "native"

// Proof-only loop lints also apply to test and runtime loops outside the
// verified core.

warnings = "+all-missing_invariant-missing_reasoning"

import {
  "mizchi/js_core@0.13.1",
  "mizchi/js_web@0.13.2",
  "mizchi/js_builtin@0.13.1",
}
