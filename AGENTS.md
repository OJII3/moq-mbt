# Project Agents.md Guide

## Breaking changes and deprecations

- Announce every user-visible breaking change in `CHANGELOG.md` with the old
  and new API, the migration path, and the affected package.
- Keep `moon.mod` `version` and `protocol/version.mbt` `implementation_version`
  in sync. `scripts/check-version-sync.sh` verifies this in CI; do not hardcode
  the version, ALPN, or `product/version` implementation names outside
  `protocol/version.mbt`. Use the product name constants
  (`native_probe_product_name`, `relay_product_name`,
  `native_example_product_name`) with `implementation_name` /
  `implementation_name_bytes`.
- Prefer keeping a deprecated API over removing it immediately. Put deprecated
  blocks in the package's `deprecated.mbt` with `#deprecated("...")` and a
  pointer to the replacement, keep them for at least one minor release, and
  remove them in the release that `CHANGELOG.md` announces.
- Update the generated interfaces with `moon info` (and the JS-only package
  interfaces with `moon check --target js`), then run `moon fmt` and
  `scripts/check-interfaces.sh` so committed `.mbti` files do not drift.
- When changing configuration defaults, document the meaning of zero, units,
  and the rationale in the field comments and in `docs/architecture.md`, and
  cover the new limits in tests.

## Native stub and FFI policy

- Keep native-stub and FFI code, including C stubs such as `msquic.c` and JavaScript FFI, minimal and primitive to avoid future changes in those languages.

- Restrict native and FFI layers to essential low-level operations across language boundaries, including API calls, callbacks, mutex locks, memory ownership management, and event forwarding.

- Implement protocol parsing, session states, business logic, and error handling decisions on the MoonBit side, not in C or JavaScript FFI code.

- Avoid hardcoding operational policies and configuration values such as timeouts, queue limits, and buffer sizes in native or FFI code; pass them from MoonBit instead.
