# Project Agents.md Guide

This is a [MoonBit](https://docs.moonbitlang.com) project.

You can browse and install extra skills here:
<https://github.com/moonbitlang/skills>

## Project Structure

- MoonBit packages are organized per directory; each directory contains a
  `moon.pkg` file listing its dependencies. Each package has its files and
  blackbox test files (ending in `_test.mbt`) and whitebox test files (ending in
  `_wbtest.mbt`).

- In the toplevel directory, there is a `moon.mod` file listing module
  metadata.

## Coding convention

- MoonBit code is organized in block style, each block is separated by `///|`,
  the order of each block is irrelevant. In some refactorings, you can process
  block by block independently.

- Try to keep deprecated blocks in file called `deprecated.mbt` in each
  directory.

## Breaking changes and deprecations

- Announce every user-visible breaking change in `CHANGELOG.md` with the old
  and new API, the migration path, and the affected package.
- Keep `moon.mod` `version` and `protocol/version.mbt` `implementation_version`
  in sync. `scripts/check-version-sync.sh` verifies this in CI; do not hardcode
  the version or `product/version` implementation names outside
  `protocol/version.mbt`.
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

## Tooling

- `moon fmt` is used to format your code properly.

- `moon ide` provides project navigation helpers like `peek-def`, `outline`, and
  `find-references`. See $moonbit-agent-guide for details.

- `moon info` is used to update the generated interface of the package, each
  package has a generated interface file `.mbti`, it is a brief formal
  description of the package. If nothing in `.mbti` changes, this means your
  change does not bring the visible changes to the external package users, it is
  typically a safe refactoring.

- In the last step, run `moon info && moon fmt` to update the interface and
  format the code. Check the diffs of `.mbti` file to see if the changes are
  expected.

- Run `moon test` to check tests pass. MoonBit supports snapshot testing; when
  changes affect outputs, run `moon test --update` to refresh snapshots.

- Prefer `assert_eq` or `assert_true(pattern is Pattern(...))` for results that
  are stable or very unlikely to change. For snapshot tests that record
  structured debugging output, derive `Debug` and use `debug_inspect`, rather
  than deriving `Show` for debugging. For solid, well-defined results (e.g.
  scientific computations), prefer assertion tests. You can use
  `moon coverage analyze > uncovered.log` to see which parts of your code are
  not covered by tests.
