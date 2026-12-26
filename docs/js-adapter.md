# JavaScript adapter boundary

The JavaScript-only adapter lives in `src/js_adapter` and is published as
`OJII3/moq-mbt/js_adapter`. Its package supports only the `js` target. The
native MsQuic transport and command packages remain native-only, while
`protocol` and `session` stay independent of JavaScript packages.

The JavaScript FFI stays primitive: it parses URLs and exposes browser API
objects and statuses. URL admission, `moqt:` to `https:` translation, API
availability decisions, error messages, and backpressure handling live in
MoonBit. Public API, configuration, error types, URL validation, and
backpressure behavior are documented in
[`src/js_adapter/README.md`](../src/js_adapter/README.md).

The WebTransport subprotocol string `moqt-22` comes from
`protocol.alpn_for(Draft22)` and the implementation name comes from
`protocol.implementation_name_bytes`; the adapter does not define its own
version constants.

On MoonBit's JavaScript backend, `Bytes` and `Uint8Array` share the same
representation. The adapter conversions therefore create aliases, not copies.
A Uint8Array view carries its own `byteOffset` and `byteLength`; converting the
view preserves that extent. Do not replace the view with its full backing
ArrayBuffer. Treat received views as borrowed while the JavaScript producer may
reuse or mutate their storage. Copy bytes before retaining them across async
work or handing them to code that assumes immutable ownership.
