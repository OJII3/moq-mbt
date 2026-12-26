# Native publish / subscribe example

`main.mbt` is a minimal Draft 22 client built on the blocking `NativeClient`
facade. It sends one Object and `PUBLISH_DONE` in publish mode, or subscribes
and prints received Objects. Run it against a Draft 22 relay as shown in the
top-level [README](../../../README.mbt.md#native-publishsubscribe-example).

The example is compiled by `moon check --target native --deny-warn` in CI. Use
`src/cmd/track_probe` for the full probe suite and `src/examples/browser` for
the browser WebTransport sample.
