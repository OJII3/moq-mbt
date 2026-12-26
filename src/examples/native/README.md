# Native publish / subscribe example

`main.mbt` is a minimal Draft 22 client built on the blocking `NativeClient`
facade (`NativeClient::open` and `client.operations()`). The facade internally
creates the transport with `Connection::connect` and `Session::new`, drives a
`QuicSessionDriver`, waits for the handshake, and pumps transport events and
backpressure, so the example only handles session notices and operations. It
sends one Object and `PUBLISH_DONE` in publish mode, or subscribes and prints
received Objects.

Start a Draft 22 relay first (for example `src/cmd/moq_relay` as shown in the
top-level [README](../../../README.mbt.md)), then run from the repository root:

```sh
moon run --target native src/examples/native -- \
  subscribe 127.0.0.1 4443 /interop my-namespace track0 --insecure
moon run --target native src/examples/native -- \
  publish 127.0.0.1 4443 /interop my-namespace track0 --insecure
```

The example is compiled by `moon check --target native --deny-warn` in CI. Use
`src/cmd/track_probe` for the full probe suite and `src/examples/browser` for
the browser WebTransport sample.
