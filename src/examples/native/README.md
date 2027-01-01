# examples/native

Minimal compile-checked Draft 22 client built on the blocking `native_transport.NativeClient` facade. It publishes one Object and one `PUBLISH_DONE`, or subscribes and prints received Objects.

Run commands and TLS trust options are in the [root README](../../../README.md#native-publishsubscribe-example).

Target: `native` only. Depends on `native_transport`, `protocol`, and `session`.
