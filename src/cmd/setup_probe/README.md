# cmd/setup_probe

Native CLI that connects to a Draft 22 MoQ endpoint, negotiates the MoQ version from the ALPN, exchanges SETUP, and reports the peer SETUP and local SETUP acknowledgement.

```sh
moon run src/cmd/setup_probe -- HOST PORT PATH [TLS]
```

`PATH` must be empty or start with `/` or `?`. TLS trust options are documented in the [root README](../../../README.md#native-probes). Invalid options exit with status 2.

Target: `native` only. Depends on `native_transport`, `protocol`, and `session`.
