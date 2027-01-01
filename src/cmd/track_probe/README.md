# cmd/track_probe

Native probe CLI for Draft 22 publish/subscribe, lifecycle, namespace, datagram, FETCH, late-join, and the `moq-interop-runner` test client.

```sh
moon run src/cmd/track_probe -- publish HOST PORT PATH NAMESPACE TRACK GROUPS OBJECTS_PER_GROUP [TLS]
moon run src/cmd/track_probe -- subscribe HOST PORT PATH NAMESPACE TRACK GROUPS OBJECTS_PER_GROUP [TLS]
moon run src/cmd/track_probe -- lifecycle|namespace|datagram-smoke HOST PORT PATH [TLS]
moon run src/cmd/track_probe -- fetch HOST PORT PATH NAMESPACE TRACK START_GROUP START_OBJECT END_GROUP END_OBJECT OBJECTS_PER_GROUP [TLS]
moon run src/cmd/track_probe -- late-join HOST PORT PATH NAMESPACE TRACK [TLS]
moon run src/cmd/track_probe -- --list
```

The normal probe subcommands (`publish`, `subscribe`, `lifecycle`, `namespace`, `datagram-smoke`, `fetch`, `late-join`) are implemented in this package, which has no public API. The interop client mode (`--list`, `--relay`, `--test`, `RELAY_URL` / `TESTCASE`) is implemented in `src/interop_runner` and delegated by this CLI.
TLS options: `--tls-disable-verify`, `--tls-root=PATH`, `--tls-fingerprint=HEX`, `--tls-system-roots=true|false`.
See `docs/interop-runner.md` and the root README for details.

Target: `native` only. Depends on `driver`, `interop_fixture`, `interop_runner`, `native_transport`, `protocol`, and `session`.
