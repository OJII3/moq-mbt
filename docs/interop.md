# Draft 22 相互接続と検証

## 固定 relay と CI の範囲

- interop の relay は Draft 22 対応の aiomoqt を Docker image digest で固定する（既定値は `scripts/lib/interop-relay.sh`、`MOQ_INTEROP_RELAY_IMAGE` で差し替え可能）。relay container は host networking で起動し、`MOQ_INTEROP_PORT`（既定 `4443`）の UDP port を 127.0.0.1 に直接 bind する（Docker の UDP port mapping は使わない）。
- `scripts/lib/interop-relay.sh` は固定 relay の stream ring を 8 MiB に上げる。これは 2 MiB Object を 1 回の stream write で送るためであり、MoQ の Object 長の上限ではない。
- interop script は Docker daemon と `docker` CLI を必要とし、relay image を初回に pull する。Linux の Docker Engine（または host networking を有効にした Docker Desktop）が必要で、relay は host の IPv4 loopback 127.0.0.1 でのみ到達できる。同じ port で実行中の relay がある場合は終了してから実行する。
- 並行実行する script は互いに異なる port を使う。CI は `MOQ_INTEROP_PORT` 4443/4444、leak 検査は既定値 4446/4447（`MOQ_LEAK_CHECK_PORT` / `MOQ_BROWSER_LEAK_CHECK_PORT`）を使う。
- `scripts/check-interop.sh` は固定 relay に対して対応 scenario を raw QUIC（`moqt://`）と WebTransport over HTTP/3（`https://`）の両方で実行する。固定 relay は namespace 保持、upstream FETCH の範囲保持、`RENDEZVOUS_TIMEOUT`、同一 UDP port での ALPN 振り分けを実装するため、`publish-namespace-multi-publisher-retention` と `rendezvous-timeout` を含む対応 scenario を CI で実行する。
- 対応 scenario の identifier の正本は `moon run src/cmd/track_probe -- --list`。native `relay_server` の単体確認は `scripts/check-relay.sh`（raw QUIC）と `scripts/check-relay-webtransport.sh`（Playwright Chromium と native probe の WebTransport）。

## Runner インターフェース

`src/cmd/track_probe` は moq-interop-runner の test client interface を兼ねる（interop mode は `src/interop_runner` に委譲）。`--list` で identifier を出力し、`--test ID` で 1 件実行する。結果は TAP version 14 と YAML diagnostics で stdout に書き、verbose の進捗は stderr にだけ書く。

環境変数 `RELAY_URL`、`TESTCASE`、`TLS_ROOT`、`TLS_FINGERPRINT`、`TLS_SYSTEM_ROOTS`、`TLS_DISABLE_VERIFY`、`VERBOSE` と CLI フラグ `--relay`、`--test`、`--tls-root=PATH`（反復）、`--tls-fingerprint=HEX`（反復、SHA-256）、`--tls-system-roots=true|false`、`--tls-disable-verify`、`-v`/`--verbose` を受け付ける。`TLS_ROOT` と `TLS_FINGERPRINT` はカンマ区切りの一覧で CLI の指定に追記される。空の `TESTCASE` と `RELAY_URL` は未設定として扱う。信頼設定フラグの排他規則は [README](../README.md#native-probes) を正本とする。

`RELAY_URL` は `moqt://`（raw QUIC、ALPN `moqt-22`）と `https://`（WebTransport over HTTP/3、TLS ALPN `h3`、`WT-Protocol` で `moqt-22`）を受け付ける。relay URL の欠落・不正・未対応 scheme は exit code 1、未対応 test は TAP の `SKIP` を出して exit code 127、CLI や信頼設定の検証エラーは整形済みメッセージと exit code 2 で終わる。

## Docker image

Runner 互換の Docker image は repository root から build する。

~~~sh
docker build -f docker/interop-client.Dockerfile -t moq-mbt-interop-client:latest .
docker run --rm moq-mbt-interop-client:latest --list
docker run --rm \
  -e RELAY_URL=moqt://relay:4443/interop -e TESTCASE=setup-only -e TLS_DISABLE_VERIFY=1 \
  moq-mbt-interop-client:latest
~~~

image は `ghcr.io/ojii3/moq-mbt-interop-client` として `main` への push で `:latest`、release tag では対応する MOQT draft を接頭辞にした tag（例: `draft22-v0.12.0`）で公開される。relay の hostname は container の Docker network から到達できる必要がある。Native image は `docker/openssl.cnf` で TLS key share を `secp384r1` 優先にし、X25519 のみの ClientHello を拒否する relay（`cdn.moq.dev`）とも接続できるようにする。

## 手動での relay / publish / subscribe

~~~sh
nix develop -c scripts/serve-interop-relay.sh

nix develop -c moon run --release --target native src/cmd/track_probe -- \
  publish 127.0.0.1 4443 /interop interop multi-object 2 2 --tls-disable-verify
nix develop -c moon run --release --target native src/cmd/track_probe -- \
  subscribe 127.0.0.1 4443 /interop interop multi-object 2 2 --tls-disable-verify
~~~

probe サブコマンドの引数とオプションは `src/cmd/track_probe/main.mbt` の `probe_usage()` を正本とする（不正な引数で stderr に出力して exit code 2。`--help` は interop client の usage に回る）。loopback の自己署名 relay では `--web-http-listen` の `GET /certificate.sha256` から fingerprint を取得して pin できる（[relay notes](native-relay.md)）。

~~~sh
FP=$(curl -fsS http://127.0.0.1:8080/certificate.sha256)
moon run src/cmd/track_probe -- subscribe 127.0.0.1 4443 /interop my-namespace track0 2 5 --tls-fingerprint="$FP"
TLS_FINGERPRINT="$FP" RELAY_URL=moqt://127.0.0.1:4443/interop moon run src/cmd/track_probe -- --test setup-only
TLS_FINGERPRINT="$FP" RELAY_URL=https://127.0.0.1:4443/ moon run src/cmd/track_probe -- --test setup-only
~~~

## メモリリーク検査

- `scripts/check-native-leaks.sh`: 固定 relay に対して probe を Valgrind で実行し、definite/possible リークで失敗する（Linux のみ）。`MOQ_LEAK_CHECK_PORT`（既定 `4446`）で UDP port を変更できる。
- `scripts/check-browser-leaks.sh`: 固定 relay に対して Playwright Chromium で接続と送受信を繰り返し、GC 後の `WeakRef` 残存や許容範囲を超えるヒープ増加で失敗する。`MOQ_BROWSER_LEAK_CHECK_PORT`（既定 `4447`）で UDP port を変更できる。

## ブラウザ WebTransport の手動確認

`nix develop -c scripts/serve-interop-relay.sh` を実行し、表示される URL と証明書 hash を使う。`WebTransport` の `protocols` に `moqt-22` を指定し、自己署名証明書では表示された SHA-256 hash を `Uint8Array` として `serverCertificateHashes` に渡す（ローカル試験用の pin であり、通常の信頼設定や Origin 検証を無効にしない）。接続成功は `ready` 後に MoQ Draft 22 SETUP を受信するまで確認する。

~~~js
const hash = Uint8Array.from(atob("BASE64_HASH_FROM_SCRIPT"), c => c.charCodeAt(0))
const transport = new WebTransport("https://127.0.0.1:4443/", { protocols: ["moqt-22"], serverCertificateHashes: [{ algorithm: "sha-256", value: hash }] })
await transport.ready
~~~
