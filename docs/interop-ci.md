# Draft 22 相互接続と CI

## 固定 relay と CI の範囲

interop の relay は Draft 22 対応の aiomoqt を Docker image digest で固定する（既定値は `scripts/lib/interop-relay.sh`）。CI とローカルの `scripts/check-interop.sh` / `scripts/check-interop-dual.sh` は同じ image を使う。relay container は host networking で起動し、要求された UDP port を 127.0.0.1 に直接 bind する（Docker の UDP port mapping は使わない）。並行して実行する script は互いに異なる port を使う必要がある（CI は interop script に `MOQ_INTEROP_PORT` 4443/4444 を設定し、leak 検査は既定値 4446/4447（`MOQ_LEAK_CHECK_PORT` / `MOQ_BROWSER_LEAK_CHECK_PORT`）を使う）。relay は子プロセスとして起動し、終了時に停止する。

`scripts/lib/interop-relay.sh` が relay の起動と停止を担う。stream ring は 8 MiB に上げる。これは 2 MiB Object を一つの stream write で送るためであり、MoQ の Object 長の上限ではない。

固定 relay は次を実装する。

- 同じ namespace を広告する publisher が残っている間、namespace を保持する。
- upstream FETCH の group と object の範囲を保持する。
- `RENDEZVOUS_TIMEOUT` を解釈し、期限まで publisher を待つ。
- raw QUIC と WebTransport を同じ UDP port で ALPN により振り分ける。

このため `publish-namespace-multi-publisher-retention` と `rendezvous-timeout` を含む、対応する moq-interop-runner client scenario をすべて CI で実行する。

この repo の native `relay_server` は raw QUIC と WebTransport (HTTP/3) 向けに Draft 22 リレー機能（upstream FETCH を含む）を提供する。protocol / session の interop は引き続き固定 aiomoqt relay で確認し、native relay 単体は `scripts/check-relay.sh`（raw QUIC）と `scripts/check-relay-webtransport.sh`（Playwright Chromium の WebTransport と native `track_probe` の WebTransport）で確認する。対応範囲は [relay notes](native-relay.md) を参照する。

## シナリオ

対応する scenario の identifier の正本は `moon run src/cmd/track_probe -- --list` で確認する。

runner interface と CLI/TAP の詳細、手動確認手順は [interop runner notes](interop-runner.md) を参照する。

## moq-interop-runner クライアント

`scripts/check-interop.sh` は固定 relay に対して、対応する scenario をすべて raw QUIC (`RELAY_URL=moqt://...`) と WebTransport over HTTP/3 (`RELAY_URL=https://...`) の両方で実行し、各 log の TAP header、test point、metadata、revisioned test の `test_spec_revision` を確認する。raw QUIC の loop は `moqt_version`、`transport`（`quic`）、`alpn`（`moqt-22`）を、WebTransport の loop は `moqt_version`、`transport`（`webtransport-h3`）、`alpn`（`h3`）、`webtransport_protocol`（`moqt-22`）、Initial Destination Connection ID を確認する。interop client mode は `src/interop_runner` パッケージに実装され、`src/cmd/track_probe` が interop mode を委譲して起動する（通常の probe サブコマンドは `src/cmd/track_probe` が実装する）。`https://` URL を受け付けると ALPN `h3` で接続し、`WT-Protocol` で `moqt-22` を交渉し、SETUP から PATH / AUTHORITY を除く。`moqt://` は従来どおり raw QUIC を使う。

Runner 互換の Docker image は repository root から build する。

~~~sh
docker build -f docker/interop-client.Dockerfile -t moq-mbt-interop-client:latest .
docker run --rm moq-mbt-interop-client:latest --list
docker run --rm \
  -e RELAY_URL=moqt://relay:4443/interop \
  -e TESTCASE=setup-only \
  -e TLS_DISABLE_VERIFY=1 \
  moq-mbt-interop-client:latest
~~~

image は `ghcr.io/ojii3/moq-mbt-interop-client` として `main` への push で `:latest`、release tag では対応する MOQT draft を接頭辞にした tag（例: `draft22-v0.12.0`）で公開される。relay の hostname は container の Docker network から到達できる必要がある。Native image は `docker/openssl.cnf` で TLS key share を `secp384r1` 優先にし、X25519 のみの ClientHello を拒否する relay（`cdn.moq.dev`）とも接続できるようにする。

## ローカル実行の前提

実行コマンドは [README](../README.md#testing) を参照する。interop script は Docker daemon と `docker` CLI を必要とする。relay image は初回に pull する。`MOQ_INTEROP_PORT` で relay が 127.0.0.1 で待ち受ける UDP port を変更でき、`MOQ_INTEROP_RELAY_IMAGE` で image を差し替えられる。host networking には Linux の Docker Engine（または host networking を有効にした Docker Desktop）が必要で、relay は host の IPv4 loopback 127.0.0.1 でのみ到達できる。同じ port で実行中の relay がある場合は終了してから実行する。

## 接続先と参照実装

~~~sh
nix develop -c moon run --release --target native src/cmd/setup_probe -- \
  relay.example.com 443 /moq
~~~

引数はホスト、ポート、MoQ URI の path と query。クライアントは `protocol.alpn_for(Draft22)` が返す ALPN `moqt-22` だけを提示し、QUIC DATAGRAM の交渉を確認してから SETUP を送る。Native QUIC 用の PATH、AUTHORITY、MOQT_IMPLEMENTATION を含める。MOQT_IMPLEMENTATION は `protocol.implementation_name_bytes` が `moon.mod` の version と同期した `protocol.implementation_version` から組み立てる。接続から相手の SETUP 受信までの期限は 10 秒。相手の SETUP 受信と自分の SETUP の ACK を待ってから接続を終了する。証明書検証の CLI オプションは [README](../README.md#native-probes) を参照する。自己署名 relay の fingerprint を HTTP で配布する場合は [interop runner notes](interop-runner.md) と [relay notes](native-relay.md) を参照する。
