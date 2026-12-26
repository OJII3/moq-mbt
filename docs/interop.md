# Draft 22 相互接続

## 固定 relay と CI の範囲

interop の relay は Draft 22 対応の aiomoqt を Docker image digest で固定する（既定値は `scripts/interop-relay.sh`）。CI とローカルの `scripts/check-interop.sh` / `scripts/check-interop-dual.sh` は同じ image を使う。relay は子プロセスとして起動し、終了時に停止する。Docker の UDP port mapping は loopback に限る。

`scripts/interop-relay.sh` が relay の起動と停止を担う。stream ring は 8 MiB に上げる。これは 2 MiB Object を一つの stream write で送るためであり、MoQ の Object 長の上限ではない。

CI の実 relay checks は Native QUIC の複数 Group/Object publish/subscribe、2 MiB Object の分割送信、同一 track への 3 subscriber fan-out、Browser WebTransport と raw QUIC の Draft 22 SETUP、証明書 pin の拒否、Native/Browser 双方向 publish/subscribe と 2 MiB Object、browser の Object Datagram 受信、Native `REQUEST_UPDATE` と独立 track の継続、Datagram / Subgroup 混在配送、standalone FETCH の group/object offset、late join を確認する。

固定 relay は次を実装する。

- 同じ namespace を広告する publisher が残っている間、namespace を保持する。
- upstream FETCH の group と object の範囲を保持する。
- `RENDEZVOUS_TIMEOUT` を解釈し、期限まで publisher を待つ。
- raw QUIC と WebTransport を同じ UDP port で ALPN により振り分ける。

このため `publish-namespace-multi-publisher-retention` と `rendezvous-timeout` を含む、対応する 37 個の moq-interop-runner client scenario をすべて CI で実行する。

この repo の native `moq_relay` は raw QUIC 向けに Draft 22 リレー機能（upstream FETCH を含む）を提供する。Browser WebTransport を含む固定 interop は引き続き aiomoqt relay を使い、native relay 単体は `scripts/check-relay.sh` で確認する。対応範囲は [relay notes](relay.md) を参照する。

## シナリオ

対応する scenario は 37 個で、control-plane 14 個と data-plane 23 個（`data-subgroup-basic`、`fetch`、`fetch-descending`、`fetch-error-recovery`、`join` の 5 個と、16 field の MoQT Test tuple を使う 18 個の `moq-test-*` vector）からなる。identifier の正本は `moon run src/cmd/track_probe -- --list` で確認する。

runner interface と CLI/TAP の詳細、手動確認手順は [interop-local.md](interop-local.md) を参照する。

## moq-interop-runner クライアント

`scripts/check-interop.sh` は固定 relay に対して、この 37 個をすべて実行し、各 log の TAP header、test point、metadata、revisioned test の `test_spec_revision` を確認する。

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

image は `ghcr.io/ojii3/moq-mbt-interop-client` として `main` への push で `:latest`、release tag では対応する MOQT draft を接頭辞にした tag（例: `draft22-v0.8.0`）で公開される。relay の hostname は container の Docker network から到達できる必要がある。Native image は `docker/openssl.cnf` で TLS key share を `secp384r1` 優先にし、X25519 のみの ClientHello を拒否する relay（`cdn.moq.dev`）とも接続できるようにする。

## ローカルで再現する

~~~sh
nix develop -c moon test
nix develop -c moon check --target js --deny-warn src/js_adapter
nix develop -c moon check --target wasm-gc --deny-warn src/protocol src/session
nix develop -c moon test --target wasm-gc src/protocol src/session
nix develop -c moon test --target js src/protocol src/session src/js_adapter
nix develop -c bash scripts/check-relay.sh
nix develop -c bash scripts/check-interop.sh
nix develop -c npm ci
nix develop -c bash scripts/check-interop-dual.sh
nix develop -c bash scripts/check-native-leaks.sh
nix develop -c bash scripts/check-browser-leaks.sh
~~~

interop script は Docker daemon と `docker` CLI を必要とする。relay image は初回に pull する。`MOQ_INTEROP_PORT` で host の UDP port を変更でき、`MOQ_INTEROP_RELAY_IMAGE` で image を差し替えられる。実行中の relay がある場合は終了してから実行する。Native QUIC の証明書検証失敗を確認したあと、自己署名証明書の検証を loopback probe に限って無効にする。

## 接続先と参照実装

~~~sh
nix develop -c moon run --release --target native src/cmd/setup_probe -- \
  relay.example.com 443 /moq
~~~

引数はホスト、ポート、MoQ URI の path と query。クライアントは `protocol.alpn_for(Draft22)` が返す ALPN `moqt-22` だけを提示し、QUIC DATAGRAM の交渉を確認してから SETUP を送る。Native QUIC 用の PATH、AUTHORITY、MOQT_IMPLEMENTATION を含める。MOQT_IMPLEMENTATION は `protocol.implementation_name_bytes` が `moon.mod` の version と同期した `protocol.implementation_version` から組み立てる。接続から相手の SETUP 受信までの期限は 10 秒。相手の SETUP 受信と自分の SETUP の ACK を待ってから接続を終了する。証明書検証は既定で有効。
