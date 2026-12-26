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

シナリオの詳細、37 個の identifier 一覧、runner interface と CLI/TAP の詳細、手動確認手順、probe の動作は [interop-local.md](interop-local.md) を参照する。

## moq-interop-runner クライアント

`track_probe` の test client interface、TAP diagnostics、CLI と環境変数の仕様は [interop-local.md](interop-local.md) を参照する。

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

手動での relay / publish / subscribe の例、`track_probe` の全コマンドと引数、fetch / late-join の詳細、リーク検査、ブラウザ WebTransport の手動検証と証明書 pin、probe の payload / ACK / PUBLISH_DONE の動作は [interop-local.md](interop-local.md) を参照する。

## 接続先と参照実装

~~~sh
nix develop -c moon run --release --target native src/cmd/setup_probe -- \
  relay.example.com 443 /moq
~~~

引数はホスト、ポート、MoQ URI の path と query。クライアントは `protocol.alpn_for(Draft22)` が返す ALPN `moqt-22` だけを提示し、QUIC DATAGRAM の交渉を確認してから SETUP を送る。Native QUIC 用の PATH、AUTHORITY、MOQT_IMPLEMENTATION を含める。MOQT_IMPLEMENTATION は `protocol.implementation_name_bytes` が `moon.mod` の version と同期した `protocol.implementation_version` から組み立てる。接続から相手の SETUP 受信までの期限は 10 秒。相手の SETUP 受信と自分の SETUP の ACK を待ってから接続を終了する。証明書検証は既定で有効。

## API とリソースの範囲

`ClientHandshake` / `ServerHandshake` は I/O、時計、スレッドを持たない。バージョンは生成時に明示し、`new` は SETUP のエンコード失敗や検証失敗を `HandshakeError` として返す。受信 SETUP の保持は既定 1 MiB（`SessionConfig::control_stream_buffer_limit` と同じ上限で、`buffer_limit` 引数で変更可能）に制限し、完了時に保持領域を解放する。SETUP の受信検証は `session/setup_handshake.mbt` に共通化する。エラー後は呼び出し元が `HandshakeError::close_code()` の close code で接続を終了し、ハンドシェイクを破棄する。`SessionError::protocol_close_code()` はピアのプロトコル違反由来のエラーだけに close code を返し、ローカル API の誤用・encoding 失敗・stream 単位の失敗は `None` を返す。

MsQuic の callback は C のメモリだけを操作し、受信データをキューにコピーする。MoonBit の割り当ては呼び出し元がイベントを取り出す際に行う。stream 送信 buffer は `SEND_COMPLETE` まで保持し、そのイベントは QUIC ACK / cancel を示す。Datagram buffer は最終送信状態まで保持し、`DatagramSendStateChanged` は送信、喪失、ack、cancel を区別する。acknowledged は QUIC 層の確認であり、アプリケーションの配送確認ではない。

受信イベント・ローカル送信・Datagram 送信の上限、ストリーム上限、タイムアウトは `TransportConfig` で設定する（既定は受信 1 MiB / 256 件、再開しきい値 512 KiB / 128 件、ローカル stream 表 64、active incoming / outgoing 64、peer bidi / unidi 64、handshake 10 s、idle 30 s、datagram send 64、`close_timeout_ms = 1000`）。受信イベントが上限に達すると adapter は該当 stream の受信 callback を停止し、アプリケーションが event を取り出して `resume_queued_events` / `resume_queued_bytes` 以下になった時点で再開する。接続全体は停止しない。単一の receive callback が上限を超える分は、その callback の範囲で一時的に保持する。ストリーム上限や active stream 上限に達した peer stream は `Event::StreamDropped` でその stream だけを閉じ、上限超過を暗黙のデータ破棄として扱わない。上限値の根拠は `TransportConfig` のフィールドコメントを参照する。

track_probe は一度に一つの track を publish または subscribe し、各 Group に一つの Subgroup stream を開く。session API は複数の track request と複数の Object stream を管理する。`transport.Connection` の操作は単一の呼び出し元から直列に行い、終了時には `close()` を呼ぶ（同期待ちは通常 shutdown と強制 shutdown を各 `TransportConfig::close_timeout_ms` で上限づけ、最大 2×）。イベントループでは `begin_close()` / `poll_close()` を使う。自動 finalizer はない。Native executable は -lmsquic -lpthread を link する。
