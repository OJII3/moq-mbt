# Draft 22 相互接続の runner interface と手動検証

固定 relay と CI の範囲は [interop CI notes](interop-ci.md) を参照する。この文書は手動確認、`track_probe` のコマンド、runner interface の詳細をまとめる。

Playwright Chromium と WebTransport 実装も Nix flake で固定する。workflow は実行時にバージョンをログへ出す。一時 ECDSA P-256 証明書の正しい SHA-256 pin で接続し、誤った pin の拒否を確認する。WebTransport の URL path は `/` とする。

仕様は [Draft 22](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.txt) に固定する。vi64 は QUIC の 62-bit varint と異なり、1〜9 bytes で UInt64 全域を表現する。SETUP の type 0x2f00 は制御ストリームの type も兼ねるので、別のストリームヘッダーを付けない。制御ストリームは SETUP の後も開いたままにする。

## moq-interop-runner クライアントの詳細

interop client mode と共有 probe helper は native-only の `src/interop_runner` パッケージにあり、通常の probe サブコマンド（`publish` / `subscribe` / `lifecycle` / `namespace` / `datagram-smoke` / `fetch` / `late-join`）は `src/cmd/track_probe` が実装する。`src/cmd/track_probe` は `src/interop_runner` に依存して interop mode を委譲する。`track_probe` は [moq-interop-runner](https://github.com/englishm/moq-interop-runner) の test client interface を兼ねる。`--list` で対応する identifier を出力し、各 test case の結果を TAP version 14 と YAML diagnostics で書き出す。`RELAY_URL` / `--relay` は `moqt://`（raw QUIC、ALPN `moqt-22`）と `https://`（WebTransport over HTTP/3、TLS ALPN `h3`、`WT-Protocol` で `moqt-22`）を受け付ける。TAP header は `protocol.implementation_name(protocol.native_probe_product_name)` による実装名と version（`protocol.implementation_version`。`moon.mod` の `version` と同期し、CI の `scripts/check-version-sync.sh` が検証する）、Relay URL、提示する ALPN（`moqt://` では `moqt-22`、`https://` では `h3` と `WT-Protocol`）を示す。diagnostics には `duration_ms`、`implementation_version`、prose specification を持つ test の `test_spec_revision`、session role ごとの negotiated `moqt_version`、`transport`（`quic` / `webtransport-h3`）、交渉された `alpn`、WebTransport の `webtransport_protocol`、QUIC Initial Destination Connection ID、失敗理由を含める。`test_spec_revision` は `subscribe-namespace-lifecycle` と `publish-namespace-multi-publisher-retention` が 1、`data-subgroup-basic` が 2 で、それ以外の old `TEST-CASES.md` の test では省略する。Initial Destination Connection ID は MsQuic の `QUIC_PARAM_CONN_ORIG_DEST_CID`、negotiated ALPN は `QUIC_PARAM_TLS_NEGOTIATED_ALPN` から取得し、取得できない場合は field を省略する。WebTransport ではサーバーの SETTINGS が `SETTINGS_ENABLE_WEBTRANSPORT=1` を示すまで extended CONNECT を送らず、応答の `:status=2xx` と `wt-protocol` を検証する。SETUP は PATH / AUTHORITY オプションを除き、クライアントは `Origin` と `Sec-Webtransport-Http3-Draft02: 1` を送る。

CLI は `--relay`、`--test`、`--tls-root=PATH`（反復）、`--tls-fingerprint=HEX`（反復、SHA-256 の大文字小文字不問）、`--tls-system-roots=true|false`、`--tls-disable-verify`、`-v`/`--verbose` と、環境変数 `RELAY_URL`、`TESTCASE`、`TLS_ROOT`、`TLS_FINGERPRINT`、`TLS_SYSTEM_ROOTS`、`TLS_DISABLE_VERIFY`、`VERBOSE` を受け付ける。`TLS_ROOT` と `TLS_FINGERPRINT` はカンマ区切りの一覧で、CLI の反復指定に追記される。`TLS_SYSTEM_ROOTS` と `--tls-system-roots` は `1`/`0`、`true`/`false`、`yes`/`no`、`on`/`off` を大文字小文字を区別せず受け付け、`--tls-system-roots` は `=` が必須。`TLS_DISABLE_VERIFY` と `VERBOSE` は `1`、`true`、`yes` を大文字小文字を区別せず受け付ける。信頼設定の共有ルール（既定のシステムルート、`--tls-root` 併用時のシステムルート除外、`--tls-fingerprint` と `--tls-disable-verify` の排他、`--tls-system-roots` の単独指定拒否、Linux の MsQuic OpenSSL backend 限定）は [README](../README.md#native-probes) を正本とする。`TLS_ROOT` と `TLS_SYSTEM_ROOTS` の組み合わせも同じ規則で検証される。`--tls-root=` の空パス、32 bytes でない fingerprint、不明なオプションも CLI で拒否する。競合や信頼設定の検証エラーは整形済みメッセージと exit code 2 で終わる。interop client も `--tls-disable-verify` を受け付ける。通常の probe サブコマンドで未知のオプションを渡した場合は usage を出して exit code 2 で終わる。通常の probe サブコマンド（`publish` / `subscribe` / `lifecycle` / `namespace` / `datagram-smoke` / `fetch` / `late-join`）も同じ信頼設定フラグを受け付ける。`system=false` は credential load 中だけプロセス全体の `SSL_CERT_FILE` / `SSL_CERT_DIR` を一時変更するため、同一プロセスで他ライブラリ・他スレッドが並行して OpenSSL のデフォルト trust store を読み込む用途とは併用しないこと。`system=true` は OpenSSL のデフォルトパスに委譲し、そのロード成否自体は検証しない。verbose の進捗は stderr にだけ書き、stdout の TAP を汚さない。空の `TESTCASE` と `RELAY_URL` は未設定として扱うため、runner が `TESTCASE=` を渡す full-suite run でも全 test を実行する。relay URL の欠落や不正、`moqt://` / `https://` 以外の scheme は exit code 1、未対応 test の指定は TAP の `SKIP` を出して exit code 127 で終わる。通常の probe サブコマンドは従来どおり `HOST PORT PATH` の raw QUIC を使い、interop client の `https://` が WebTransport を使う。

## 手動での relay / publish / subscribe

手動確認では2つの terminal を使う。まず relay を起動し、次に publisher と subscriber を起動する。両方に同じ relay、path、namespace、track を指定する。

~~~sh
nix develop -c scripts/serve-interop-relay.sh
~~~

~~~sh
nix develop -c moon run --release --target native src/cmd/track_probe -- \
  publish 127.0.0.1 4443 /interop interop multi-object 2 2 --tls-disable-verify
~~~

~~~sh
nix develop -c moon run --release --target native src/cmd/track_probe -- \
  subscribe 127.0.0.1 4443 /interop interop multi-object 2 2 --tls-disable-verify
~~~

`check-interop.sh` は一時証明書を生成し、relay container を host networking で起動して `MOQ_INTEROP_PORT`（既定値 `4443`）の UDP port を 127.0.0.1 に直接 bind する。自己署名証明書が既定の Native 証明書検証で拒否されることを確認した後、loopback probe に限って `--tls-disable-verify` を使う。終了時に publisher、relay container、一時ファイルを削除する。

loopback の自己署名 relay を検証するときは、relay の HTTP エンドポイントから fingerprint を取得して pin できる。`--web-http-listen` は `src/cmd/relay_server` のオプションで、平文 `GET /certificate.sha256` が 64 文字の小文字 hex を返す（[relay notes](native-relay.md)）。同じ値は PEM 証明書ファイルの DER から `openssl x509 -in cert.pem -outform DER | sha256sum` でも得られる。例えば `--tls-disable-verify` の代わりに次を渡す。

~~~sh
FP=$(curl -fsS http://127.0.0.1:8080/certificate.sha256)
moon run src/cmd/track_probe -- subscribe 127.0.0.1 4443 /interop my-namespace track0 2 5 \
  --tls-fingerprint="$FP"
TLS_FINGERPRINT="$FP" RELAY_URL=moqt://127.0.0.1:4443/interop \
  moon run src/cmd/track_probe -- --test setup-only
TLS_FINGERPRINT="$FP" RELAY_URL=https://127.0.0.1:4443/ \
  moon run src/cmd/track_probe -- --test setup-only
~~~

`TLS_ROOT=cert.pem` で root ファイルを直接指定しても検証できる。信頼設定フラグの排他規則は [README](../README.md#native-probes) を参照する。

## track_probe のコマンド

`HOST PORT PATH` の後ろに operation ごとの引数を続ける。publish / subscribe は `NAMESPACE TRACK GROUPS OBJECTS_PER_GROUP` を取り、`--datagrams` で Object Datagram、`--object-bytes=BYTES` で incremental writer による指定長 payload を送る。publish はさらに `--hold-open`、`--wait-for-start`、`--no-wait-forward`、`--wait-for-fetch`、`--fetch-after-groups=N`、`--fetch-wait-ms=N` を受け付ける。既定では PUBLISH 受理後に peer の最初の forwarding 更新を待ち、forwarding 更新で一時停止・再開する。`--wait-for-start` は PUBLISH 受理後に stdin の改行を待ってから送信を始める（forwarding 更新を待たず、現在の forwarding 状態を使う）。`--no-wait-forward` は forwarding 更新を待たずに PUBLISH 受理後すぐ送信を始める（`REQUEST_UPDATE` を送らない relay 用）。`--wait-for-fetch` は relay FETCH を待つ間 group を止め、`--fetch-wait-ms` は relay が FETCH の残りをローカル cache から返す場合に、publisher が残りの group を送り始めるまでの猶予で、既定値は 10000 ms。

~~~sh
moon run src/cmd/track_probe -- publish 127.0.0.1 4443 /interop my-namespace track0 2 5 --tls-disable-verify
moon run src/cmd/track_probe -- subscribe 127.0.0.1 4443 /interop my-namespace track0 2 5 --tls-disable-verify

# 2 MiB Object を incremental writer で送受信する
moon run src/cmd/track_probe -- publish 127.0.0.1 4443 /interop my-namespace large 1 1 --object-bytes=2097152 --tls-disable-verify
moon run src/cmd/track_probe -- subscribe 127.0.0.1 4443 /interop my-namespace large 1 1 --object-bytes=2097152 --tls-disable-verify

moon run src/cmd/track_probe -- lifecycle 127.0.0.1 4443 /interop --tls-disable-verify
moon run src/cmd/track_probe -- namespace 127.0.0.1 4443 /interop --tls-disable-verify
moon run src/cmd/track_probe -- fetch 127.0.0.1 4443 /interop my-namespace track0 0 0 1 2 2 --tls-disable-verify
moon run src/cmd/track_probe -- late-join 127.0.0.1 4443 /interop my-namespace track0 --tls-disable-verify
moon run src/cmd/track_probe -- datagram-smoke 127.0.0.1 4443 /interop --tls-disable-verify
~~~

`fetch` は `START_GROUP START_OBJECT END_GROUP END_OBJECT OBJECTS_PER_GROUP` を取る。end object の `0` は end group の末尾を意味する。`late-join` は group 1 の live track に参加してから group 0 を FETCH する。対応する publisher は `--wait-for-fetch --fetch-after-groups=1` を使う。CI は publisher が group 0 を送れるよう、先に同じ track へ warm-up subscriber を接続する。

## ネイティブ client のメモリリーク検査

`scripts/check-native-leaks.sh` は固定 relay に対して probe を Valgrind で実行し、definite または possible のリークを検出すると失敗する。Valgrind は Linux でだけ動作する。`MOQ_LEAK_CHECK_PORT`（既定値 `4446`）で host の UDP port を変更できる。

## ブラウザ client のメモリリーク検査

`scripts/check-browser-leaks.sh` は固定 relay に対して Playwright Chromium 上で繰り返し接続と送受信を行い、GC 後に `WeakRef` が残る場合やヒープ増加が許容範囲を超える場合に失敗する。`MOQ_BROWSER_LEAK_CHECK_PORT`（既定値 `4447`）で host の UDP port を変更できる。

## ブラウザ WebTransport 検証

`nix develop -c bash scripts/check-interop-dual.sh` は同じ relay process に raw QUIC と WebTransport の接続を同時に開き、両方で Draft 22 SETUP を確認する。さらに一時 ECDSA P-256 証明書の正しい SHA-256 pin で接続し、誤った pin の拒否と Native/Browser 双方向 publish/subscribe を確認する。各接続と E2E に期限を設定し、失敗時は relay / peer log を出力して子プロセスを終了する。Native probe は loopback の一時自己署名証明書に限り `--tls-disable-verify` を使う。ブラウザ検証の補助は `scripts/lib/interop-webtransport.cjs` と `scripts/lib/interop-browser-e2e.cjs` にあり、check script から呼ばれる。

Browser WebTransport の connect timeout、遅延した open/write、方向ごとの FIN、送信失敗、close 後に保留 I/O が解放されることは `src/browser_transport/webtransport_test.mbt` の fake-transport tests で決定的に確認する。`check-interop-dual.sh` は Datagram の単独 probe と、Datagram / Subgroup の混在配送を別々に確認する。Sans-I/O tests は peer-side decode と session routing も確認する。

ブラウザだけを手動確認する場合は `nix develop -c scripts/serve-interop-relay.sh` を実行する。表示される URL と証明書 hash を使い、`WebTransport` の `protocols` に `moqt-22` を指定する。

自己署名証明書を使った試験では、ブラウザの WebTransport `serverCertificateHashes` に表示された SHA-256 hash を `Uint8Array` として渡す。これはローカル試験用の明示的な証明書 pin であり、通常の信頼設定や Origin 検証を無効にしない。

ブラウザページでは表示された hash を次のように `Uint8Array` にし、接続を開始する。

~~~js
const hash = Uint8Array.from(atob("BASE64_HASH_FROM_SCRIPT"), c => c.charCodeAt(0))
const transport = new WebTransport("https://127.0.0.1:4443/", {
  protocols: ["moqt-22"],
  serverCertificateHashes: [{ algorithm: "sha-256", value: hash }],
})
await transport.ready
~~~

証明書 pin の拒否は自動確認する。接続成功はリスナー起動や TLS 成立だけでは判断せず、WebTransport `ready` の後に MoQ Draft 22 SETUP を受信することまで確認する。
