# Draft 22 相互接続のローカル検証と詳細

固定 relay と CI の範囲、シナリオの概要は [interop notes](interop.md) を参照する。この文書は手動確認、`track_probe` のコマンド、runner interface の詳細をまとめる。

## シナリオ

対応する scenario の identifier は `moon run src/cmd/track_probe -- --list` を正本とする。各 scenario の検証内容は `scripts/check-interop.sh` と probe のテストが持つ。

Playwright Chromium と WebTransport 実装も Nix flake で固定する。workflow は実行時にバージョンをログへ出す。一時 ECDSA P-256 証明書の正しい SHA-256 pin で接続し、誤った pin の拒否を確認する。WebTransport の URL path は `/` とする。

仕様は [Draft 22](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.txt) に固定する。vi64 は QUIC の 62-bit varint と異なり、1〜9 bytes で UInt64 全域を表現する。SETUP の type 0x2f00 は制御ストリームの type も兼ねるので、別のストリームヘッダーを付けない。制御ストリームは SETUP の後も開いたままにする。

## moq-interop-runner クライアントの詳細

`track_probe` は [moq-interop-runner](https://github.com/englishm/moq-interop-runner) の test client interface を兼ねる。`--list` で対応する identifier を出力し、各 test case の結果を TAP version 14 と YAML diagnostics で書き出す。TAP header は `protocol.implementation_name("moq-mbt")` による実装名と version（`protocol.implementation_version`。`moon.mod` の `version` と同期し、CI の `scripts/check-version-sync.sh` が検証する）、Relay URL、提示する ALPN `moqt-22`（`protocol.alpn_for(Draft22)`）を示す。diagnostics には `duration_ms`、`implementation_version`、prose specification を持つ test の `test_spec_revision`、session role ごとの negotiated version、transport、交渉された `alpn`、QUIC Initial Destination Connection ID、失敗理由を含める。`test_spec_revision` は `subscribe-namespace-lifecycle` と `publish-namespace-multi-publisher-retention` が 1、`data-subgroup-basic` が 2 で、それ以外の old `TEST-CASES.md` の test では省略する。Initial Destination Connection ID は MsQuic の `QUIC_PARAM_CONN_ORIG_DEST_CID`、negotiated ALPN は `QUIC_PARAM_TLS_NEGOTIATED_ALPN` から取得し、取得できない場合は field を省略する。

CLI は `--relay`、`--test`、`--tls-disable-verify`、`-v`/`--verbose` と、環境変数 `RELAY_URL`、`TESTCASE`、`TLS_DISABLE_VERIFY`、`VERBOSE` を受け付ける。`TLS_DISABLE_VERIFY` と `VERBOSE` は `1`、`true`、`yes` を大文字小文字を区別せず受け付ける。verbose の進捗は stderr にだけ書き、stdout の TAP を汚さない。空の `TESTCASE` と `RELAY_URL` は未設定として扱うため、runner が `TESTCASE=` を渡す full-suite run でも全 test を実行する。relay URL の欠落や不正、scheme の不一致は exit code 1、未対応 test の指定は TAP の `SKIP` を出して exit code 127 で終わる。

## 手動での relay / publish / subscribe

手動確認では2つの terminal を使う。まず relay を起動し、次に publisher と subscriber を起動する。両方に同じ relay、path、namespace、track を指定する。

~~~sh
nix develop -c scripts/serve-interop-relay.sh
~~~

~~~sh
nix develop -c moon run --release --target native src/cmd/track_probe -- \
  publish 127.0.0.1 4443 /interop interop multi-object 2 2 --insecure
~~~

~~~sh
nix develop -c moon run --release --target native src/cmd/track_probe -- \
  subscribe 127.0.0.1 4443 /interop interop multi-object 2 2 --insecure
~~~

`check-interop.sh` は一時証明書を生成し、relay を `MOQ_INTEROP_PORT`（既定値 `4443`）の UDP port に loopback で公開する。自己署名証明書が既定の Native 証明書検証で拒否されることを確認した後、loopback probe に限って `--insecure` を使う。終了時に publisher、relay container、一時ファイルを削除する。publisher は Forward State が 1 になるまで Object stream を開かないため、subscriber を先に起動するか、`--wait-for-start` で開始を待つ。

## track_probe のコマンド

`HOST PORT PATH` の後ろに operation ごとの引数を続ける。publish / subscribe は `NAMESPACE TRACK GROUPS OBJECTS_PER_GROUP` を取り、`--datagrams` で Object Datagram、`--object-bytes=BYTES` で incremental writer による指定長 payload を送る。publish はさらに `--hold-open`、`--wait-for-start`、`--wait-for-fetch`、`--fetch-after-groups=N` を受け付ける。

~~~sh
moon run src/cmd/track_probe -- publish 127.0.0.1 4443 /interop my-namespace track0 2 5 --insecure
moon run src/cmd/track_probe -- subscribe 127.0.0.1 4443 /interop my-namespace track0 2 5 --insecure

# 2 MiB Object を incremental writer で送受信する
moon run src/cmd/track_probe -- publish 127.0.0.1 4443 /interop my-namespace large 1 1 --object-bytes=2097152 --insecure
moon run src/cmd/track_probe -- subscribe 127.0.0.1 4443 /interop my-namespace large 1 1 --object-bytes=2097152 --insecure

moon run src/cmd/track_probe -- lifecycle 127.0.0.1 4443 /interop --insecure
moon run src/cmd/track_probe -- namespace 127.0.0.1 4443 /interop --insecure
moon run src/cmd/track_probe -- fetch 127.0.0.1 4443 /interop my-namespace track0 0 0 1 2 2 --insecure
moon run src/cmd/track_probe -- late-join 127.0.0.1 4443 /interop my-namespace track0 --insecure
moon run src/cmd/track_probe -- datagram-smoke 127.0.0.1 4443 /interop --insecure
~~~

`fetch` は `START_GROUP START_OBJECT END_GROUP END_OBJECT OBJECTS_PER_GROUP` を取る。end object の `0` は end group の末尾を意味する。`late-join` は group 0 を FETCH してから group 1 の live track に参加する。対応する publisher は `--wait-for-fetch --fetch-after-groups=1` を使う。CI は publisher が group 0 を送れるよう、先に同じ track へ warm-up subscriber を接続する。

## ネイティブ client のメモリリーク検査

`scripts/check-native-leaks.sh` は固定 relay に対して probe を Valgrind で実行し、definite または possible のリークを検出すると失敗する。Valgrind は Linux でだけ動作する。`MOQ_LEAK_CHECK_PORT` で host の UDP port を変更できる。

## ブラウザ client のメモリリーク検査

`scripts/check-browser-leaks.sh` は固定 relay に対して Playwright Chromium 上で繰り返し接続と送受信を行い、GC 後に `WeakRef` が残る場合やヒープ増加が許容範囲を超える場合に失敗する。`MOQ_BROWSER_LEAK_CHECK_PORT` で host の UDP port を変更できる。

## ブラウザ WebTransport 検証

`nix develop -c bash scripts/check-interop-dual.sh` は同じ relay process に raw QUIC と WebTransport の接続を同時に開き、両方で Draft 22 SETUP を確認する。さらに一時 ECDSA P-256 証明書の正しい SHA-256 pin で接続し、誤った pin の拒否と Native/Browser 双方向 publish/subscribe を確認する。各接続と E2E に期限を設定し、失敗時は relay / peer log を出力して子プロセスを終了する。Native probe は loopback の一時自己署名証明書に限り `--insecure` を使う。

Browser WebTransport の connect timeout、遅延した open/write、方向ごとの FIN、送信失敗、close 後に保留 I/O が解放されることは `src/js_adapter/webtransport_test.mbt` の fake-transport tests で決定的に確認する。`check-interop-dual.sh` は Datagram の単独 probe と、Datagram / Subgroup の混在配送を別々に確認する。Sans-I/O tests は peer-side decode と session routing も確認する。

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
