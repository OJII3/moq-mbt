# 設計メモ

## レイヤー境界

- `session`、`driver`、`http3`、`relay_core` はネットワーク I/O を持たず、プラットフォーム時計も直接読まない Sans-I/O の状態機械とする（`driver` は注入された `DriverClock`、`relay_core` は注入された `now_ms` を使う）。`native_transport` / `native_relay` / `browser_transport` は I/O と facade だけを提供する薄いアダプターにする。`relay_core` は `native_transport` に依存しない。
- `native_transport` と `browser_transport` は共有の `SessionDriver` / `SessionTransport` 契約を使い、transport 固有の差分だけを実装する。`http3` は WebTransport の subprotocol とエラーコード対応を呼び出し側が設定する（MoQ 固有の変換は `native_transport` が持つ）。
- `Session` はロール非依存の公開 API とし、`Session::new(role, ...)` で `SessionRole::{Client, Server}` を明示させる。リレーの track/namespace 状態とキャッシュは `Session` の外側（`relay_core`）に置く。

## バージョンと実装名

- Draft 22 のバージョン表、ALPN、実装名の単一情報源は `src/protocol/version.mbt` に置く。対応バージョンと ALPN / WebTransport subprotocol は `version_infos` の 1 表だけに記述し、関連 API はすべてその表から導出する。
- `implementation_version` は `moon.mod` の `version` と手動同期する。product 名は `native_probe_product_name` / `relay_product_name` / `native_example_product_name` の定数に置く。relay・probe・interop client・example の `MOQT_IMPLEMENTATION` は `implementation_name` / `implementation_name_bytes` に product 名を渡して導出する。生成証明書の CN と MsQuic の registration 名は `native_probe_product_name` 定数を直接使う。

## WebTransport

- ネイティブの WebTransport は TLS ALPN を `h3` のまま維持し、MoQ の version は WebTransport subprotocol（`moqt-22`）で決める。raw QUIC は `moqt-22` を ALPN で交渉する。
- 実装するのは WebTransport over HTTP/3 draft-02 のみ（Chromium 159 の既定）。draft-17 以降の `webtransport-h3` upgrade token と `SETTINGS_WT_ENABLED` は対象外。
- ストリーム reset に使う WebTransport のアプリケーションエラーコード範囲は Chromium 159 に合わせた 32-bit の `0x52e4a40fa8db..0x52e5ac983162` を使う（draft-02 の古い 8-bit 範囲とは異なる意図的な差分）。
- `Sec-Webtransport-Http3-Draft` 応答ヘッダは draft-02 では必須だが、Chromium 159 や aiomoqt が省略することがあるため欠落を許容し、存在して `draft02` 以外なら拒否する。
- HTTP/3 サーバーは 1 接続につき 1 つの WebTransport セッションだけを確立し、2 つ目以降の extended CONNECT は 400 で拒否する。

## コーデック

- コーデックの上限は `CodecLimits` に集約し、既定値はすべて Draft 22 のプロトコル上限とする。値はローカルポリシーとして下げられるが、プロトコル上限を超える値は clamp し、プロトコルが拒否を要求するフレームを受理しない。すべての encode / decode / 検証経路で同じ上限を適用する。
- 未知の control message type と Message Parameter type はプロトコルが session close を要求するため拒否する。未知の SETUP option は汎用表現で保持して再エンコードし、未知の Track / Object Property は KVP の parity に従って読み飛ばして元のバイト列を保持する。未知の Mandatory Track Property（0x4000-0x7FFF）、未知の stream type、未知の datagram type は拒否する。
- `CodecError` / `CodecErrorClass` は `#non_exhaustive` を付けない網羅分類とする。

## TLS 信頼

- TLS のクライアント信頼は `Trust::{System, Roots, Fingerprints, Insecure}` の排他的な値で表し、各値の契約は `src/native_transport/trust.mbt` の doc コメントを正本とする。
- `Trust::Roots{system: false}` では、信頼ポリシー（ルート PEM、ホスト名、検証時刻、受理・拒否の判断）を MoonBit が所有し、OpenSSL FFI は指定 PEM から専用ストアを作って検証結果をデータとして返す primitive に限定する。`Trust::Fingerprints` は CA チェーンとホスト名検証を行わず、MoonBit がリーフ証明書の SHA-256 を照合する。`Trust::System` と `Trust::Roots{system: true}` はプラットフォーム（MsQuic/OpenSSL）の既定検証パスと検証に委譲する（詳細な契約は `src/native_transport/trust.mbt` を正本とする）。入力不正・モード不一致・検証失敗は fail closed とし、信頼設定は接続ごとに固定でホットリロードは持たない。
- サーバー証明書の供給・生成と `/certificate.sha256` の契約は [native-relay notes](native-relay.md) を正本とする。

## 命名規約

- ライブラリパッケージは `src/` 直下に役割名で置き、実装名 prefix（`moq_` など）を付けない。プラットフォームアダプターは対応プラットフォームを名前に含める（`native_transport`、`browser_transport`、`native_relay`）。
- 実行ファイルは `src/cmd/<binary_name>`、MoonBit の example は `src/examples/<name>` に置く。`moon.mod` の `source = "src"` のため、MoonBit パッケージでないブラウザアプリなどは top-level の `examples/<name>` に置く。
- blackbox test は `*_test.mbt`、whitebox test は `*_wbtest.mbt` とする。
