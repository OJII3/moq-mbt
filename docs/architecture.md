# 設計メモ

## 対象

MoQ Transport Draft 22 を実装する。プロトコルのバージョンはトランスポートでの交渉結果からセッション作成時に明示し、セッション中は固定する。受信データからバージョンを推測しない。

## バージョンと実装情報

Draft 22 のバージョン表、ALPN、実装名の単一情報源は `protocol` の `version.mbt` に置く。対応バージョンと ALPN / WebTransport subprotocol は `version_infos` の 1 表だけに記述し、`alpn_for`、`alpn_bytes_for`、`version_from_alpn`、`version_from_alpn_bytes`、`supported_versions`、`is_supported_version_alpn` はすべてその表から導出する。`implementation_version` は `moon.mod` の `version` と手動同期する。product 名は `native_probe_product_name` (`moq-mbt`)、`relay_product_name` (`moq-mbt-relay`)、`native_example_product_name` (`moq-mbt-example`) を定数として置き、relay・probe・interop client・example・生成証明書の CN・MsQuic の registration 名はこれらと `implementation_name` / `implementation_name_bytes` から導出する。`scripts/check-version-sync.sh` は version の一致に加え、`src` 配下の全ソース種別（`*.mbt`、`*.mbtp`、`*.c`、`*.h`、`*.js` など）で product 名・実装名/version・ALPN のハードコードを検査する。`docs/` と `scripts/` は対象外である。

ネイティブの `Connection` は offering した `Version` と交渉結果を保持する。`Connection::connect_with_trust` / `Server::listen_tls` は `version~`（既定 `Draft22`）を受け取り、`Server::accept` は listener の offering を引き継ぐ。`Server::listen_tls(..., webtransport=true)` は raw QUIC の ALPN と `h3` を同じ listener で提供する。クライアントは `Connection::connect_with_trust` で単一の MoQ ALPN を提示し、`Connection::connect_with_alpn` で `extra_alpn` を含む順序付き ALPN を提示できる。`Connection::connect_h3_with_trust` は `h3` のみを提示して WebTransport 接続を開始する。交渉 ALPN が `h3` の場合は `WebTransportConnection` が HTTP/3 / WebTransport セッションを扱う。未対応の ALPN を交渉した接続はセッションを作らず閉じる。relay は handshake 中の接続を listener の offering でセッション化し、`Connected` 到着時に交渉 ALPN と照合する。`Connected` 時に `negotiated_alpn()` が失敗した場合や `None` の場合は交渉結果がないため接続を閉じる。`NativeClient` と native probe も handshake 後に交渉結果を取得できない場合は offering にフォールバックせず fail closed で失敗する。`NativeClient` は `NativeConnectionOps::negotiated_version` を使い、raw QUIC では ALPN、`WebTransportConnection` では `WT-Protocol` から選んだ MoQ `Version` を得る（WebTransport の TLS ALPN は `h3` のまま）。

WebTransport はブラウザの subprotocol 交渉結果が `ready` 解決時にしか見えないため、`WebTransportConnection` は交渉済み `Version` を `ready` 解決時に記録し、`WebTransportSessionDriver::from_setup` は交渉済みならそれを、解決前なら offering した `Version` を使う。`ready` は offering 以外の subprotocol を `ProtocolError` として拒否する。`setup_for_webtransport` は WebTransport の URL が供給する Native 専用の PATH / AUTHORITY オプションを除いた SETUP を作るため `browser_transport` が提供する。ネイティブの WebTransport 接続は TLS ALPN を `h3` のまま維持し、MoQ の version は WebTransport の subprotocol (`moqt-22`) で決める。ネイティブサーバーは `http3.Server` と `native_relay/connection.mbt` の H3 アダプターを使い、MoQ `Session` は WebTransport セッション確立後に `SessionRole::Server` で開始する。ネイティブクライアントは `http3.Client` の Sans-I/O 状態機械を持ち、`native_transport.WebTransportConnection` が `ConnectionOps` / `NativeConnectionOps` を実装して `QuicSessionDriver` から raw QUIC と同じ契約で使えるようにする。クライアントはサーバーの SETTINGS が `SETTINGS_ENABLE_WEBTRANSPORT=1` を示すまで extended CONNECT を送らず、応答の `:status=2xx` と `wt-protocol` を検証する。`Sec-Webtransport-Http3-Draft` 応答ヘッダは draft-02 では必須だが、Chromium 159 や aiomoqt が省略することがあるため欠落を許容し、存在して `draft02` 以外なら拒否する。SETUP からは PATH / AUTHORITY を除き、CLOSE_WEBTRANSPORT_SESSION capsule + FIN、Quarter Stream ID prefix の datagram、WT ストリーム preamble、reset/stop のエラーコード変換をアダプターで行う。datagram の Quarter Stream ID prefix は RFC 9297 の形式、エラーコード範囲は Chromium 159 が使う 32-bit の `0x52e4a40fa8db..0x52e5ac983162` を使う（draft-02 の古い 8-bit 範囲や 16-bit stream ID prefix とは異なる意図的な差分）。セッション確立前の datagram は破棄し、ストリームだけを上限付きで保持する。`http3` の上限は request field section 16 KiB、control frame 16 KiB、CLOSE 理由 1024 bytes、セッション確立前のバッファは 64 streams / 64 KiB per stream / 1 MiB per connection とし、`constants.mbt` の定数で管理する。 `http3.Server` は受け付ける WebTransport subprotocol を `protocols` で受け取り、空リストはすべての extended CONNECT を拒否する。HTTP/3 サーバーは 1 接続につき 1 つの WebTransport セッションだけを確立し、2 つ目以降の extended CONNECT は 400 で拒否する（`session.mbt`）。WebTransport の共通状態機械（HTTP/3 action の retry と失敗分類、WT stream preamble、datagram capability 調整、h3↔transport イベント変換、エラーコード変換、close capsule）は `native_transport.WebTransportAdapter` に 1 実装だけ置き、`WebTransportConnection` と `native_relay.NativeConnection` は role・ALPN/subprotocol・transport を設定する薄いラッパーにする。action の retry キューは HTTP/3 側の action queue 自体を使い（`peek_action` / `pop_action` / `action_count`）、`TransportConfig::max_pending_actions`（既定 256）を超えたら接続をローカルに閉じる。ローカル要因の終端は `Event::LocalClosed` として通知し、`PeerClosed` は peer 起因の close だけに使う。

## パッケージ構成

`session` は MsQuic や WebTransport の API に依存しない Sans-I/O の状態機械とし、`native_transport` と `browser_transport` は共有の `SessionDriver` と `SessionTransport` 契約を使って固有の I/O と facade だけを提供する。`relay_core` は Sans-I/O のリレー状態機械で、`native_relay` は QUIC listener・接続・時計を供給する薄いアダプターに留める。`http3` は MsQuic の raw QUIC ストリームと datagram の上で動く Sans-I/O の HTTP/3・WebTransport のサーバー処理とクライアント処理を持ち、WebTransport の subprotocol とエラーコード対応は呼び出し側が設定する（MoQ 固有のエラーコード変換は `native_transport` が持つ）。クライアントとサーバーは役割パラメータ化した共有の WebTransport 接続コア（`src/http3/core.mbt`、共有 `StreamEntry` と capsule/close ロジック）を使い、公開ラッパーはロール固有のポリシー（サーバーの extended CONNECT 受理、クライアントの応答検証と CONNECT 送信）だけを持つ。ネイティブの WebTransport 接続状態機械は `native_transport.WebTransportAdapter` の 1 実装に集約し、`native_transport.WebTransportConnection`（クライアント）と `native_relay.NativeConnection`（サーバー）は role と transport を設定する薄いラッパーに留める。probe と relay の実行ファイルは `src/cmd` に置く。

| パッケージ | 責務 | target | 主な依存先 | proof_enabled |
| --- | --- | --- | --- | --- |
| `protocol` | Draft 22 のワイヤコーデック、制御・データメッセージ、SETUP、バージョン/ALPN、実装名、Draft 22 のパラメータ種別・フィルター・範囲意味論 | 全ターゲット（既定） | `vi64` | false |
| `primitives` | 期限・配信期限・保留予算・保留上限・hex・ソート・track/object key などの汎用の純粋プリミティブ | 全ターゲット（既定） | `moonbitlang/core/encoding/utf8` | true |
| `lifecycle` | Request ID/Track Alias 採番、リクエスト終了、Object drain/write の状態機械 | 全ターゲット（既定） | なし | true |
| `vi64` | Draft 22 vi64 と QUIC 62-bit varint のコーデック | 全ターゲット（既定） | なし | true |
| `session` | Sans-I/O の MoQ セッション状態機械（SETUP、要求、購読、Object stream、FETCH、Group ID） | 全ターゲット（既定） | `lifecycle`, `primitives`, `vi64`, `protocol` | false |
| `driver` | `SessionEffects` の回収、送信アクションのルーティング、単調時計、バックプレッシャ | 全ターゲット（既定） | `primitives`, `protocol`, `session` | false |
| `http3` | HTTP/3 と WebTransport over HTTP/3 draft-02 の Sans-I/O サーバー/クライアント（subprotocol は呼び出し側が設定） | 全ターゲット（既定） | `vi64` | false |
| `relay_core` | Sans-I/O のリレー状態機械（track/namespace、キャッシュ、転送、FETCH、GOAWAY） | 全ターゲット（既定） | `driver`, `primitives`, `protocol`, `session` | false |
| `native_transport` | MsQuic の QUIC 接続・サーバー、TLS、共有 WebTransport アダプター、MoQ エラーコード変換、`QuicSessionDriver`、`NativeClient` | native | `driver`, `http3`, `protocol`, `session`, `tls_generate` | false |
| `native_relay` | `RelayCore` に QUIC listener・接続・時計を供給するリレーサーバーアダプター | native | `driver`, `primitives`, `native_transport`, `protocol`, `relay_core` | false |
| `tls_generate` | ECDSA P-256 の自己署名証明書と PKCS#8 秘密鍵の生成（乱数は注入） | 全ターゲット（既定） | `protocol`, `moonbitlang/core/bigint`, `moonbitlang/core/crypto/sha256`, `moonbitlang/core/encoding/{hex,pem,utf8}` | false |
| `browser_transport` | ブラウザ WebTransport の接続・transport アダプターと `BrowserClient` facade | js | `driver`, `primitives`, `protocol`, `session`, `mizchi/js_*` | false |
| `subscription_queue` | `SUBSCRIBE` / `REQUEST_UPDATE` のキューイングと再試行 | 全ターゲット（既定） | `driver`, `primitives`, `protocol`, `session` | false |
| `replay` | 有界メモリ履歴と peer `SUBSCRIBE` / `FETCH` / fill fetch 応答 | 全ターゲット（既定） | `driver`, `primitives`, `protocol`, `session` | false |
| `interop_fixture` | interop client と probe が共有する payload fixture | 全ターゲット（既定） | `moonbitlang/core/encoding/utf8` | false |
| `interop_runner` | `moq-interop-runner` test client と probe 用ヘルパー | native | `driver`, `primitives`, `native_transport`, `protocol`, `session` | false |
| `test_fakes` | 依存なしのテスト用フェイク（`FakeClock`） | 全ターゲット（既定） | なし | false |
| `test_support` | `ScriptedTransport` とセッションヘルパーなどの公開テストサポート（`FakeClock` を再公開） | 全ターゲット（既定） | `driver`, `protocol`, `session`, `test_fakes` | false |
| `cmd/relay_server` | ネイティブリレーサーバー CLI | native | `native_relay`, `native_transport`, `relay_core` | false |
| `cmd/setup_probe` | SETUP handshake probe CLI | native | `native_transport`, `protocol`, `session` | false |
| `cmd/track_probe` | publish/subscribe などの probe CLI と interop client の入口 | native | `driver`, `interop_fixture`, `interop_runner`, `native_transport`, `protocol`, `session` | false |
| `cmd/browser_probe` | ブラウザ sample / E2E 用の JavaScript probe | js | `driver`, `interop_fixture`, `protocol`, `session`, `browser_transport` | false |
| `examples/native` | `NativeClient` facade を使う最小の publish/subscribe 例 | native | `native_transport`, `protocol`, `session` | false |
| `examples/browser` | ブラウザ publish/subscribe sample（MoonBit パッケージではなく Vite アプリ） | js（ブラウザ） | `cmd/browser_probe` | — |

target の「全ターゲット（既定）」は `moon.pkg` に `supported_targets` を書かないパッケージを指す。`proof_enabled = true` のパッケージは `*.mbtp` に手書き proof を持ち、`moon prove` で検証する。

### 生成物と手書き proof

- `src/driver/driver_operations_generated.mbt` と `src/session/session_effects_generated.mbt` は、それぞれ `scripts/generate-driver-operations.py` と `scripts/generate-session-effects.py` が生成する。手で編集せず、`--check` を CI で実行して差分がないことを検証する。
- `pkg.generated.mbti` は `moon info` の生成物で、手で編集しない。`scripts/check-interfaces.sh` が `moon info` の出力と比較し、JS-only パッケージは `moon.pkg` の `supported_targets = "js"` から自動導出して `moon info --target js` の出力と比較する。
- `src/native_transport/native_contracts_generated.{h,mbt}` は `scripts/generate-native-contracts.py` が C と MoonBit の数値契約（イベント種別、listen status、file/TCP status、credential mode、送信 sentinel、TCP I/O 結果、datagram send state）を同じ表から生成する。手で編集せず、`scripts/check-native-contracts.sh` が `--check` で差分がないことを検証する。C 側は生成ヘッダのレイアウトと MsQuic の enum を `_Static_assert` で照合する。
- `*.mbtp` は `proof_enabled = true` のパッケージ（`primitives`、`lifecycle`、`vi64`）に置く手書き proof で、生成物ではない。`moon prove` が検証する。
- `lifecycle` の `ObjectDrainState` は private フィールドと `Result` を返す total な遷移（`note_open` / `note_close`）で `active_streams <= observed_streams` を構築時に保証する。`ObjectDrainCounters` は互換用のスナップショットとして残す。Request ID は `RequestIdRole` を受け取る `allocate_request_id_for_role` と、role とカーソルを所有する `RequestIdAllocator` がパリティと枯渇を保証する。
- `vi64` の proof は `write_vi64_at` / `encode_vi64` / `decode_vi64_view` のバイト列と幅・オフセット・オーバーフロー境界を対象にする。`Byte.to_int` と `UInt64.of_int` は prelude の logic function を `#proof_import` し、`to_byte` / `to_uint64` / `unsafe_reinterpret_as_bytes` は契約付きの axiomatized helper に閉じ込める。

### パッケージとファイル命名

- ライブラリパッケージは `src/` 直下に役割名で置き、`moq_` などの実装名 prefix を付けない。
- プラットフォームアダプターは `native_transport`、`browser_transport`、`native_relay` とし、対応プラットフォームを名前で示す。
- テスト・計測・probe 用の support パッケージは `test_support`、`interop_fixture`、`interop_runner` とする。依存を持たないテスト用フェイクは葉パッケージ `test_fakes` に置き、`test_support` は `FakeClock` を再公開する。`session` や `driver` のテストは `test_support` を import すると循環するため `test_fakes` を直接 import する。
- 実行ファイルは `src/cmd/<binary_name>` に置く。
- MoonBit の example は `src/examples/<name>` に置く。`moon.mod` の `source = "src"` のため、MoonBit パッケージでないブラウザアプリなどは top-level の `examples/<name>` に置く。
- blackbox test は `*_test.mbt`、whitebox test は `*_wbtest.mbt` とする。
- 非推奨 API の alias は各パッケージの `deprecated.mbt` に置く（方針は `AGENTS.md`）。

## ロール境界

`Session` はクライアント専用ではなく、SETUP 後のプロトコル状態機械とリクエスト・購読・Object の状態を所有するロール非依存の公開 API とする。`Session::new(role, ...)` は `SessionRole::{Client, Server}` を明示させ、Request ID の採番・検証パリティと SETUP 交換の方向をロールに従わせる。クライアント側 SETUP 交換は `ClientHandshake`、サーバー側は `ServerHandshake` が担当する。`BrowserClient` はクライアント専用 facade として残る。リレーサーバーの調停・転送・キャッシュは `relay_core` が同じ `Session` と `SessionDriver` の上に構築する。

## プロトコル境界とコーデック

Draft 22 固有のパラメータ種別、フィルター、範囲意味論の単一情報源は `protocol` に置く。`primitives` は Draft 22 の型や定数を持たず、汎用の純粋プリミティブだけを提供する。`protocol` は `FetchLocation`、`NextObjectStart`、`FetchRangeWindow`、`FilterSpan`、`FilterClauseSpec` と範囲・フィルター関数（`next_object_start`、`exclusive_end_point`、`inclusive_end_point`、`fetch_range_invalid`、`fetch_location_in_range`、`fetch_location_not_after`、`fetch_clamped_end_location`、`resolve_peer_fetch_window`、`absolute_group_range_invalid`、`absolute_range_invalid`、`subscription_window_allows`、`fill_range_from_inclusive_bounds`、`relative_start_group`、`range_filter_kind_valid`、`range_filter_spec_invalid`、`value_in_filter_spans`、`optional_value_in_filter_spans`、`selected_publisher_priority`）を公開する。Range Filter の種別集合と種別ごとの規則は `parameter_metas` の `wire`（`RangeFilter` / `PriorityRangeFilter` / `PropertyRangeFilter`）から導出し、kind 表を二重管理しない。`protocol` の公開 API は `@primitives` の型を露出しない。

パラメータ由来の意味論も `protocol` が所有する。`location_filter`、`fill_parameters`、`without_fill_parameters` はメッセージからパラメータを抽出し、`fill_group_order` は FILL_PARAMETERS 内の GROUP_ORDER、外側の GROUP_ORDER、REQUEST_UPDATE のマージ済みパラメータ（`fallback`）、Track Property の既定値の順に解決する。`fetch_group_order` は standalone FETCH の GROUP_ORDER を解決する。`range_filters_allow_object` と `range_filters_allow_track` は Range Filter の Set ID ごとの AND、Set 間の OR で Object / Track を判定する。`relay_core` と `replay` は範囲解決・クランプ・GROUP_ORDER・フィルター判定をこれらに委ね、同じ要求に同じ応答を返す。track 名と Object location の正規化キーは `primitives.track_name_key` / `object_location_key` を共有する。

Message Parameter の順序・スコープ・マージは `protocol` が所有する。`sort_parameters` は型昇順の安定ソート、`merge_parameters` は型ごとに更新を置き換えた昇順配列を返す。`ParameterScope`（`ScopeSubscribe` などの `Scope*` 変種）と `parameter_allowed_in_scope` / `parameters_in_scope` は `parameter_metas` のスコープビットから許可種別を判定する。`session` の更新マージと `relay_core` の PUBLISH スコープ・マージはこの API を呼び、独自の sorted-merge や kind 表を持たない。ワイヤ上の Message Parameter が型昇順でない場合は `CodecError::ParametersOutOfOrder` で拒否し、SETUP オプションの順序違反は `OptionsOutOfOrder` のまま区別する。

フレーム・ヘッダ解析はスキャンとデコードで単一のパーサーを共有する。Subgroup フレームは `parse_subgroup_frame_header` と `parse_subgroup_frame_payload`、FETCH data フレームは `parse_fetch_data_frame_header` と `parse_fetch_data_frame_payload` を `scan_*_frame_view` とデコーダーの両方が呼ぶ。control フレームヘッダは `read_control_frame_header_view` を control デコード・フレーム長・SETUP・PUBLISH identity peek で共有し、PUBLISH の Request ID / Track Name は `read_publish_identity_at`、Object Datagram のヘッダは `parse_datagram_header_view` をデコードと peek で共有する。`frame_parity_test.mbt` は乱数バイト列でスキャンとデコードの受理・拒否と消費長が一致することを検証する。

### コーデック上限

コーデックの上限は `CodecLimits` に集約し、既定値はすべて Draft 22 のプロトコル上限とする。値はローカルポリシーとして下げられるが、Draft 22 上限を超える値はプロトコル上限に clamp され、プロトコルが拒否を要求するフレームを受理しない。`encode_*` / `decode_*` / `encoded_size` とプロパティ検証 API は `limits~`（既定 `CodecLimits::default()`）を受け取り、すべての経路で同じ上限を適用する（PUBLISH_SKIPPED の Track Name と入れ子の FILL_PARAMETERS を含む）。

| フィールド | 既定値 | 根拠 |
| --- | --- | --- |
| `max_control_frame_payload` | 65535 | Draft 22 §9 の control message Length は 16-bit |
| `max_setup_option_data` | 65535 | Draft 22 §9.1 / §8.3 の KVP Length 上限 2^16-1 |
| `max_goaway_uri` | 8192 | Draft 22 §9.2 の New Session URI 上限 |
| `max_reason_length` | 1024 | Draft 22 §8.5 の Reason Phrase 上限 |
| `max_track_namespace_fields` | 32 | Draft 22 §8.7 の Track Namespace field 数上限 |
| `max_track_name_bytes` | 4096 | Draft 22 §8.7 の Full Track Name 合計長上限 |
| `max_track_property_blob` | 65535 | Draft 22 §8.3 の KVP byte value 上限 2^16-1 |

### エラー分類

`EncodeError` は `cause : CodecError` に加えて `field : DecodeField?` と `offset : Int32` を持ち、`EncodeError::at` / `EncodeError::from_decode` でプロパティ検証などの失敗位置を保持する。エンコード側の検証は Bool に潰さず `Result[Unit, DecodeError]` の原因・フィールド・オフセットを引き継ぐ。`CodecError` と `CodecErrorClass` は `#non_exhaustive` を付けない網羅分類とし、`session/error.mbt` は `CodecErrorClass` と `CodecError` を wildcard なしで網羅マッチする。既存のワイヤ終了コード選択は維持する（`InvalidAuthTokenStructure` は `KEY_VALUE_FORMATTING_ERROR` (0x6)、その他の decode 原因は `PROTOCOL_VIOLATION` (0x3)）。

### 未知拡張の扱い

名前空間ごとの方針を明示する。Control message type の未知値は `UnsupportedControlMessage` で拒否する（Draft 22 §9 は未知 message type の session close を要求）。Message Parameter type の未知値は `UnsupportedParameter` で拒否する（Draft 22 §9.20 は未知 Parameter の session close を要求し、skip 用の length を持たない）。SETUP option の未知値は無視して `SetupOption { kind, value }` の汎用表現（kind + Integer/Data）で保持し、重複も許容してそのまま再エンコードする（Draft 22 §9.1）。Track / Object Property の未知値は KVP の parity に従って読み飛ばし、元の `properties` バイト列を保持して変更せず再エンコードする（Draft 22 §8.4 / §10）。未知の Mandatory Track Property（0x4000-0x7FFF）は拒否する（§3.7）。未知の stream type と datagram type は拒否する（§6.4.1 / §11.2）。

## リレーサーバー

`RelayCore` はネットワーク I/O やプラットフォーム時計を持たない Sans-I/O のリレー状態機械で、`driver`、`primitives`、`protocol`、`session` に依存し、`native_transport` には依存しない。datagram 送信可否は `relay_core` 自身の値型 `RelayDatagramCapability` で受け取り、`native_transport` の `DatagramSendCapability` は `native_relay` のアダプターが変換する。各接続は `RelayConnectionPort` のコールバックだけを通じて操作し、`RelayCore::cycle(now_ms)` が注入された単調時刻で期限切れ・driver 出力・cleanup を進める。`RelayCore` は自身の単調時計を所有し、`advance_time(now_ms)` で clamp した実効時刻を保存・返却する。`RelayConnectionPort` は `set_time` で core の現在時刻を受け取り、core は時刻を観測しうるコールバックの前に必ず呼ぶ。core は `RelayConnectionPort` の全コールバックと `SessionOperations` 呼び出しを `set_time` を先に呼ぶ単一のラッパー経由で実行し、`drain`・`next_deadline_ms` を含むすべての入口で driver の時計を core の実効時刻に刻印する。`RelayServer` は `native_transport.Server` で raw QUIC と `h3` 接続を受け付け、接続ラッパーが交渉 ALPN で raw MoQ と HTTP/3/WebTransport を振り分け、`SessionRole::Server` の `Session` と `QuicSessionPump` を生成してポートを `RelayCore` に登録する。単一スレッドのイベントループは `RelayEngine[C]` に抽出し、listener と接続の transport 操作を trait で抽象化する。`RelayEngine` は接続 driver のハンドルを保持せず、時刻適用（`set_time`）、transport イベントの取得と配送（`poll_transport`、結果は `RelayTransportPoll`）、close（`close`）を含むすべての driver 操作を `RelayConnectionPort` のコールバック経由で行う。`cycle()` は `advance_time` → `accept_pending` → `set_connection_times` → `drain_transport_events` → `core.cycle` → `sync_connections` → `poll_closing_connections` の順で、時刻適用とイベント配送が core の判断より先、cleanup と closing poll が後という順序依存を持つ。`RelayServer::listen_tls` の `clock` は core と各 `QuicSessionPump` に伝搬する。平文 HTTP listener は `RelayServer` が生成せず、CLI（`src/cmd/relay_server/main.mbt`）が同じ clock を `CertificateHttpServer::listen(..., clock~)` に渡す。

track と namespace のハブおよび上限付きキャッシュを `Session` の外側に置くことで、各接続のプロトコル状態とリレー全体の状態を分離する。リレーが生成する観測可能なメッセージの順序は決定的にし、connection ID、track key、namespace key、各 map の key 順に走査する。観測経路の map 走査はすべてソート済みキー経由にし、挿入順を変えても action / notice 列が変わらないことをテストする。

送信バッファとキャッシュの会計は `BufferBudget` に集約する。集約送信バッファ、接続別送信バッファ、track キャッシュを `add` / `release(scope)` で更新し、予算超過の判定は per-destination / per-connection / aggregate を一つの helper で事前検査する。relayed upstream FETCH job は加算後の事後 abort ではなく、フレームが buffer に残るか（下流未受理・stream 未開設・backpressure・接続終了）を先に判定して事前に予算超過を検査する。cleanup 後はすべての会計がゼロに戻る。

publisher source の状態は inbound `PUBLISH` と上流 `SUBSCRIBE` で共有する単一の `SourceState`（正の `forward`、dynamic groups、optimistic rollback、pending forward / new-group）と単一の送信・pending 経路に集約する。両者の差は `SubscriptionNotAccepted` / `UnknownRequest` の扱いだけで、上流 SUBSCRIBE は source を破棄して下流 link を終了し、inbound PUBLISH は peer publication が所有し続けるため pending 状態だけを破棄する。この差は明示的な分岐としてテストする。`UpstreamFanout` は `(connection_id, target_id)` を保持し、接続を跨いだ target 探索を行わない。

`RelayConfig` の既定値は `RelayConfig::default()` だけに置き、`TrackCache` は明示的な上限で生成する。

既定値と 0 の意味は `RelayConfig` の doc コメントと次の表に記す。

| フィールド | 既定値 | 意味 |
| --- | --- | --- |
| `max_cache_bytes_per_track` | 64 MiB | track ごとのキャッシュ上限。0 はキャッシュ容量 0 で Object を保持しない |
| `max_cached_objects_per_track` | 65536 | track ごとに保持する Object 数上限。0 は Object を保持しない |
| `max_cache_bytes_total` | 256 MiB | 全 track キャッシュの合計上限。超過時はキャッシュせず `cache_rejected_objects` に数える。0 は容量 0 で Object を保持しない |
| `max_tracks` | 1024 | 上限到達時は再利用可能な track の cache を破棄して枠を再利用し、できなければ `EXCESSIVE_LOAD`。0 は新規 track を受け付けない |
| `max_pending_subscriptions` | 256 | 保留中の rendezvous 購読の上限。0 は保留中の rendezvous 購読をすべて拒否する |
| `max_rendezvous_timeout_ms` | 60000 | rendezvous 購読の待機時間上限（ミリ秒）。0 は待機を 0 ms に制限する |
| `max_buffered_bytes_per_destination` | 16 MiB | 下流 target または relayed upstream FETCH job ごとに保持するフレームの上限。各フレームは固定 16 bytes と payload・properties のバイト数で数える。0 は 1 フレームも保持できない |
| `max_buffered_bytes_total` | 256 MiB | relay 全体の送信バッファ上限。送信 target キュー、開設待ち target バッファ、relayed upstream FETCH job バッファ、peer FETCH 応答 emission、キュー済み Object Datagram、track cache を合算する。0 は relay が保持するバイトを 0 に制限する |
| `max_buffered_bytes_per_connection` | 64 MiB | 接続単位の送信バッファ上限。キュー済み Object Datagram も含む。0 はその接続で送信バッファを持てない |
| `max_fetch_response_bytes` | 64 MiB | 接続単位で peer FETCH 応答の未送信 emission を制限する。0 はキューなし |
| `max_link_queued_bytes` | 4 MiB | 開設済み link の送信キュー上限。その link にキューされた Object Datagram のバイト数（固定 16 bytes と payload・properties）も制限し、超過した Datagram は破棄する。0 は 1 フレームもキューできない |
| `link_overflow_policy` | `DropFrames` | 開設済み Object stream の送信キュー超過時の挙動。`AbortTarget` は target を retire する。キュー済み Object Datagram はどちらの設定でも破棄し、`dropped_datagrams` と `link_overflows` に数える |
| `max_connections` | 1024 | 超過接続は登録せず閉じる。0 は全接続を拒否する |
| `max_namespaces` | 1024 | 新規 namespace の publication を `EXCESSIVE_LOAD` で拒否する。0 は新規 namespace を受け付けない |
| `max_upstream_fetch_jobs` | 256 | 新規 upstream FETCH を `EXCESSIVE_LOAD` で拒否する。0 は新規 upstream FETCH を受け付けない |
| `max_request_wait_ms` | 60000 | relayed upstream FETCH job、`SUBSCRIBE_TRACKS` 起点の outgoing `PUBLISH`、停止 link の drain 期限、peer FETCH 応答の stream 開設待ちの待機締切。0 は無期限 |
| `max_failures` | 1024 | `take_failures` が drain する `RelayFailure` の保持上限。超過分は `failure_overflows` に数えてキューを増やさない。0 は失敗詳細を記録しない |
| `max_filter_ranges` | 64 | SETUP で広告する範囲数上限。0 は Range Filter の範囲を 1 つも広告しない |
| `max_auth_token_cache_size` | 0 | SETUP で広告する Authorization Token キャッシュ上限（bytes）。0 は Draft 22 §9.1.3 の既定どおり alias 禁止で、SETUP の REGISTER は USE_VALUE 扱い、SETUP 以外の REGISTER は `AUTH_TOKEN_CACHE_OVERFLOW` (0x13) で session を閉じる |
| `goaway_timeout_ms` | 5000 | relay が送る GOAWAY の timeout かつ core の drain 期限。0 は timeout を広告せず session の drain のみに委ねる |
| `goaway_uri` | `b""` | relay が送る GOAWAY の New Session URI。空は URI を広告せず現在の接続を再利用する。server role の session でのみ非空にでき、client role では `ClientGoAwayUriNonEmpty`、8192 bytes 超過では `InvalidGoAwayUri` になる。drain 時に `InvalidGoAwayUri` となった接続は GOAWAY を送らず失敗を記録して cleanup する |
| `publish_done_retry_ms` / `publish_done_retry_max_ms` | 10 ms / 1000 ms | `PUBLISH_DONE` が `ObjectStreamsStillOpen` で拒否された際の指数バックオフ。`publish_done_retry_ms` の 0 は 1 ms として扱う |
| `priority_scheduling` | `true` | Draft 22 §5.1.2 の優先度スケジューラを有効にする boolean。`true` は購読者優先度、配信者優先度、group order、fill/subscription の順で下流 subscription Object、fill fetch emission、Object Datagram を並べる。standalone FETCH 応答と relayed upstream FETCH job のバッファはスケジュールせず FIFO で drain する。`false` は全キューを到着順（グローバル FIFO）で drain する。0 や単位の概念はない |
| `session_config` / `driver_config` / `transport_config` | 各 `default()` | 各接続へ渡す設定。`session_config.max_request_updates` は非ゼロなら Draft 22 §9.1.7 の MAX_REQUEST_UPDATES (0x08) として relay の SETUP で広告される |

## セッションとトランスポートの境界

セッションはネットワーク I/O やスレッドを持たない Sans-I/O の状態機械とする。受信バイト列や datagram、ストリームイベント、明示的な時刻更新を入力として受け取り、状態を変える操作は `receive_effects` や `*_effects` 系の関数から `SessionEffects { actions, notices }` を返す。呼び出し元は `actions` の `SessionAction` を順序どおりトランスポートへ実行し、同じ値の `notices` の `SessionNotice` をアプリケーションへ届ける。生の `Session` を直接使う場合もこの契約に従い、別の notice キューを後から回収する必要はない。`Err` を返した操作は notices を破棄し、プロトコル状態も変更しない（前提検査と encode を変更前に行い、peer データ起因の失敗は操作の成功後に action として解決する）。`SessionDriver` は各境界で session の effects を自動的に回収して notice queue へ積み、単一の単調時計を所有する。`SessionDriver::operations()` が返す handle は各操作で effects を回収し、時計を進め、返された `SessionAction` を上限付き保留 queue と pump に流す。`SessionDriver::dispatch` は `SessionEffects` を受けて notices を単一の notice queue へ、actions を保留 queue へ流す。生成される `direct` 操作は session 状態の純粋な読み取りであり、effects を返さず時計も進めず driver 失敗も記録しない。エラーは `SessionOperationError` で session の拒否 (`Session`) と driver の終端失敗 (`Driver`) を区別する。

セッションと driver の境界では、Request ID、Stream ID、Track Alias、Object stream token、Object Datagram token を別の newtype（`RequestId`、`StreamId`、`TrackAlias`、`ObjectStreamToken`、`DatagramToken`）で表す。ワイヤ上の Request ID、終了コード、締切時刻（ミリ秒）、Object/Group ID などは `UInt64` として扱い、raw な stream 参照や datagram send ID はバックエンド境界でのみ変換する。

Native 側は `QuicSessionTransport` が `ConnectionOps` trait 越しに `SessionTransport` の primitive 操作を実装する。`QuicSessionDriver` は `QuicSessionPump` を所有し、アプリ向け facade を提供する。driver は `driver_config` と `clock` を受け取り、単一の単調時計（既定は `@native_transport.monotonic_now_ms()`）を session と共有する。Browser 側の `WebTransportSessionDriver` と `BrowserClient` も同じ `SessionDriver` と `SessionTransport` 契約を使う。`NativeClient` は `NativeConnectionOps` 越しに接続を扱う最小のブロッキング facade で、接続、交渉 ALPN からの `Version` 選択、セッション作成、driver 作成、handshake 待機を一括で行う。

ネイティブ transport の上限は `TransportConfig` で設定し、peer の QUIC 上限（`max_peer_bidi_streams` / `max_peer_unidi_streams`）、ローカル stream 表容量（`max_local_streams`）、アダプターの active stream 上限（`max_active_incoming_streams` / `max_active_outgoing_streams`）を分離する。incoming と outgoing の active 上限を独立にしているのは、ローカルが開く stream が peer から受理する stream の枠を消費せず、片方向の上限到達がもう片方向の open や受理を妨げないようにするためである。ローカル表容量や outgoing active 上限に達したローカル open は `Retry` になり、接続を閉じない。peer が開いた stream がローカル表または incoming active 上限に達した場合は、その stream だけを閉じて `SessionNotice::StreamDropped` で理由をアプリケーションへ返す。受信イベント数・受信バイト数のキュー上限に達した場合は、該当 stream の受信 callback を停止し、キューが `resume_queued_events` / `resume_queued_bytes` 以下になるまで再開しない。ネイティブスタブは生イベントとキュー占有量の転送・ロック・メモリ管理・`StreamReceiveSetEnabled` の呼び出しだけを行い、pause/resume のヒステリシス判定は MoonBit が `TransportConfig` のしきい値と pop 時の生イベントから行う。停止が反映されるまでの callback が保持する分だけは上限を超え得る。`TransportFailed` は接続全体の I/O が継続できない場合に限る。

`TransportConfig` の既定値は受信キュー 1 MiB / 256 件、再開しきい値 512 KiB / 128 件、ローカル表 64、active incoming / outgoing 64、peer bidi / unidi 64、handshake 10 s、idle 30 s、datagram send 64、pending action 256、`execution_profile = LowLatency`、`send_buffering = false`、`datagram_receive = true`、`internal_shutdown_code = 1`、`bind_address_family = PreferIPv4`、`close_timeout_ms = 1000` とする。各既定値の根拠は `TransportConfig` のフィールドコメントに記す。`Connection::connect_with_trust` と `Server::listen_tls` は `config` 引数でこれを受け取り、`Server::accept` で作る接続も同じ設定を引き継ぐ。`Connection::close` は同期的に shutdown を待ち、通常 shutdown と強制 shutdown を各 `close_timeout_ms` で上限づける（最大 2×）。期限超過時は強制 close し、それでも `SHUTDOWN_COMPLETE` が来なければ接続を放棄する。`Connection::begin_close()` / `Connection::poll_close(now_ms, timeout_ms)` は二段階の非ブロッキング shutdown を行い、`SHUTDOWN_COMPLETE` 前に stream handle を解放しない。`QuicSessionPump` にも同じ非ブロッキング close 操作がある。

`native_transport.Connection` の操作は単一の呼び出し元から直列に行い、終了時には `close()` を呼ぶ。自動 finalizer はない。イベントループでは `begin_close()` / `poll_close()` を使う。

TLS のクライアント信頼は `Trust::{System, Roots, Fingerprints, Insecure}` の排他的な値で表し、各値の契約は `trust.mbt` の doc コメント、サーバー証明書の供給と生成は [relay notes](native-relay.md) を正本とする。信頼設定は接続ごとに固定で、TLS ファイルのホットリロードは持たない。`TrustRoots::system = false` はプロセスの環境変数を変更せず、提示された証明書チェーンを MoonBit が指定 PEM だけの専用ストアで検証して `QUIC_PARAM_CONN_PEER_CERTIFICATE_VALID` で結果を返す。信頼ポリシーは MoonBit が所有する: ルート PEM、ホスト名、DNS/IP リテラルの分類（`tls_host_is_ip`）、ホスト名照合フラグ（`native_contracts_generated` の `MOQ_TLS_HOST_FLAG_NO_PARTIAL_WILDCARDS` を `X509_CHECK_FLAG_NO_PARTIAL_WILDCARDS` と C の `_Static_assert` で照合）、検証時刻（`native_unix_time_seconds`）、受理・拒否の判断とエラー文言を MoonBit が決める。OpenSSL FFI は指定 PEM から専用ストアを作り、指定時刻でチェーン・署名・有効期限・ホスト名を検証して、生成済みの `MOQ_TLS_VERIFY_STATUS_*` と OpenSSL の検証エラーをデータとして返す primitive に限定する。入力不正・モード不一致・検証失敗はすべて拒否（fail closed）として扱う。`system = true` は指定 PEM を MsQuic credential に読み込ませ、OpenSSL の既定検証パス（`SSL_CERT_FILE` / `SSL_CERT_DIR` またはビルド時既定を読み取るだけで変更しない）も併せて信頼する。`/certificate.sha256` を提供する平文 HTTP listener は C 側ではなく MoonBit の非ブロッキング状態機械でリクエスト行とパスを判定し、socket 操作だけを POSIX FFI に置く。

送信アクションの実行は `driver` の `SessionDriver` に集約し、アダプターは `SessionTransport` の primitive 操作だけを実装する。`SessionDriverConfig` は送信中の操作数や待機キューの上限、`pending_overflow`（既定 `Backpressure`、`FailSession` で終端失敗）を設定する。`SessionDriver::new` は負値を 0 に正規化する。0 の意味は全 pending 上限で「容量 0」、全 in-flight 上限で「無制限」に統一する（`max_pending_actions` / `max_pending_bytes` が 0 ならデータアクションを 1 つも受け付けず `dispatch` は `TooLarge`、session 出力は action 数上限超過で終端 `PendingOverflow`。`max_pending_notices` / `max_pending_notice_bytes` が 0 なら notice を保持せず `pending_overflow` に従う。`max_pending_opened_streams` が 0 なら最初の opened stream が終端 `PendingOverflow`。`max_deferred_actions` / `max_deferred_bytes` が 0 なら staging 無効）。backpressure 中に pending queue へ入りきらなかったアクションは順序を保った staging に保持し、`max_deferred_actions`（既定 4096）と `max_deferred_bytes`（既定 64 MiB）で上限を設ける。`Backpressure` では session が生成したアクションを順序どおり driver 内に保持し、pending queue に空きができ次第投入する。`receive` が `Backpressure` を返すのは session の notice が drain 待ちの入力側だけで、呼び出し元は transport イベントの供給を止め、notice と opened stream を drain して `pump` した後に再開する。出力側バックプレッシャ（`backpressured()`）は `dispatch` の `QueueFull` と操作供給の停止条件であり、transport イベントの供給は止めない。`dispatch` が `QueueFull` を返した場合、呼び出し元は同じアクションを保持し、空きができた後に再試行する。session 操作自体は繰り返さない。`TooLarge` はバッチまたは単一アクションが上限を超えたことを示し、バッチは順序を保って小さく分割して再ディスパッチできる。単一アクションがバイト上限を超える場合だけは再試行できない。notice はアクションバッチの admission や再試行の対象外であり、`QueueFull` や `TooLarge` でアクションが拒否されてもセッション操作で発生した notice は一度だけ driver の notice queue に届く。pending queue の最小期限と abort 有無は deque から導出し、期限の鏡写し索引を持たない。

transport の `open_stream` は `TransportOpenOutcome::OpenRetry` でローカル上限（ブラウザの WebTransport quota / active-stream 上限など）を通知できる。driver は open を再キューし、セッションを終了せずに transport の進行または `tick` で再試行する。`TransportWriteOutcome::WriteReset` は送信側の失敗であり、driver は peer の `StreamReset` ではなく `SendStopped` に変換する。driver の close code は `@protocol.session_error_internal_error` を使い、ブラウザの close 上限は `@http3.max_close_code` と `@http3.max_close_reason_bytes` を参照する。

driver は開設や書き込みの完了、失敗をセッションイベントに変換する。書き込みのローカル完了と、FIN を含む Stream 全体が transport で確定した `StreamDataCommitted` は別のイベントであり、どちらも相手アプリケーションの処理完了を意味しない。Subgroup Delivery Timeout は Stream 確定まで有効とする。

`SessionDriver` は単一スレッド専用で、公開メソッドと完了 callback は同じスレッド上で直列に呼び出す。別スレッドで完了する transport は callback を driver 所有スレッドへ戻してから呼び出す。driver 内で callback と pump の共有状態をロックして直列化する仕組みは持たない。

`AbortSend` を受けた driver は、そのストリームに残っている未送信アクションを破棄する。session は `AbortSend` を返した時点でそのストリームの保留送信数を閉じるため、GOAWAY の drain は abort した Object stream を待たない。abort 後に遅れて届いた `SendCompleted` は無視してよい。この契約により、アプリケーションが `SendCompleted` を注入して drain を補う必要はない。

## Session の状態所有

`Session` をプロトコル操作の公開 API とし、Request ID、Track Alias、リクエストの応答・終了状態、購読、および Object stream の状態を所有させる。`StreamId` ごとの route・stream kind・受信 buffer・purpose・tombstone/discarded marker・Object/Fetch payload は `StreamTable` の単一エントリが所有し、request family の状態は `RequestTable` が `RequestKey` ごとの `RequestRecord` に集約する。request stream の route は双方向とも閉じた後に tombstone として残して終了後に遅れて届いた event の誤配送を防ぎ、`SessionConfig::max_closed_request_stream_routes` を超えた分は discarded marker へ退避する。session timer は `DeadlineRegistry` が期限キーごとに単一所有し、`next_deadline_ms` は最小期限から導出する。Publisher / Subscriber の利便 API が必要になった場合は、`Session` の操作と通知を使う上位のラッパーとして構築する。

要求の受理段階（pending / accepted / terminal）は共有の `RequestPhase` として扱い、`RequestLifetime` の送受信方向の終了とは別の状態にする。terminal でも `PUBLISH_DONE` 後の Object drain が残るため、stream 数・稼働数・保留中の完了通知と drain 完了条件は `ObjectDrain` に集約する。受信した `PUBLISH_DONE` は `publish_done_drain_timeout_ms` と subscription の delivery timeout の大きい方で timer を張り、Stream Count と観測 stream 数が一致して稼働 stream がなくなった時点で通知を解放する。Stream Count が `2^64-1`（publisher が数を確定できない）の場合は最大値を待てないため、現在開いている stream が閉じた時点で解放し、それ以降に開いた stream は破棄する。これは Draft 22 §9.9 が timer その他の機構を許すことに対応し、遅れて開く stream を届けられない代わりに subscription state が永久に残るのを防ぐ。`PUBLISH_DONE` 受信時に開いている fill fetch は、通知の解放（drain 完了または timer 満了）まで停止しないので、in-flight の fill Object は先に配送される。paused subscription（`FORWARD=0`）への Object / Object Datagram 送信は `SubscriptionNotAccepted` で拒否する。

`Session::publish_state_notify_effects`（driver では `SessionOperations::publish_state_notify`）は publisher 側の受理済み subscription stream に Draft 22 §9.10 の `PUBLISH_STATE_NOTIFY` を送る。許可パラメータは `LARGEST_OBJECT`・`FORWARD`・`LOCATION_FILTER` のみ。`LARGEST_OBJECT` が省略された場合は追跡中の最大公開位置と subscription が既知の `LARGEST_OBJECT` の単調最大を補完し、明示された `LARGEST_OBJECT` が追跡値を超えて進む場合は `note_published_location` で記録する（Group ID カーソルと保留 joining location も同じ前進に合わせて更新される）。送信時に publisher 側の forwarding・filter・joining 状態を更新し、`FORWARD=0` への遷移では開いている Object stream を `AbortSend` する。未処理の `REQUEST_UPDATE` がある間は `RequestUpdatePending` で拒否する。Draft 22 §9.10 により、publisher は subscriber が要求していない subscriber 制御パラメータを `PUBLISH_STATE_NOTIFY` で変更してはならない。`FORWARD` と `LOCATION_FILTER` は scope 上受け付けるが、呼び出し側は subscriber が要求した状態または publisher の現在状態（§9.20.9、§9.20.18）だけを報告する責任を負う。

track 名の逆引きは session が所有する。`track_for_request`、`subscription_track`、`track_alias_for_request`、`track_request_pending` を公開し、`LocalPublishAccepted`、`LocalSubscriptionEnded` / `PeerSubscriptionEnded`、`ObjectReceived`、`ObjectDatagramReceived` の notice には track を載せ、`LocalPublishAccepted` は alias も返す。アプリケーションは track 名だけを目的とした対応表を持たない。

Object の送信も session 側の状態を使う。`send_object_datagram_for_track` は publisher 側の track から forwarding 中の subscription を列挙し、subscription ごとの Track Alias に詰め替えて datagram を返す。`ObjectGroupWriter` は `ObjectStreamToken` と `Session` だけを持つ薄い handle で、Group ID カーソル、Object ID カーソル、finish / abort 状態は session が token ごとに所有する `ObjectGroupState` に置く。`ObjectWriter` も同様に session が所有する partial Object 状態を参照し、writer 側に鏡写しのフィールドを持たない。writer の `rotate` は現在 Group の finish の前提を Group ID の割り当てより先に検査し、Group ID の割り当て後に open や finish が失敗した場合は notice、Group ID カーソル、開いた pending Object stream とその link を戻し、pending send 会計も残さない。128 objects ごとの rotation のような方針はアプリケーション側に残す。

Group ID の採番は session が所有する。`publish_track` と `register_published_track` は `initial_group_id`（既定 0）でローカル公開トラックのカーソルを初期化し、`allocate_group_id` と `open_next_object_group` がカーソルを進める。明示的な `open_object_group` / `open_object_stream`、Object の送信、datagram 送信も、使った Group ID より後ろにカーソルを進める。`ObjectGroupWriter::rotate` はローカル公開では同じカーソルを継続し、それ以外では `group_id + 1` を使う。カーソルは publication が終了しても session が閉じるまで保持される。relay が前の publisher の track location を覚えている場合があるため、publisher を再起動するアプリケーションは保存した `next_group_id` カーソルか `initial_group_id_from_epoch_ms`（1 ミリ秒あたり 1024 Group ID を予約）を `initial_group_id` に渡す。session を跨いだ Group ID の一意性は session では保証できない。

Object の送信は Stream の開設後に受け付ける。大きな Object は `begin_object` で長さを宣言し、`ObjectWriter::write` で分割して渡し、`finish` で入力の完了を検証する。`write` の chunk は driver の待機バイト上限以下にする。既に生成した単一アクションが上限を超えると `TooLarge` からの再試行はできず、Subgroup の abort が必要になる。受信側は Object を一つの値として組み立て、そのバッファの上限は `SessionConfig::max_object_buffer_bytes` で指定する（既定 16 MiB）。

## アプリケーション向けヘルパー

`session` はプロトコル状態機械と primitive な操作・通知だけを提供し、要求のキューイングや peer 要求への応答は上位パッケージ（`subscription_queue`、`replay`）が担う。各パッケージの契約と例は [`src/subscription_queue/README.md`](../src/subscription_queue/README.md) と [`src/replay/README.md`](../src/replay/README.md) を参照する。

`replay` の `TrackHistoryConfig` と `ReplayResponderConfig` の count / byte 上限は `RelayConfig` と同じく `UInt64` で、0 は容量 0（Object / track / 応答 / bytes を保持しない）を意味する。`ReplayResponder` は応答を会計する前に `protocol.range_filters_allow_object` で Range Filter を適用し、session が実際に送る Object 集合と同じ集合で上限を判定する。上限超過となる fill fetch 応答は受理後に abort し、abort 失敗時に `max_pending_fetches` の空きがあれば空応答を queue する。abort も失敗し空きもない場合は応答も abort も送らずに破棄し、受理済み fill fetch は peer または session が終了するまで未応答のまま残る。`TrackHistory` は `Map[String, TrackEntry]`、`ReplayResponder` は単一の応答レコード型で状態を持つ。

`subscription_queue` の readiness は session 通知だけで決める。キューが発行した `SUBSCRIBE` は established 通知まで `Awaiting`、`LocalSubscribeEstablishedNotice` で `Established` になり、update は `Awaiting` の間だけ defer される。未知の request ID は即座に session へ渡して terminal error を返す。キューは pending 作業だけを保持し、受理済みの desired subscription は `Session` が所有する。`SubscriptionQueueConfig::max_entries` はキューのエントリ上限で、0 は新規エントリを受け付けない。

fill fetch は subscription の受理後に `LargestObject` が未確定でも保持し、data stream が届いたときに初期 fill fetch を復元して配送する（REQUEST_UPDATE 由来の fill fetch は更新の Request ID を持ち、evict 後は復元しない）。`fill_latest_parameters(previous_groups)` は Draft 22 §9.20.9 の `RelativeStart(n)` が `largest_group + 1 - n` を意味することを吸収し、`RelativeStart(previous_groups + 1)` を返す（`UInt64::max` で飽和）。`previous_groups = 0` は最大グループのみ、`previous_groups = 1` は最大グループとその 1 つ前のグループを要求する。`Session::subscribe_latest_effects` と `Session::update_subscription_latest_effects`（および driver の `SessionOperations::subscribe_latest` / `update_subscription_latest`）は呼び出し側の `FILL_PARAMETERS` をこの値で置き換える。

`Session::goaway_received()` は peer から control GOAWAY を受信したかを返し、true の間は新規要求が `SessionDraining` で拒否される。`Session::goaway_deadline_ms()` は自分が送った control GOAWAY の期限を返す。`Session::send_goaway_effects`（driver では `send_goaway`）は `@protocol.GoAwayMessage`（New Session URI と timeout）を送る。client role は非空 URI を `ClientGoAwayUriNonEmpty`、8192 bytes 超過を `InvalidGoAwayUri` で拒否し、server は peer から非空 URI の GOAWAY を受信すると `PROTOCOL_VIOLATION` (0x3) で閉じる。control stream または同一 request stream で 2 回目の GOAWAY を受信した場合も `PROTOCOL_VIOLATION` で閉じる。control GOAWAY を受信した後の新規 peer 要求は `REQUEST_ERROR` の `GOING_AWAY` (0x6) で拒否する。`Session::datagram_track(token)` は `send_object_datagram` / `send_object_datagram_for_track` が割り当てた token の送信元 track を返し、保持数は `SessionConfig::max_datagram_token_tracks` で上限づける。

request stream の GOAWAY は `Session::send_request_goaway_effects(stream, message)`（driver では `send_request_goaway`）で送る。送信済みと受信済みの request-stream GOAWAY は別々に追跡し、同じ stream への送信の重複は `UnexpectedMessage`、受信の重複は `PROTOCOL_VIOLATION` とする。timeout 付きの request-stream GOAWAY は期限切れ時に stream を `GOING_AWAY` (stream reset 0x4) で reset し、通常の要求終了 notice を出す。受信側の移行では `Session::request_migration(request_id)` が `RequestMigration`（URI、timeout、track、parameters）を返す。`Session` は新しい URI への接続や要求の自動再発行は行わないため、アプリケーションが `uri` へ再接続して要求を再発行し、旧要求を `cancel_request` で閉じる。旧 stream は GOAWAY の期限でも `GOING_AWAY` で reset される。relay は `RelayConfig::goaway_uri` を drain の GOAWAY に使い、peer から受信した GOAWAY の timeout を接続に保持して peer の drain 期限を `next_deadline_ms` に含めて期限切れで接続を cleanup する。relay は server role の session なので、peer が非空の New Session URI を送った場合は session が `PROTOCOL_VIOLATION` (0x3) で閉じるため、relay は peer の URI を保持しない。

Authorization Token（Draft 22 §8.9）は `@protocol.AuthToken` で表し、`Session` が送受信方向ごとに別の alias 空間を持つ token cache を所有する。受信キャッシュの上限は local SETUP の `MAX_AUTH_TOKEN_CACHE_SIZE`（Option 0x04、省略時 0、bytes、0 は alias 禁止）から決め、alias ごとに Token Type、Token Value、期限切れフラグを保持する。キャッシュ占有量は 16 bytes + Token Value 長で、DELETE で減算し、期限切れでも保持する。受信した AUTHORIZATION TOKEN は `UseValue` に解決して notice に載せ、SETUP の REGISTER が上限を超える場合は USE_VALUE 扱い、SETUP 以外の REGISTER は `AUTH_TOKEN_CACHE_OVERFLOW` (0x13)、既登録 alias の REGISTER は `DUPLICATE_AUTH_TOKEN_ALIAS` (0x14)、未登録 alias は `UNKNOWN_AUTH_TOKEN_ALIAS` (0x17)、期限切れ alias の USE_ALIAS は request error `EXPIRED_AUTH_TOKEN` (0x5) で拒否する。SETUP 内で解決後の `(Token Type, Token Value)` が重複する場合は `MALFORMED_AUTH_TOKEN` (0x16) で閉じる。Token 構造の decode 不能は `KEY_VALUE_FORMATTING_ERROR` (0x6)、server が client SETUP の DELETE/USE_ALIAS を受信した場合は `PROTOCOL_VIOLATION` (0x3) で閉じる。受信 token の解決は request family の早期状態検査より先に行い、メッセージが非 session 理由で拒否されても REGISTER を保持する。peer 要求の受理は `begin_inbound_request` に集約し、Request ID parity/重複検出、peer request map、token 解決、予約名前空間拒否、family 別の早期検査、GOAWAY 拒否の順序を一か所で固定する。`REQUEST_ERROR` は notice 発行前に encode し、拒否時は `SendFin` action を返す。

送信側の outbound alias cache はメッセージの encode と送信 action 生成が成功した後にだけ commit し、encode 失敗時は変更しない。peer SETUP の上限に基づき SETUP の REGISTER alias を purge し、登録に失敗した alias は mapping を破棄する（後続の USE_ALIAS は `OutboundUnknownAuthTokenAlias`）。peer 上限に収まらない outbound REGISTER は USE_VALUE として送り、cache に残さない。SETUP で登録した alias は handshake 完了（peer SETUP 受信）で acknowledged とみなす。メッセージで登録した alias は同じ stream の REGISTER への応答を受信するまで unacknowledged で、別 stream の USE_ALIAS は保存済み type/value の USE_VALUE に書き換え、unacknowledged な REGISTER/USE_ALIAS がある alias の DELETE は `AuthTokenAliasUnacknowledged` で拒否する。応答の追跡は stream 単位で、同じ stream に複数の pending update がある場合は応答ごとに pending use を1つ解除する。ローカル送信の token error は `OutboundDuplicateAuthTokenAlias` / `OutboundUnknownAuthTokenAlias` / `OutboundMalformedAuthToken` として返し、peer 由来の session close とは分離する。`Session::auth_tokens()` は受信キャッシュの登録済み alias を alias 昇順で返し、`Session::expire_auth_token_alias()` は alias を期限切れにする。`register_published_track` の parameters は送信されないローカル metadata のため Authorization Token を `UseValue` に正規化する。outbound parameters 内で解決後の `(Token Type, Token Value)` が重複する場合は `OutboundMalformedAuthToken` で拒否し（alias conflict は `OutboundDuplicateAuthTokenAlias`）、peer SETUP で local limit 超過により downgrade した alias が後続 REGISTER で cache に収まった場合は stale な downgrade 記録を削除する。キャッシュは `max_session_buffered_bytes` とは別枠で、広告した `MAX_AUTH_TOKEN_CACHE_SIZE` 自体を予算とする。

応答メッセージ（RequestOk / RequestError / SubscribeOk / FetchOk）のみを alias の acknowledge とし、PublishStateNotify / PublishDone / RequestUpdate では acknowledge しない。peer PUBLISH stream 上の REQUEST_UPDATE に対する RequestOk / RequestError も acknowledge 対象とする。request stream が応答前に終了・reset・cancel された場合、その stream の pending use を除去し、unacknowledged REGISTER は mapping を purge する（peer に stale cache entry が残り得る）。outbound parameters は API 入口で同期 validate し、`open_*` は prepare と encode が成功した後に stream/route を登録する。local SETUP 内で解決後の `(Token Type, Token Value)` が重複する場合は `Session::new` でエラーにし、peer SETUP の REGISTER が local limit により USE_VALUE に downgrade された場合は同じ SETUP 内の USE_ALIAS を保存済み type/value で解決する（重複なら 0x16）。`desired_subscriptions` は response parameters ではなく outbound SUBSCRIBE parameters を保存時に正規化した snapshot を保持する（REGISTER/USE_ALIAS は現在の outbound cache の登録済み entry または同一メッセージ内の先行 REGISTER で `UseValue` に解決し、未解決 USE_ALIAS は `OutboundUnknownAuthTokenAlias`、DELETE は除去、token 重複は dedup、FILL_PARAMETERS を含むその他パラメータは保持）。accepted update でも outbound update parameters を同じ規則で正規化してマージするため、再接続後の resubscribe は FILL_PARAMETERS を再送して fill fetch を再登録し、新 session の alias 状態に依存しない。`Session::new` に渡した desired subscriptions はそのまま保持し、SETUP 完了後の restore 時に同じ正規化を行う。ローカル送信 token error のカテゴリは State、disposition は LocalMisuse とする（`AuthTokenAliasUnacknowledged` を含む）。

fill fetch は subscription のパラメータ（`GROUP_ORDER`、range filters など）を継承し、inner `FILL_PARAMETERS` が同じ種別を override する。`Session::abort_fetch_effects` は受理済みの peer FETCH / fill fetch の FETCH data stream を `AbortSend` でリセットし、fill fetch の subscription は維持する。peer の standalone `FETCH` の `RelativeStart(n)` は `largest_published_location` から `{largest_group + 1 - n, 0}` に解決し、end は largest object とする。解決した start が largest object より後になる相対指定（通常の group では `NextObject` や `RelativeStart(0)`）や、local publisher はあるが largest が存在しない場合は `INVALID_RANGE` で拒否する。FETCH 到着時に確定した bounds は `PeerFetchBounds::Resolved` として通知し、アプリケーションは再解決しない。local publisher が存在しない track では `PeerFetchBounds::Unresolved` を通知し、アプリケーション（`relay_core` など）が自身の状態から解決する。

`TrackHistoryConfig` と `ReplayResponderConfig` の既定値はそれぞれの `default()` だけに置く。上限はすべて `UInt64` で、count / byte とも `0` は容量 0（Object・track・応答・bytes を保持しない）を意味し、`RelayConfig` と同じ規約に従う。

## セッション設定

`SessionConfig` は session のメモリ上限と route tombstone・完了リクエストの保持数を一か所に集約する public な設定値で、全項目を `UInt64` で表す。`Session::next_deadline_ms()` が返す締切に合わせて、アダプターは `tick` を予約する。

各既定値の根拠は `SessionConfig` のフィールドコメントに記す。

| フィールド | 既定値 | 意味 |
| --- | --- | --- |
| `control_stream_buffer_limit` | 1 MiB | peer control stream の受信バッファ上限。SETUP handshake 中も含む |
| `request_stream_buffer_limit` | 65,545 bytes | 全 request family の受信 request-stream メッセージバッファ上限。peer request と local request の response に共通。`@protocol.max_control_message_bytes()`（最大 vi64 message type 8 bytes + 16-bit Length 2 bytes + 最大 payload 65,535 bytes）から導出する |
| `fetch_data_buffer_limit` | 1 MiB | 受信 FETCH data stream のバッファ上限 |
| `unclassified_stream_buffer_limit` | 1 MiB | 種類確定前の受信 stream header バッファ上限 |
| `max_object_buffer_bytes` | 16 MiB | 1 つの受信 Subgroup / Object を組み立てるバッファ上限 |
| `max_early_datagram_count` | 256 | Track Alias 未確立または受理待ちの request の Object Datagram を保持する件数の上限。超過時は受信 Datagram を破棄する。0 は早期 Datagram バッファリング無効 |
| `max_early_datagram_bytes` | 1 MiB | Track Alias 未確立または受理待ちの request の Object Datagram のエンコード済み合計バイト上限。framing・properties・payload を含み、保持 1 件ごとに 64 バイトのメタデータも session 予算へ計上する。超過時は受信 Datagram を破棄する。0 は容量 0 |
| `max_early_object_streams` | 64 | Track Alias 未確立または受理待ちの request の Subgroup header を持つ受信 Object stream を保持する数の上限。超過時は `UnknownRequest` / `StopReceiving` を返す（未確立 alias では従来どおり、受理待ちの既知 alias でも同様に拒否する）。0 は保持無効で同じ `StopReceiving` 動作 |
| `publish_done_drain_timeout_ms` | 10000 ms | 受信した `PUBLISH_DONE` の Stream Count が揃うのを待つフォールバックの期限（ミリ秒）。実効待機はこの値と subscription の非ゼロ delivery timeout の大きい方。0 は subscription に delivery timeout がない場合のフォールバック timer を無効にし、非ゼロの delivery timeout があれば引き続きその期限で timer が動く。Draft 22 §9.9 の timer SHOULD と、遅れて開く stream の到着を待ち続けて pending 状態が残るのを防ぐために設ける |
| `max_closed_request_stream_routes` | 1024 | 双方向とも閉じた request stream route tombstone と、退避後の discarded marker をそれぞれ保持する FIFO の上限 |
| `max_completed_requests` | 1024 | 完了して参照されなくなったリクエストレコードの保持上限。0 は無制限 |
| `max_peer_update_ids` | 1024 | 解決済み peer `REQUEST_UPDATE` ID の重複検出履歴の上限。0 は無制限 |
| `max_request_updates` | 16 | ローカル SETUP で Draft 22 §9.1.7 MAX_REQUEST_UPDATES (0x08) として広告する値。呼び出し元の `Setup` に 0x08 が既にある場合はそちらを優先し、無い場合にこの値を広告する。実効広告値がそのまま 1 request stream あたりの未応答 peer `REQUEST_UPDATE` 上限となり、超過時は `TOO_MANY_REQUEST_UPDATES` (0x1B) で session を終了する。単位は request stream あたりのメッセージ数。0 は広告を省略し無制限 |
| `max_active_namespaces` | 1024 | 1 つの namespace subscription が追跡する active namespace の上限。受信 `NAMESPACE` の超過は `PROTOCOL_VIOLATION` で session を終了し、ローカル publish は `BufferLimitExceeded` を返す。0 は無制限 |
| `max_datagram_token_tracks` | 256 | `Session::datagram_track` のために保持する Object Datagram token と送信元 track の対応エントリ数の上限。超過時は最も古い token から退避する。0 は無制限 |
| `max_track_validation_entries` | 4096 | Track ごとの malformed-track 検証で保持するエントリ（受信 Object の fingerprint、Subgroup priority/final、Group final、Track final、Prior Gap の範囲）の session 全体の合計上限。1 件を固定 64 バイトとして `max_session_buffered_bytes` に計上する。上限超過時は最も古いエントリから FIFO で退避し、重複・配送モード・優先度・Prior Gap の検出窓が狭くなる。0 は退避せず session の間保持し続ける |
| `max_session_buffered_bytes` | 64 MiB | 全受信バッファと保持メタデータの集約予算。closed route tombstone、discarded marker、保持中の request record（active を含む全保持レコード）、解決済み peer update ID、Track 検証エントリ（1 件 64 バイト）、受信 chunk の保持記憶を計上する。request record は 64 バイト単位で数える。超過する追加は `BufferLimitExceeded`。0 は容量 0 |

バイト上限はバッファ容量であり、`0` はそのバッファに 1 byte も保持できないことを意味する。`max_closed_request_stream_routes`、`max_completed_requests`、`max_peer_update_ids`、`max_request_updates`、`max_active_namespaces`、`max_datagram_token_tracks`、`max_track_validation_entries` の `0` は上限なしを意味する（`max_request_updates` の `0` は MAX_REQUEST_UPDATES を広告せず Draft 22 §9.1.7 の既定値どおり無制限にする。`max_track_validation_entries` の `0` は退避を行わず保持し続け、エントリは引き続き `max_session_buffered_bytes` に計上する）。`max_early_datagram_count` と `max_early_object_streams` の `0` は上限なしではなく早期データの保持を無効にし、Datagram は破棄、Object stream は `StopReceiving` する（未確立 alias では従来どおり、受理待ちの既知 alias でも同様に拒否する）。`max_early_object_streams` の `0` と上限超過時は、受理待ちの既知 alias を含む早期 Object stream に対して `StopReceiving` する。`max_early_datagram_bytes` の `0` は容量 0 であり早期 Datagram を保持しない。`publish_done_drain_timeout_ms` の `0` は subscription に非ゼロの delivery timeout がない場合のフォールバック timer を無効にし、timer に頼らず Stream Count が揃うか stream が閉じるまで待ち続ける。

## session のモジュール境界

`src/session` は 1 パッケージだが、ファイルを責務単位で分ける。

- `session.mbt` / `session_lifecycle.mbt` / `state.mbt` / `deadline_registry.mbt` / `request_goaway.mbt`: `Session` の公開状態、ライフサイクル、時計、`ControlState`、`DeadlineRegistry`（全 session timer の単一所有者で、`next_deadline_ms` は最小期限から導出する）、`RequestGoAwayState`（request-stream GOAWAY のメッセージと送信済みフラグ）、`finish_actions` による送信待ち会計。未送信 action の所有者は `Session::pending_sends` と `pending_datagram_sends` のみで、`finish_actions` が action 配列から計上し、`SendCompleted` / `SendStopped` が減算する。record ごとの送信待ちカウンタは持たない。
- `stream_table.mbt` / `request_table.mbt` / `request_record.mbt` / `request_core.mbt` / `request_phase.mbt` / `request_registry.mbt` / `request_streams.mbt`: `StreamTable` が `StreamId` ごとの route・stream kind・受信 buffer・purpose・tombstone/discarded marker・Object/Fetch payload を単一エントリで所有し、`RequestTable` が `RequestRecord` 集約（family payload・Track Alias・公開位置・joining location・child stream/fetch/token 参照）と派生索引、peer request/update ID を所有する。request stream route と tombstone もここで扱う。
- `requests.mbt` / `request_responses.mbt` / `track_requests.mbt` / `request_cancel.mbt` / `fetch.mbt` / `fetch_data.mbt` / `fetch_response.mbt` / `fill_fetch.mbt` / `namespaces.mbt` / `namespace_subscriptions.mbt` / `namespace_messages.mbt` / `namespace_subscription_lifecycle.mbt` / `subscribe_tracks.mbt` / `track_status.mbt` / `publications.mbt` / `updates.mbt` / `resubscribe.mbt`: family 別の送受信と受理/拒否操作。peer 要求の受理は `peer_requests.mbt` の `begin_inbound_request` に集約する。
- `objects.mbt` / `object_streams.mbt` / `object_datagrams.mbt` / `object_stream_registry.mbt` / `object_stream_host.mbt` / `object_group_writer.mbt` / `object_writer.mbt` / `early_data.mbt` / `delivery.mbt`: Object/Subgroup の送受信、token-keyed writer 状態（`ObjectGroupState`）、早期データ、delivery timeout。
- `auth_token.mbt` / `auth_token_outbound.mbt` / `filters.mbt` / `group_ids.mbt` / `track.mbt` / `track_validation.mbt` / `malformed_track.mbt` / `config.mbt` / `effects.mbt` / `error.mbt` / `notice_*.mbt`: Authorization Token の cache・受信解決・送信準備/確定、filter、Group ID、malformed-track 検証（Track ごとの FIFO が予算を所有し、session 合計は FIFO 長から導出）、設定、effects 契約、エラー分類、通知。
- `client_handshake.mbt` / `server_handshake.mbt` / `setup_handshake.mbt` / `setup_options.mbt`: SETUP 交換と WebTransport 用 SETUP 変換。
- `session_effects_generated.mbt`: 生成物。手で編集しない。

### 時計と peer 入力

peer 入力の処理はローカル前提エラー (`ClockNotInitialized`) を返さない。時計未初期化の間に届いた timeout 付き request-stream GOAWAY は期限なしで受理し、最初の `Clock` イベントで `timeout_ms` から期限を計算して timer に載せる。この武装は時計の初期化遷移で一度だけ行い、期限切れや request stream 終了で期限を消した後に再武装しない。`PUBLISH_DONE` の drain timer も同じく最初の `Clock` で武装する。session は clock-blocked stream map を持たず、buffer に残ったフレームを後から再走査しない。ローカル操作（`send_goaway` や timeout 付き `send_request_goaway`）だけが時計未初期化を `ClockNotInitialized` として返す。

## driver と browser_transport の設定・失敗

`SessionDriverConfig` の `0` / 負値は `SessionDriver::new` が負値を `0` に正規化し、全 pending 上限で「容量 0」、全 in-flight 上限で「無制限」、staging 上限で「staging 無効」として扱う。`max_send_chunk_bytes` の `0`（負値の正規化後を含む）は 1 byte に clamp され、書き込みは 1 byte ずつ進む（空の FIN は空のまま送る）。既定値は in-flight opens 8 / sends 128 / datagrams 32、pending actions 1024 / bytes 16 MiB、send chunk 64 KiB、pending notices 1024 / bytes 16 MiB、opened streams 1024、deferred actions 4096 / bytes 64 MiB、`pending_overflow = Backpressure`。

`WebTransportConfig` の既定値と `0` の意味は次のとおり。`WebTransportConnection::connect` が負値を `0` に正規化する。

| フィールド | 既定値 | 意味 |
| --- | --- | --- |
| `max_stream_events` | 256 | 接続あたりの stream event キュー上限。0 は全 event を `EventQueueCount` で拒否 |
| `max_stream_event_bytes` | 1 MiB | stream event payload のキュー上限。0 は非空 payload を `EventQueueBytes` で拒否 |
| `max_pending_stream_opens` | 64 | ブラウザ promise 待ちのローカル open 上限。0 は全ローカル open を拒否（`OpenRetry` として再試行可能） |
| `max_active_incoming_streams` | 64 | peer が開いた active stream 上限。到達時は `ActiveStreamLimit` で新 stream を drop。0 は全 peer stream を drop |
| `max_active_outgoing_streams` | 64 | ローカル open の active stream 上限。0 は全ローカル open を拒否（`OpenRetry`） |
| `max_pending_stream_sends` / `max_pending_stream_send_bytes` | 256 / 1 MiB | stream write キュー上限。0 は容量 0 で `Retry` |
| `max_pending_datagram_sends` / `max_pending_datagram_send_bytes` | 64 / 1 MiB | datagram send キュー上限。0 は容量 0 で `Retry` |
| `max_pending_datagram_receives` / `max_pending_datagram_receive_bytes` | 256 / 1 MiB | 受信 datagram キュー上限。到達時は `DatagramReceiveQueueFull` |
| `handshake_timeout_ms` | 10000 ms | WebTransport `ready` 待ちの上限。0 は timeout 無効 |

ブラウザのローカル stream open 上限（`QuotaExceededError`、active-stream 上限、pending open 上限）は `TransportOpenOutcome::OpenRetry` に分類し、driver はセッションを終了せず open を再キューする。接続全体の失敗だけが `OpenFailed` になる。datagram の `DatagramTooLarge` など datagram 単位の失敗は `DatagramSendFailed` として datagram だけを失敗させ、`Fatal` は接続全体の失敗に限る。

ブラウザ facade の終端失敗は `WebTransportSessionFailure::{Driver(@driver.SessionDriverFailureReason), HandshakeTimeout}` で表し、driver の `SessionDriverFailureReason` は facade 専用の variant を持たない。session setup/start の `SessionError` は `SessionDriver::abort_with_session_error` を通して `SessionError(...)` のまま記録する。

ブラウザの close 上限は `@http3.max_close_code`（32-bit 最大）と `@http3.max_close_reason_bytes`（1024 bytes）を参照し、内部エラー close code は `@protocol.session_error_internal_error` を使う。WebTransport 用 SETUP 変換は `@session.setup_for_webtransport` を単一情報源とし、`browser_transport` と `interop_runner` はそれを呼ぶ。

生成物は fail-closed に検証する。`scripts/generate-session-effects.py` は `@effects-api` マーカーの無い public `Session` / writer メソッドを拒否し、`scripts/generate-driver-operations.py` は action-only メソッドを持たない public メソッドを `SESSION_SPECIAL_CASES` / `WRITER_SPECIAL_CASES` か除外リストで明示的に分類することを要求する。`direct` 操作は純粋な読み取りであり、prepare/commit を通らず時計を進めず notice も出さないことをテストで固定する。
