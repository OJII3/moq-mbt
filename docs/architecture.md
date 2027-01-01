# 設計メモ

## 対象

MoQ Transport Draft 22 を実装する。プロトコルのバージョンはトランスポートでの交渉結果からセッション作成時に明示し、セッション中は固定する。受信データからバージョンを推測しない。

## バージョンと実装情報

Draft 22 のバージョン表、ALPN、実装名の単一情報源は `protocol` の `version.mbt` に置く。`implementation_version` は `moon.mod` の `version` と手動同期し、`scripts/check-version-sync.sh` が一致と実装名のハードコード不在を検証する。relay は `moq-mbt-relay`、native probe は `moq-mbt` を product 名として使う。

ネイティブの `Connection` は offering した `Version` と交渉結果を保持する。`Connection::connect_with_trust` / `Server::listen_tls` は `version~`（既定 `Draft22`）を受け取り、`Server::accept` は listener の offering を引き継ぐ。`Server::listen_tls(..., webtransport=true)` は raw QUIC の ALPN と `h3` を同じ listener で提供する。クライアントは `Connection::connect_with_trust` で単一の MoQ ALPN を提示し、`Connection::connect_with_alpn` で `extra_alpn` を含む順序付き ALPN を提示できる。`Connection::connect_h3_with_trust` は `h3` のみを提示して WebTransport 接続を開始する。交渉 ALPN が `h3` の場合は `WebTransportConnection` が HTTP/3 / WebTransport セッションを扱う。未対応の ALPN を交渉した接続はセッションを作らず閉じる。relay は handshake 中の接続を listener の offering でセッション化し、`Connected` 到着時に交渉 ALPN と照合する。`Connected` 時に `negotiated_alpn()` が失敗した場合や `None` の場合は交渉結果がないため接続を閉じる。`NativeClient` と native probe も handshake 後に交渉結果を取得できない場合は offering にフォールバックせず fail closed で失敗する。`NativeClient` は `NativeConnectionOps::negotiated_version` を使い、raw QUIC では ALPN、`WebTransportConnection` では `WT-Protocol` から選んだ MoQ `Version` を得る（WebTransport の TLS ALPN は `h3` のまま）。

WebTransport はブラウザの subprotocol 交渉結果が `ready` 解決時にしか見えないため、`WebTransportConnection` は交渉済み `Version` を `ready` 解決時に記録し、`WebTransportSessionDriver::from_setup` は交渉済みならそれを、解決前なら offering した `Version` を使う。`ready` は offering 以外の subprotocol を `ProtocolError` として拒否する。`setup_for_webtransport` は WebTransport の URL が供給する Native 専用の PATH / AUTHORITY オプションを除いた SETUP を作るため `browser_transport` が提供する。ネイティブの WebTransport 接続は TLS ALPN を `h3` のまま維持し、MoQ の version は WebTransport の subprotocol (`moqt-22`) で決める。ネイティブサーバーは `http3.Server` と `native_relay/connection.mbt` の H3 アダプターを使い、MoQ `Session` は WebTransport セッション確立後に `SessionRole::Server` で開始する。ネイティブクライアントは `http3.Client` の Sans-I/O 状態機械を持ち、`native_transport.WebTransportConnection` が `ConnectionOps` / `NativeConnectionOps` を実装して `QuicSessionDriver` から raw QUIC と同じ契約で使えるようにする。クライアントはサーバーの SETTINGS が `SETTINGS_ENABLE_WEBTRANSPORT=1` を示すまで extended CONNECT を送らず、応答の `:status=2xx` と `wt-protocol` を検証する。`Sec-Webtransport-Http3-Draft` 応答ヘッダは draft-02 では必須だが、Chromium 159 や aiomoqt が省略することがあるため欠落を許容し、存在して `draft02` 以外なら拒否する。SETUP からは PATH / AUTHORITY を除き、CLOSE_WEBTRANSPORT_SESSION capsule + FIN、Quarter Stream ID prefix の datagram、WT ストリーム preamble、reset/stop のエラーコード変換をアダプターで行う。datagram の Quarter Stream ID prefix は RFC 9297 の形式、エラーコード範囲は Chromium 159 が使う 32-bit の `0x52e4a40fa8db..0x52e5ac983162` を使う（draft-02 の古い 8-bit 範囲や 16-bit stream ID prefix とは異なる意図的な差分）。セッション確立前の datagram は破棄し、ストリームだけを上限付きで保持する。`http3` の上限は request field section 16 KiB、control frame 16 KiB、CLOSE 理由 1024 bytes、セッション確立前のバッファは 64 streams / 64 KiB per stream / 1 MiB per connection とし、`constants.mbt` の定数で管理する。

## パッケージ構成

`session` は MsQuic や WebTransport の API に依存しない Sans-I/O の状態機械とし、`native_transport` と `browser_transport` は共有の `SessionDriver` と `SessionTransport` 契約を使って固有の I/O と facade だけを提供する。`relay_core` は Sans-I/O のリレー状態機械で、`native_relay` は QUIC listener・接続・時計を供給する薄いアダプターに留める。`http3` は MsQuic の raw QUIC ストリームと datagram の上で動く Sans-I/O の HTTP/3・WebTransport のサーバー処理とクライアント処理を持ち、ネイティブの `native_transport.WebTransportConnection` は `Connection` と `http3.Client` を接続するアダプターに留める。probe と relay の実行ファイルは `src/cmd` に置く。

| パッケージ | 責務 | target | 主な依存先 | proof_enabled |
| --- | --- | --- | --- | --- |
| `protocol` | Draft 22 のワイヤコーデック、制御・データメッセージ、SETUP、バージョン/ALPN、実装名 | 全ターゲット（既定） | `primitives`, `vi64` | false |
| `primitives` | 期限・範囲・フィルター・保留予算などの純粋なプリミティブ | 全ターゲット（既定） | `moonbitlang/core/encoding/utf8` | true |
| `lifecycle` | Request ID/Track Alias 採番、リクエスト終了、Object drain/write の状態機械 | 全ターゲット（既定） | なし | true |
| `vi64` | Draft 22 vi64 と QUIC 62-bit varint のコーデック | 全ターゲット（既定） | なし | true |
| `session` | Sans-I/O の MoQ セッション状態機械（SETUP、要求、購読、Object stream、FETCH、Group ID） | 全ターゲット（既定） | `lifecycle`, `primitives`, `vi64`, `protocol` | false |
| `driver` | `SessionEffects` の回収、送信アクションのルーティング、単調時計、バックプレッシャ | 全ターゲット（既定） | `primitives`, `protocol`, `session` | false |
| `http3` | HTTP/3 と WebTransport over HTTP/3 draft-02 の Sans-I/O サーバー/クライアント | 全ターゲット（既定） | `vi64`, `protocol` | false |
| `relay_core` | Sans-I/O のリレー状態機械（track/namespace、キャッシュ、転送、FETCH、GOAWAY） | 全ターゲット（既定） | `driver`, `primitives`, `protocol`, `session` | false |
| `native_transport` | MsQuic の QUIC 接続・サーバー、TLS、WebTransport アダプター、`QuicSessionDriver`、`NativeClient` | native | `driver`, `http3`, `protocol`, `session` | false |
| `native_relay` | `RelayCore` に QUIC listener・接続・時計を供給するリレーサーバーアダプター | native | `driver`, `http3`, `primitives`, `native_transport`, `protocol`, `relay_core` | false |
| `browser_transport` | ブラウザ WebTransport の接続・transport アダプターと `BrowserClient` facade | js | `driver`, `primitives`, `protocol`, `session`, `mizchi/js_*` | false |
| `subscription_queue` | `SUBSCRIBE` / `REQUEST_UPDATE` のキューイングと再試行 | 全ターゲット（既定） | `driver`, `primitives`, `protocol`, `session` | false |
| `replay` | 有界メモリ履歴と peer `SUBSCRIBE` / `FETCH` / fill fetch 応答 | 全ターゲット（既定） | `driver`, `primitives`, `protocol`, `session` | false |
| `interop_fixture` | interop client と probe が共有する payload fixture | 全ターゲット（既定） | `moonbitlang/core/encoding/utf8` | false |
| `interop_runner` | `moq-interop-runner` test client と probe 用ヘルパー | native | `driver`, `primitives`, `native_transport`, `protocol`, `session` | false |
| `test_support` | `ScriptedTransport` と `FakeClock` などの公開テストサポート | 全ターゲット（既定） | `driver`, `protocol`, `session` | false |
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
- `*.mbtp` は `proof_enabled = true` のパッケージ（`primitives`、`lifecycle`、`vi64`）に置く手書き proof で、生成物ではない。`moon prove` が検証する。
- `lifecycle` の `ObjectDrainState` は private フィールドと `Result` を返す total な遷移（`note_open` / `note_close`）で `active_streams <= observed_streams` を構築時に保証する。`ObjectDrainCounters` は互換用のスナップショットとして残す。Request ID は `RequestIdRole` を受け取る `allocate_request_id_for_role` と、role とカーソルを所有する `RequestIdAllocator` がパリティと枯渇を保証する。
- `vi64` の proof は `write_vi64_at` / `encode_vi64` / `decode_vi64_view` のバイト列と幅・オフセット・オーバーフロー境界を対象にする。`Byte.to_int` と `UInt64.of_int` は prelude の logic function を `#proof_import` し、`to_byte` / `to_uint64` / `unsafe_reinterpret_as_bytes` は契約付きの axiomatized helper に閉じ込める。

### パッケージとファイル命名

- ライブラリパッケージは `src/` 直下に役割名で置き、`moq_` などの実装名 prefix を付けない。
- プラットフォームアダプターは `native_transport`、`browser_transport`、`native_relay` とし、対応プラットフォームを名前で示す。
- テスト・計測・probe 用の support パッケージは `test_support`、`interop_fixture`、`interop_runner` とする。
- 実行ファイルは `src/cmd/<binary_name>` に置く。
- MoonBit の example は `src/examples/<name>` に置く。`moon.mod` の `source = "src"` のため、MoonBit パッケージでないブラウザアプリなどは top-level の `examples/<name>` に置く。
- blackbox test は `*_test.mbt`、whitebox test は `*_wbtest.mbt` とする。
- 非推奨 API の alias は各パッケージの `deprecated.mbt` に置く（方針は `AGENTS.md`）。

## ロール境界

`Session` はクライアント専用ではなく、SETUP 後のプロトコル状態機械とリクエスト・購読・Object の状態を所有するロール非依存の公開 API とする。`Session::new(role, ...)` は `SessionRole::{Client, Server}` を明示させ、Request ID の採番・検証パリティと SETUP 交換の方向をロールに従わせる。クライアント側 SETUP 交換は `ClientHandshake`、サーバー側は `ServerHandshake` が担当する。`BrowserClient` はクライアント専用 facade として残る。リレーサーバーの調停・転送・キャッシュは `relay_core` が同じ `Session` と `SessionDriver` の上に構築する。

## リレーサーバー

`RelayCore` はネットワーク I/O やプラットフォーム時計を持たない Sans-I/O のリレー状態機械で、`driver`、`primitives`、`protocol`、`session` に依存し、`native_transport` には依存しない。datagram 送信可否は `relay_core` 自身の値型 `RelayDatagramCapability` で受け取り、`native_transport` の `DatagramSendCapability` は `native_relay` のアダプターが変換する。各接続は `RelayConnectionPort` のコールバックだけを通じて操作し、`RelayCore::cycle(now_ms)` が注入された単調時刻で期限切れ・driver 出力・cleanup を進める。`RelayCore` は自身の単調時計を所有し、`advance_time(now_ms)` で clamp した実効時刻を保存・返却する。`RelayConnectionPort` は `set_time` で core の現在時刻を受け取り、core は時刻を観測しうるコールバックの前に必ず呼ぶ。`RelayServer` は `native_transport.Server` で raw QUIC と `h3` 接続を受け付け、接続ラッパーが交渉 ALPN で raw MoQ と HTTP/3/WebTransport を振り分け、`SessionRole::Server` の `Session` と `QuicSessionPump` を生成してポートを `RelayCore` に登録する。単一スレッドのイベントループは `RelayEngine[C]` に抽出し、listener と接続の transport 操作を trait で抽象化する。

track と namespace のハブおよび上限付きキャッシュを `Session` の外側に置くことで、各接続のプロトコル状態とリレー全体の状態を分離する。リレーが生成する観測可能なメッセージの順序は決定的にし、connection ID、track key、namespace key、各 map の key 順に走査する。

`RelayConfig` の既定値は `RelayConfig::default()` だけに置き、`TrackCache` は明示的な上限で生成する。

既定値と 0 の意味は `RelayConfig` の doc コメントと次の表に記す。

| フィールド | 既定値 | 意味 |
| --- | --- | --- |
| `max_cache_bytes_per_track` | 64 MiB | track ごとのキャッシュ上限 |
| `max_cached_objects_per_track` | 65536 | track ごとに保持する Object 数上限 |
| `max_cache_bytes_total` | 256 MiB | 全 track キャッシュの合計上限。超過時はキャッシュせず `cache_rejected_objects` に数える |
| `max_tracks` | 1024 | 上限到達時は再利用可能な track の cache を破棄して枠を再利用し、できなければ `EXCESSIVE_LOAD` |
| `max_pending_subscriptions` | 256 | 保留中の rendezvous 購読の上限。0 は保留中の rendezvous 購読をすべて拒否する |
| `max_rendezvous_timeout_ms` | 60000 | rendezvous 購読の待機時間上限（ミリ秒）。0 は待機を 0 ms に制限する |
| `max_buffered_bytes_per_destination` | 16 MiB | 下流 target または relayed upstream FETCH job ごとに保持するフレームの上限。各フレームは固定 16 bytes と payload・properties のバイト数で数える |
| `max_buffered_bytes_total` | 256 MiB | relay 全体の送信バッファ上限。送信 target キュー、開設待ち target バッファ、relayed upstream FETCH job バッファ、peer FETCH 応答 emission、キュー済み Object Datagram、track cache を合算する |
| `max_buffered_bytes_per_connection` | 64 MiB | 接続単位の送信バッファ上限。キュー済み Object Datagram も含む。0 はその接続で送信バッファを持てない |
| `max_fetch_response_bytes` | 64 MiB | 接続単位で peer FETCH 応答の未送信 emission を制限する。0 はキューなし |
| `max_link_queued_bytes` | 4 MiB | 開設済み link の送信キュー上限。その link にキューされた Object Datagram のバイト数（固定 16 bytes と payload・properties）も制限し、超過した Datagram は破棄する |
| `link_overflow_policy` | `DropFrames` | 開設済み Object stream の送信キュー超過時の挙動。`AbortTarget` は target を retire する。キュー済み Object Datagram はどちらの設定でも破棄し、`dropped_datagrams` と `link_overflows` に数える |
| `max_connections` | 1024 | 超過接続は登録せず閉じる |
| `max_namespaces` | 1024 | 新規 namespace の publication を `EXCESSIVE_LOAD` で拒否する |
| `max_upstream_fetch_jobs` | 256 | 新規 upstream FETCH を `EXCESSIVE_LOAD` で拒否する |
| `max_request_wait_ms` | 60000 | relayed upstream FETCH job、`SUBSCRIBE_TRACKS` 起点の outgoing `PUBLISH`、停止 link の drain 期限、peer FETCH 応答の stream 開設待ちの待機締切。0 は無期限 |
| `max_failures` | 1024 | `take_failures` が drain する `RelayFailure` の保持上限。超過分は `failure_overflows` に数えてキューを増やさない。0 は失敗詳細を記録しない |
| `max_filter_ranges` | 64 | SETUP で広告する範囲数上限 |
| `max_auth_token_cache_size` | 0 | SETUP で広告する Authorization Token キャッシュ上限（bytes）。0 は Draft 22 §9.1.3 の既定どおり alias 禁止で、SETUP の REGISTER は USE_VALUE 扱い、SETUP 以外の REGISTER は `AUTH_TOKEN_CACHE_OVERFLOW` (0x13) で session を閉じる |
| `goaway_timeout_ms` | 5000 | relay が送る GOAWAY の timeout かつ core の drain 期限。0 は timeout を広告せず session の drain のみに委ねる |
| `goaway_uri` | `b""` | relay が送る GOAWAY の New Session URI。空は URI を広告せず現在の接続を再利用する。server role の session でのみ非空にでき、client role では `ClientGoAwayUriNonEmpty`、8192 bytes 超過では `InvalidGoAwayUri` になる。drain 時に `InvalidGoAwayUri` となった接続は GOAWAY を送らず失敗を記録して cleanup する |
| `publish_done_retry_ms` / `publish_done_retry_max_ms` | 10 ms / 1000 ms | `PUBLISH_DONE` が `ObjectStreamsStillOpen` で拒否された際の指数バックオフ。`publish_done_retry_ms` の 0 は 1 ms として扱う |
| `priority_scheduling` | `true` | Draft 22 §5.1.2 の優先度スケジューラを有効にする boolean。`true` は購読者優先度、配信者優先度、group order、fill/subscription の順で下流 subscription Object、fill fetch emission、Object Datagram を並べる。standalone FETCH 応答と relayed upstream FETCH job のバッファはスケジュールせず FIFO で drain する。`false` は全キューを到着順（グローバル FIFO）で drain する。0 や単位の概念はない |
| `session_config` / `driver_config` / `transport_config` | 各 `default()` | 各接続へ渡す設定。`session_config.max_request_updates` は非ゼロなら Draft 22 §9.1.7 の MAX_REQUEST_UPDATES (0x08) として relay の SETUP で広告される |

## セッションとトランスポートの境界

セッションはネットワーク I/O やスレッドを持たない Sans-I/O の状態機械とする。受信バイト列や datagram、ストリームイベント、明示的な時刻更新を入力として受け取り、状態を変える操作は `receive_effects` や `*_effects` 系の関数から `SessionEffects { actions, notices }` を返す。呼び出し元は `actions` の `SessionAction` を順序どおりトランスポートへ実行し、同じ値の `notices` の `SessionNotice` をアプリケーションへ届ける。生の `Session` を直接使う場合もこの契約に従い、別の notice キューを後から回収する必要はない。`SessionDriver` は各境界で session の effects を自動的に回収して notice queue へ積み、単一の単調時計を所有する。`SessionDriver::operations()` が返す handle は各操作で effects を回収し、時計を進め、返された `SessionAction` を上限付き保留 queue と pump に流す。エラーは `SessionOperationError` で session の拒否 (`Session`) と driver の終端失敗 (`Driver`) を区別する。

セッションと driver の境界では、Request ID、Stream ID、Track Alias、Object stream token、Object Datagram token を別の newtype（`RequestId`、`StreamId`、`TrackAlias`、`ObjectStreamToken`、`DatagramToken`）で表す。ワイヤ上の Request ID、終了コード、締切時刻（ミリ秒）、Object/Group ID などは `UInt64` として扱い、raw な stream 参照や datagram send ID はバックエンド境界でのみ変換する。

Native 側は `QuicSessionTransport` が `ConnectionOps` trait 越しに `SessionTransport` の primitive 操作を実装する。`QuicSessionDriver` は `QuicSessionPump` を所有し、アプリ向け facade を提供する。driver は `driver_config` と `clock` を受け取り、単一の単調時計（既定は `@native_transport.monotonic_now_ms()`）を session と共有する。Browser 側の `WebTransportSessionDriver` と `BrowserClient` も同じ `SessionDriver` と `SessionTransport` 契約を使う。`NativeClient` は `NativeConnectionOps` 越しに接続を扱う最小のブロッキング facade で、接続、交渉 ALPN からの `Version` 選択、セッション作成、driver 作成、handshake 待機を一括で行う。

ネイティブ transport の上限は `TransportConfig` で設定し、peer の QUIC 上限（`max_peer_bidi_streams` / `max_peer_unidi_streams`）、ローカル stream 表容量（`max_local_streams`）、アダプターの active stream 上限（`max_active_incoming_streams` / `max_active_outgoing_streams`）を分離する。incoming と outgoing の active 上限を独立にしているのは、ローカルが開く stream が peer から受理する stream の枠を消費せず、片方向の上限到達がもう片方向の open や受理を妨げないようにするためである。ローカル表容量や outgoing active 上限に達したローカル open は `Retry` になり、接続を閉じない。peer が開いた stream がローカル表または incoming active 上限に達した場合は、その stream だけを閉じて `SessionNotice::StreamDropped` で理由をアプリケーションへ返す。受信イベント数・受信バイト数のキュー上限に達した場合は、該当 stream の受信 callback を停止し、キューが `resume_queued_events` / `resume_queued_bytes` 以下になるまで再開しない。実行中の callback が保持する分だけは上限を超え得る。`TransportFailed` は接続全体の I/O が継続できない場合に限る。

`TransportConfig` の既定値は受信キュー 1 MiB / 256 件、再開しきい値 512 KiB / 128 件、ローカル表 64、active incoming / outgoing 64、peer bidi / unidi 64、handshake 10 s、idle 30 s、datagram send 64、`execution_profile = LowLatency`、`send_buffering = false`、`datagram_receive = true`、`internal_shutdown_code = 1`、`bind_address_family = PreferIPv4`、`close_timeout_ms = 1000` とする。各既定値の根拠は `TransportConfig` のフィールドコメントに記す。`Connection::connect_with_trust` と `Server::listen_tls` は `config` 引数でこれを受け取り、`Server::accept` で作る接続も同じ設定を引き継ぐ。`Connection::close` は同期的に shutdown を待ち、通常 shutdown と強制 shutdown を各 `close_timeout_ms` で上限づける（最大 2×）。期限超過時は強制 close し、それでも `SHUTDOWN_COMPLETE` が来なければ接続を放棄する。`Connection::begin_close()` / `Connection::poll_close(now_ms, timeout_ms)` は二段階の非ブロッキング shutdown を行い、`SHUTDOWN_COMPLETE` 前に stream handle を解放しない。`QuicSessionPump` にも同じ非ブロッキング close 操作がある。

`native_transport.Connection` の操作は単一の呼び出し元から直列に行い、終了時には `close()` を呼ぶ。自動 finalizer はない。イベントループでは `begin_close()` / `poll_close()` を使う。

TLS のクライアント信頼は `Trust::{System, Roots, Fingerprints, Insecure}` の排他的な値で表し、各値の契約は `trust.mbt` の doc コメント、サーバー証明書の供給と生成は [relay notes](native-relay.md) を正本とする。信頼設定は接続ごとに固定で、TLS ファイルのホットリロードは持たない。`/certificate.sha256` を提供する平文 HTTP listener は C 側ではなく MoonBit の非ブロッキング状態機械でリクエスト行とパスを判定し、socket 操作だけを POSIX FFI に置く。

送信アクションの実行は `driver` の `SessionDriver` に集約し、アダプターは `SessionTransport` の primitive 操作だけを実装する。`SessionDriverConfig` は送信中の操作数や待機キューの上限、`pending_overflow`（既定 `Backpressure`、`FailSession` で終端失敗）を設定する。backpressure 中に pending queue へ入りきらなかったアクションは順序を保った staging に保持し、`max_deferred_actions`（既定 4096）と `max_deferred_bytes`（既定 64 MiB）で上限を設ける。0 または負値は staging を無効にし（負値は 0 に正規化する）、上限を超えた staging は `PendingOverflow` で driver を終端失敗にする。`Backpressure` では session が生成したアクションを順序どおり driver 内に保持し、pending queue に空きができ次第投入する。`receive` が `Backpressure` を返すのは session の notice が drain 待ちの入力側だけで、呼び出し元は transport イベントの供給を止め、notice と opened stream を drain して `pump` した後に再開する。出力側バックプレッシャ（`backpressured()`）は `dispatch` の `QueueFull` と操作供給の停止条件であり、transport イベントの供給は止めない。`dispatch` が `QueueFull` を返した場合、呼び出し元は同じアクションを保持し、空きができた後に再試行する。session 操作自体は繰り返さない。`TooLarge` はバッチまたは単一アクションが上限を超えたことを示し、バッチは順序を保って小さく分割して再ディスパッチできる。単一アクションがバイト上限を超える場合だけは再試行できない。notice はアクションバッチの admission や再試行の対象外であり、`QueueFull` や `TooLarge` でアクションが拒否されてもセッション操作で発生した notice は一度だけ driver の notice queue に届く。

driver は開設や書き込みの完了、失敗をセッションイベントに変換する。書き込みのローカル完了と、FIN を含む Stream 全体が transport で確定した `StreamDataCommitted` は別のイベントであり、どちらも相手アプリケーションの処理完了を意味しない。Subgroup Delivery Timeout は Stream 確定まで有効とする。

`SessionDriver` は単一スレッド専用で、公開メソッドと完了 callback は同じスレッド上で直列に呼び出す。別スレッドで完了する transport は callback を driver 所有スレッドへ戻してから呼び出す。driver 内で callback と pump の共有状態をロックして直列化する仕組みは持たない。

`AbortSend` を受けた driver は、そのストリームに残っている未送信アクションを破棄する。session は `AbortSend` を返した時点でそのストリームの保留送信数を閉じるため、GOAWAY の drain は abort した Object stream を待たない。abort 後に遅れて届いた `SendCompleted` は無視してよい。この契約により、アプリケーションが `SendCompleted` を注入して drain を補う必要はない。

## Session の状態所有

`Session` をプロトコル操作の公開 API とし、Request ID、Track Alias、リクエストの応答・終了状態、購読、および Object stream の状態を所有させる。双方向の request stream からプロトコル上の所有者への索引は `Session` の単一の route map に集約し、request stream の route は双方向とも閉じた後に tombstone として残して終了後に遅れて届いた event の誤配送を防ぐ。tombstone は `SessionConfig::max_closed_request_stream_routes` で上限を設け、上限超過時は最も古い closed route から退避する。Publisher / Subscriber の利便 API が必要になった場合は、`Session` の操作と通知を使う上位のラッパーとして構築する。

要求の受理段階（pending / accepted / terminal）は共有の `RequestPhase` として扱い、`RequestLifetime` の送受信方向の終了とは別の状態にする。terminal でも `PUBLISH_DONE` 後の Object drain が残るため、stream 数・稼働数・保留中の完了通知と drain 完了条件は `ObjectDrain` に集約する。受信した `PUBLISH_DONE` は `publish_done_drain_timeout_ms` と subscription の delivery timeout の大きい方で timer を張り、Stream Count と観測 stream 数が一致して稼働 stream がなくなった時点で通知を解放する。Stream Count が `2^64-1`（publisher が数を確定できない）の場合は最大値を待てないため、現在開いている stream が閉じた時点で解放し、それ以降に開いた stream は破棄する。これは Draft 22 §9.9 が timer その他の機構を許すことに対応し、遅れて開く stream を届けられない代わりに subscription state が永久に残るのを防ぐ。`PUBLISH_DONE` 受信時に開いている fill fetch は、通知の解放（drain 完了または timer 満了）まで停止しないので、in-flight の fill Object は先に配送される。paused subscription（`FORWARD=0`）への Object / Object Datagram 送信は `SubscriptionNotAccepted` で拒否する。

`Session::publish_state_notify_effects`（driver では `SessionOperations::publish_state_notify`）は publisher 側の受理済み subscription stream に Draft 22 §9.10 の `PUBLISH_STATE_NOTIFY` を送る。許可パラメータは `LARGEST_OBJECT`・`FORWARD`・`LOCATION_FILTER` のみ。`LARGEST_OBJECT` が省略された場合は追跡中の最大公開位置と subscription が既知の `LARGEST_OBJECT` の単調最大を補完し、明示された `LARGEST_OBJECT` が追跡値を超えて進む場合は `note_published_location` で記録する（Group ID カーソルと保留 joining location も同じ前進に合わせて更新される）。送信時に publisher 側の forwarding・filter・joining 状態を更新し、`FORWARD=0` への遷移では開いている Object stream を `AbortSend` する。未処理の `REQUEST_UPDATE` がある間は `RequestUpdatePending` で拒否する。Draft 22 §9.10 により、publisher は subscriber が要求していない subscriber 制御パラメータを `PUBLISH_STATE_NOTIFY` で変更してはならない。`FORWARD` と `LOCATION_FILTER` は scope 上受け付けるが、呼び出し側は subscriber が要求した状態または publisher の現在状態（§9.20.9、§9.20.18）だけを報告する責任を負う。

track 名の逆引きは session が所有する。`track_for_request`、`subscription_track`、`track_alias_for_request`、`track_request_pending` を公開し、`LocalPublishAccepted`、`LocalSubscriptionEnded` / `PeerSubscriptionEnded`、`ObjectReceived`、`ObjectDatagramReceived` の notice には track を載せ、`LocalPublishAccepted` は alias も返す。アプリケーションは track 名だけを目的とした対応表を持たない。

Object の送信も session 側の状態を使う。`send_object_datagram_for_track` は publisher 側の track から forwarding 中の subscription を列挙し、subscription ごとの Track Alias に詰め替えて datagram を返す。`ObjectGroupWriter` は `open_object_group` が返す `ObjectStreamToken` ベースの thin な handle で、Object ID の採番、`rotate`、FIN 待ち、abort を session の状態だけで説明する。128 objects ごとの rotation のような方針はアプリケーション側に残す。

Group ID の採番は session が所有する。`publish_track` と `register_published_track` は `initial_group_id`（既定 0）でローカル公開トラックのカーソルを初期化し、`allocate_group_id` と `open_next_object_group` がカーソルを進める。明示的な `open_object_group` / `open_object_stream`、Object の送信、datagram 送信も、使った Group ID より後ろにカーソルを進める。`ObjectGroupWriter::rotate` はローカル公開では同じカーソルを継続し、それ以外では `group_id + 1` を使う。カーソルは publication が終了しても session が閉じるまで保持される。relay が前の publisher の track location を覚えている場合があるため、publisher を再起動するアプリケーションは保存した `next_group_id` カーソルか `initial_group_id_from_epoch_ms`（1 ミリ秒あたり 1024 Group ID を予約）を `initial_group_id` に渡す。session を跨いだ Group ID の一意性は session では保証できない。

Object の送信は Stream の開設後に受け付ける。大きな Object は `begin_object` で長さを宣言し、`ObjectWriter::write` で分割して渡し、`finish` で入力の完了を検証する。`write` の chunk は driver の待機バイト上限以下にする。既に生成した単一アクションが上限を超えると `TooLarge` からの再試行はできず、Subgroup の abort が必要になる。受信側は Object を一つの値として組み立て、そのバッファの上限は `SessionConfig::max_object_buffer_bytes` で指定する（既定 16 MiB）。

## アプリケーション向けヘルパー

`session` はプロトコル状態機械と primitive な操作・通知だけを提供し、要求のキューイングや peer 要求への応答は上位パッケージ（`subscription_queue`、`replay`）が担う。各パッケージの契約と例は [`src/subscription_queue/README.md`](../src/subscription_queue/README.md) と [`src/replay/README.md`](../src/replay/README.md) を参照する。

fill fetch は subscription の受理後に `LargestObject` が未確定でも保持し、data stream が届いたときに初期 fill fetch を復元して配送する（REQUEST_UPDATE 由来の fill fetch は更新の Request ID を持ち、evict 後は復元しない）。`fill_latest_parameters(previous_groups)` は Draft 22 §9.20.9 の `RelativeStart(n)` が `largest_group + 1 - n` を意味することを吸収し、`RelativeStart(previous_groups + 1)` を返す（`UInt64::max` で飽和）。`previous_groups = 0` は最大グループのみ、`previous_groups = 1` は最大グループとその 1 つ前のグループを要求する。`Session::subscribe_latest_effects` と `Session::update_subscription_latest_effects`（および driver の `SessionOperations::subscribe_latest` / `update_subscription_latest`）は呼び出し側の `FILL_PARAMETERS` をこの値で置き換える。

`Session::goaway_received()` は peer から control GOAWAY を受信したかを返し、true の間は新規要求が `SessionDraining` で拒否される。`Session::goaway_deadline_ms()` は自分が送った control GOAWAY の期限を返す。`Session::send_goaway_effects`（driver では `send_goaway`）は `@protocol.GoAwayMessage`（New Session URI と timeout）を送る。client role は非空 URI を `ClientGoAwayUriNonEmpty`、8192 bytes 超過を `InvalidGoAwayUri` で拒否し、server は peer から非空 URI の GOAWAY を受信すると `PROTOCOL_VIOLATION` (0x3) で閉じる。control stream または同一 request stream で 2 回目の GOAWAY を受信した場合も `PROTOCOL_VIOLATION` で閉じる。control GOAWAY を受信した後の新規 peer 要求は `REQUEST_ERROR` の `GOING_AWAY` (0x6) で拒否する。`Session::datagram_track(token)` は `send_object_datagram` / `send_object_datagram_for_track` が割り当てた token の送信元 track を返し、保持数は `SessionConfig::max_datagram_token_tracks` で上限づける。

request stream の GOAWAY は `Session::send_request_goaway_effects(stream, message)`（driver では `send_request_goaway`）で送る。送信済みと受信済みの request-stream GOAWAY は別々に追跡し、同じ stream への送信の重複は `UnexpectedMessage`、受信の重複は `PROTOCOL_VIOLATION` とする。timeout 付きの request-stream GOAWAY は期限切れ時に stream を `GOING_AWAY` (stream reset 0x4) で reset し、通常の要求終了 notice を出す。受信側の移行では `Session::request_migration(request_id)` が `RequestMigration`（URI、timeout、track、parameters）を返す。`Session` は新しい URI への接続や要求の自動再発行は行わないため、アプリケーションが `uri` へ再接続して要求を再発行し、旧要求を `cancel_request` で閉じる。旧 stream は GOAWAY の期限でも `GOING_AWAY` で reset される。relay は `RelayConfig::goaway_uri` を drain の GOAWAY に使い、peer から受信した GOAWAY の timeout を接続に保持して peer の drain 期限を `next_deadline_ms` に含めて期限切れで接続を cleanup する。relay は server role の session なので、peer が非空の New Session URI を送った場合は session が `PROTOCOL_VIOLATION` (0x3) で閉じるため、relay は peer の URI を保持しない。

Authorization Token（Draft 22 §8.9）は `@protocol.AuthToken` で表し、`Session` が送受信方向ごとに別の alias 空間を持つ token cache を所有する。受信キャッシュの上限は local SETUP の `MAX_AUTH_TOKEN_CACHE_SIZE`（Option 0x04、省略時 0、bytes、0 は alias 禁止）から決め、alias ごとに Token Type、Token Value、期限切れフラグを保持する。キャッシュ占有量は 16 bytes + Token Value 長で、DELETE で減算し、期限切れでも保持する。受信した AUTHORIZATION TOKEN は `UseValue` に解決して notice に載せ、SETUP の REGISTER が上限を超える場合は USE_VALUE 扱い、SETUP 以外の REGISTER は `AUTH_TOKEN_CACHE_OVERFLOW` (0x13)、既登録 alias の REGISTER は `DUPLICATE_AUTH_TOKEN_ALIAS` (0x14)、未登録 alias は `UNKNOWN_AUTH_TOKEN_ALIAS` (0x17)、期限切れ alias の USE_ALIAS は request error `EXPIRED_AUTH_TOKEN` (0x5) で拒否する。SETUP 内で解決後の `(Token Type, Token Value)` が重複する場合は `MALFORMED_AUTH_TOKEN` (0x16) で閉じる。Token 構造の decode 不能は `KEY_VALUE_FORMATTING_ERROR` (0x6)、server が client SETUP の DELETE/USE_ALIAS を受信した場合は `PROTOCOL_VIOLATION` (0x3) で閉じる。受信 token の解決は request family の早期状態検査より先に行い、メッセージが非 session 理由で拒否されても REGISTER を保持する。

送信側の outbound alias cache はメッセージの encode と送信 action 生成が成功した後にだけ commit し、encode 失敗時は変更しない。peer SETUP の上限に基づき SETUP の REGISTER alias を purge し、登録に失敗した alias は mapping を破棄する（後続の USE_ALIAS は `OutboundUnknownAuthTokenAlias`）。peer 上限に収まらない outbound REGISTER は USE_VALUE として送り、cache に残さない。SETUP で登録した alias は handshake 完了（peer SETUP 受信）で acknowledged とみなす。メッセージで登録した alias は同じ stream の REGISTER への応答を受信するまで unacknowledged で、別 stream の USE_ALIAS は保存済み type/value の USE_VALUE に書き換え、unacknowledged な REGISTER/USE_ALIAS がある alias の DELETE は `AuthTokenAliasUnacknowledged` で拒否する。応答の追跡は stream 単位で、同じ stream に複数の pending update がある場合は応答ごとに pending use を1つ解除する。ローカル送信の token error は `OutboundDuplicateAuthTokenAlias` / `OutboundUnknownAuthTokenAlias` / `OutboundMalformedAuthToken` として返し、peer 由来の session close とは分離する。`Session::auth_tokens()` は受信キャッシュの登録済み alias を alias 昇順で返し、`Session::expire_auth_token_alias()` は alias を期限切れにする。`register_published_track` の parameters は送信されないローカル metadata のため Authorization Token を `UseValue` に正規化する。outbound parameters 内で解決後の `(Token Type, Token Value)` が重複する場合は `OutboundMalformedAuthToken` で拒否し（alias conflict は `OutboundDuplicateAuthTokenAlias`）、peer SETUP で local limit 超過により downgrade した alias が後続 REGISTER で cache に収まった場合は stale な downgrade 記録を削除する。キャッシュは `max_session_buffered_bytes` とは別枠で、広告した `MAX_AUTH_TOKEN_CACHE_SIZE` 自体を予算とする。

応答メッセージ（RequestOk / RequestError / SubscribeOk / FetchOk）のみを alias の acknowledge とし、PublishStateNotify / PublishDone / RequestUpdate では acknowledge しない。peer PUBLISH stream 上の REQUEST_UPDATE に対する RequestOk / RequestError も acknowledge 対象とする。request stream が応答前に終了・reset・cancel された場合、その stream の pending use を除去し、unacknowledged REGISTER は mapping を purge する（peer に stale cache entry が残り得る）。outbound parameters は API 入口で同期 validate し、`open_*` は prepare と encode が成功した後に stream/route を登録する。local SETUP 内で解決後の `(Token Type, Token Value)` が重複する場合は `Session::new` でエラーにし、peer SETUP の REGISTER が local limit により USE_VALUE に downgrade された場合は同じ SETUP 内の USE_ALIAS を保存済み type/value で解決する（重複なら 0x16）。`desired_subscriptions` は response parameters ではなく outbound SUBSCRIBE parameters を保存時に正規化した snapshot を保持する（REGISTER/USE_ALIAS は現在の outbound cache の登録済み entry または同一メッセージ内の先行 REGISTER で `UseValue` に解決し、未解決 USE_ALIAS は `OutboundUnknownAuthTokenAlias`、DELETE は除去、token 重複は dedup、FILL_PARAMETERS を含むその他パラメータは保持）。accepted update でも outbound update parameters を同じ規則で正規化してマージするため、再接続後の resubscribe は FILL_PARAMETERS を再送して fill fetch を再登録し、新 session の alias 状態に依存しない。`Session::new` に渡した desired subscriptions はそのまま保持し、SETUP 完了後の restore 時に同じ正規化を行う。ローカル送信 token error のカテゴリは State、disposition は LocalMisuse とする（`AuthTokenAliasUnacknowledged` を含む）。

fill fetch は subscription のパラメータ（`GROUP_ORDER`、range filters など）を継承し、inner `FILL_PARAMETERS` が同じ種別を override する。`Session::abort_fetch_effects` は受理済みの peer FETCH / fill fetch の FETCH data stream を `AbortSend` でリセットし、fill fetch の subscription は維持する。peer の standalone `FETCH` の `RelativeStart(n)` は `largest_published_location` から `{largest_group + 1 - n, 0}` に解決し、end は largest object とする。解決した start が largest object より後になる相対指定（通常の group では `NextObject` や `RelativeStart(0)`）や、local publisher はあるが largest が存在しない場合は `INVALID_RANGE` で拒否する。FETCH 到着時に確定した bounds は `PeerFetchBounds::Resolved` として通知し、アプリケーションは再解決しない。local publisher が存在しない track では `PeerFetchBounds::Unresolved` を通知し、アプリケーション（`relay_core` など）が自身の状態から解決する。

`TrackHistoryConfig` と `ReplayResponderConfig` の既定値はそれぞれの `default()` だけに置く。count 上限の `0` は無制限、byte 上限の `0` は容量 0 を意味する。

## セッション設定

`SessionConfig` は session のメモリ上限と route tombstone・完了リクエストの保持数を一か所に集約する public な設定値で、全項目を `UInt64` で表す。`Session::next_deadline_ms()` が返す締切に合わせて、アダプターは `tick` を予約する。

各既定値の根拠は `SessionConfig` のフィールドコメントに記す。

| フィールド | 既定値 | 意味 |
| --- | --- | --- |
| `control_stream_buffer_limit` | 1 MiB | peer control stream の受信バッファ上限。SETUP handshake 中も含む |
| `request_stream_buffer_limit` | 65546 bytes | 全 request family の受信 request-stream メッセージバッファ上限。peer request と local request の response に共通 |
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

`Session` は Track Alias が未確立または受理待ちの request に属する Object Datagram と Object Stream を、Draft 22 §3.1.3.1 に従って上限付きで一時保持する。ローカル SUBSCRIBE の SUBSCRIBE_OK 受理時と inbound PUBLISH の `accept_publication` 時に、その alias の保持データを到着順に処理し、Datagram は `ObjectDatagramReceivedNotice`、Object stream は header と frame を処理して `ObjectReceivedNotice` を通知する。保持データは session の buffer 予算に計上し、request の拒否・キャンセル・削除・request stream の FIN による終了・alias 解放の時点で保持していたデータは破棄する。alias 解放後に同じ alias で到着したデータは、その時点で alias が未確立なら新しい早期データとして保持され得る。alias を学習できないまま拒否・キャンセルされた pending なローカル購読では、その時点で未対応付けの保持データも破棄し、拒否・キャンセル前に受信した古いデータが将来の alias 再利用で配送されないようにする。保持中の Object stream の bytes は通常の受信 buffer と同様に `max_object_buffer_bytes` と `max_session_buffered_bytes` に計上する。

Delivery Timeout の意味論は `Session` が所有する。`Session` は期限付きアクションの締切を計算し、期限切れ時に適用する送信停止コード、`AbortSend`、notice、保留中の datagram send の解放を決める。`Session` は最後に受け取った `Clock` イベントの時刻を期限付き操作の現在時刻として使う。`SessionDriver` は単一の単調時計を所有し、イベント配送・アクション投入・pump・`tick` の境界で共有時刻を `Clock` としてセッションへ供給する。driver は transport への投入直前にも時計を確認し、待機中の期限付きアクションが期限を過ぎていれば、protocol の停止コードや停止通知を捏造せず、中立な `ActionDeadlineExpired(TimedActionId)`（`StreamSend` / `DatagramSend`）イベントで session へ通知し、その待機アクションと同一 stream の待機アクションを破棄する。したがって driver を使うアダプターは `Clock` イベントを手動で注入しない。生の Sans-I/O `Session` を直接使う場合は、期限付きの Object 入力や Subgroup の終了の前に `Clock` イベントを渡す。`Clock` 未初期化のまま時刻を必要とする操作やイベントを `Session` に渡した場合、`Session` はイベントを原子的に拒否して `Err(ClockNotInitialized)` を返し、受け取ったフレームは保持したまま後続の `Clock` で自動的に再処理する。`SessionDriver` は `ClockNotInitialized` を終端失敗にせず、`Clock` を設定した後の `tick` / `pump` で処理を再開する。`SessionDriver::new` は clock 未設定を出発点とし、`set_clock` または `set_now_ms` で時刻を設定する。native / browser の facade は既定で単調時計を設定する。adapter は Stream 確定と FIN 後の abort の能力を session に登録する。Browser の Web Streams は close 処理中の abort を保証できないため、非ゼロの Subgroup Delivery Timeout は明示的に拒否する。

Object Datagram の送信は `DatagramToken` で追跡する。`send_object_datagram` は `(DatagramToken, actions)` を返し、`send_object_datagram_for_track` は fan-out した datagram ごとの `DatagramToken` を返す。session は投入時に `DatagramQueued(token)`、transport がローカル書き込みに失敗した時に `DatagramLocalWriteFailed(token, failure)` を通知する。`failure` は `TransportFailure` で、実バックエンドの数値コードは `Backend` に格納する。`DatagramQueued` はローカル transport への投入であり、ピアへの到達や QUIC ACK を意味しない。送信可能な最大サイズは `max_datagram_length()` で問い合わせる。

## 再接続時の購読復元

`Session` はアプリケーションが作成した SUBSCRIBE を desired subscription として保持する。接続が切れたら `desired_subscriptions()` で状態を取り出し、再接続用の `Session::new(..., desired_subscriptions=desired, config=config)` に渡す。新しい session は SETUP 完了後に購読を再発行し、新しい request ID を割り当てる。個別の desired を終了するには `cancel_request` を使い、切断中に track の desired を外すには `forget_desired_subscriptions` を使う。ネットワーク接続の再試行や待ち時間はアダプターまたはアプリケーションが決める。

`SessionError::message()` と `Show` はユーザー表示用の説明を返す。`SessionError::protocol_close_code()` はピアのプロトコル違反由来のエラーだけに接続終了コードを返す。`Handshake`、`Decode`、`Track` のプロトコル違反（`AliasMismatch` / `IncompleteObjectStream` / `UnexpectedMessage`）、`InvalidRequestId` / `DuplicateRequestId`、`BufferLimitExceeded`、`AliasInUse`（`DUPLICATE_TRACK_ALIAS` (0x5)）は `Some`、ローカル API の誤用・request state の拒否・`Encoding` 失敗・stream 単位の失敗は `None` とする。`HandshakeError::close_code()` は handshake の close code を返す。driver は `protocol_close_code()` が `None` を返すエラーを内部エラー code 1 で閉じる。

## リクエスト lifecycle の notice と受信 token

`SessionNotice` のうちリクエスト lifecycle を表す通知は、方向を接頭辞で明示する。セッションが開始・送信したリクエストの受理・拒否・更新・終了は `Local`、peer が開始したリクエストとその更新の要求・受理・拒否・終了は `Peer` とする。handshake、control、data、object、stream、session の通知は方向に依存しない名前を保つ。

peer が開始した request と update の通知は、raw な Request ID / Stream ID の組ではなく不透明な `InboundRequest` / `InboundRequestUpdate` token を運ぶ。token は `new(...)` と `request_id()`、`update_id()`、`stream()` getter だけを公開し、フィールドは package 内に閉じる。アプリケーションは `Peer*Requested` や `Peer*UpdateRequested` で受け取った token をそのまま対応する `accept_*` / `reject_*`、`accept_*_update` / `reject_*_update` に渡す。session は渡された token の Request ID、update ID、Stream ID を既存の route と family の保留状態に照合し、別 family、古い、または別 stream の token を状態を変えずにエラーで拒否する。local / outbound の操作は引き続き `RequestId` や `StreamId` を直接受け取る。

`PeerFetchReset(RequestId, StreamId, UInt64)` は token を運ばない例外とする。これは peer が送信側 fetch data stream の受信を停止したことを表し、`StreamId` は request stream ではなく fetch data stream、`RequestId` はその data stream に対応する fetch 状態の Request ID を表す。対応する fetch には peer が開始した FETCH だけでなく、peer の SUBSCRIBE に付いた fill fetch（独自の request stream を持たない）もあるため、`InboundRequest` token では表現しない。

## 公開 API のバージョン互換性

MoonBit 0.1.20261217 は公開列挙型に `#non_exhaustive` を指定できる。別パッケージから `#non_exhaustive` 列挙型を網羅マッチすると `Type::..` の既定分岐が必須になり、`_` だけでは `unused_pattern` 警告になる。同じパッケージ内のマッチには要求されない。この挙動を利用し、プロトコル改訂や状態追加で増えうる公開列挙型には `#non_exhaustive` を付ける方針とした。`protocol.DecodeResult` と `driver.SessionOperationError` は、既存の値集合が API 契約の一部である分類結果として網羅性を保つために対象外とした。利用者側の移行は各マッチに `Type::..` の既定分岐を 1 つ追加するだけで、列挙型の追加ごとに網羅マッチが壊れなくなる。

`SessionNotice` とその family は `@protocol` のメッセージ型・パラメーター型を直接保持する。機械的なラップは既存の notice 利用とエラー処理を二重化するため、直接保持を維持する。プロトコル型が変更された場合の互換性は、上記の `#non_exhaustive` と `CHANGELOG.md` の移行メモで扱う。安定したアプリケーション向けビューの分離が必要になった場合は、`SessionNotice` の上に上位 facade を重ねる形で追加し、`SessionNotice` 自体の形は変更しない。

## Draft 22 のスコープと制約

購読フィルターは stream と Datagram の Object 送信に共通して適用する。相対フィルターの開始位置は初回要求の受理時とフィルターを明示した更新時に確定し、他のパラメーターだけの更新では維持する。`NEW_GROUP_REQUEST` の送信には、相手の `SUBSCRIBE_OK` に `DYNAMIC_GROUPS=1` が必要となる。

Draft 22 は `LOCATION_FILTER` に明示的な filter type を持ち、`FETCH` の範囲もこのパラメーターで運ぶ。Joining FETCH は削除され、過去の範囲は `FILL_PARAMETERS` を付けた購読が開く fill fetch stream で取得する。`GOAWAY` からは Request ID が削除され、新しい要求を開始しない境界としてだけ扱う。購読更新には `REQUEST_UPDATE`、キャンセルには開いているストリーム方向への `STOP_SENDING` / reset を使う。仕様の [§3.3](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-3.3)、[§3.4](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-3.4)、[§9.20.9](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-9.20.9) を参照する。

Range Filter パラメーター（0x25〜0x29）は、購読と FETCH の publisher API で Object 選択に適用する。同じ SetID の filter は AND、異なる SetID は OR として評価し、Subgroup ID、Object ID、Publisher Priority、Object Property の範囲で Object を絞り込む。`MAX_FILTER_RANGES` は SETUP で広告・保存し、範囲数の上限を超える filter と構文上不正な filter は `INVALID_FILTER` で拒否する。Track Property Filter（0x29）は `SUBSCRIBE_TRACKS` の Track 選択に使う。

`SUBSCRIBE_TRACKS` は namespace prefix と parameter を保持し、peer の受理・拒否・prefix 更新・`PUBLISH_SKIPPED` の送受信を扱う。`TRACK_STATUS` は購読状態を作らず、要求と応答（`LARGEST_OBJECT` と Track Properties）だけを通知する。

予約済み Track Namespace（最初のフィールドが `.` または `.session`）は decode では拒否せず、session と relay が `DOES_NOT_EXIST` (0x10) で拒否する。inbound 要求は GOAWAY や受理判定より前に拒否し、対応する `Peer*RejectedNotice` を通知する。ローカル API は `SessionError::ReservedNamespace` を返し、ローカル `REQUEST_UPDATE` の予約済み `TRACK_NAMESPACE_PREFIX` も同じく拒否する。`NAMESPACE` / `NAMESPACE_DONE` で結合後の namespace が予約済みなら無視する。Track Property 0x4000〜0x7FFF は Mandatory Track Property で、この実装が対応する Track Property は 0x02, 0x04, 0x06, 0x0B（Immutable Properties、Track/Object 両用）、0x0E, 0x22, 0x30（すべて 0x4000 未満）である。0x3C Prior Group ID Gap と 0x3E Prior Object ID Gap は Object Property 専用で、Track Properties に現れた場合は malformed とする。Mandatory Track Property はすべて未対応として扱い、PUBLISH に含まれる場合は `UNSUPPORTED_EXTENSION` (0x33) で拒否し、SUBSCRIBE_OK / FETCH_OK では `REQUEST_ERROR` を返さずに要求をキャンセルし、開いているストリームを `CANCELLED` (0x1) で reset する。Object Property に Mandatory Track Property が現れた場合は malformed として Subgroup / Datagram / FETCH の decode と encode の両方で拒否する（Immutable Properties 内に現れた場合も含む）。

Draft 22 §12.1 の Malformed Track は per-track で処理する。session は受信 Object ごとに Draft 22 §10.7〜§10.9 と §12.1 の条件 1〜7（Subgroup 内の Publisher Priority 不一致、Subgroup final を超える Object ID、同じ Subgroup を複数 stream で受けて final が異なる、Group final を超える Object ID、Track final を超える Object ID、同一 Object の重複で不変内容（Subgroup ID・Priority・payload・properties・status）が異なる、Subgroup と Datagram の配送モード変更）を検証し、不正な Object Properties、不正な Track Properties、nested/duplicate Immutable Properties、不正な Prior Group/Object ID Gap も malformed として扱う。検出時はその Track を malformed と記録し、`SessionNotice::Track` の `TrackNotice::MalformedSubscriptionTrackNotice` / `TrackNotice::MalformedFetchTrackNotice(RequestId, TrackName, MalformedTrackReason)` を原因となった request/fetch について Track ごとに一度だけ通知する。該当 Track に対するこの peer からの購読・公開・ローカル起点 FETCH は `MALFORMED_TRACK` (0x12) の stream reset / `STOP_SENDING` と取消で終了し、原因となった Object は配送しない（同じ chunk に含まれる先行の正常な frame は通知してからキャンセルする）。session は閉じず、他の Track とローカル Publishing request は影響を受けない。malformed と記録済みの Track に後続 Object が届いた場合は追加の通知なしにキャンセルと検証状態の破棄だけを行う。検証状態は有効な購読またはローカル起点 FETCH が参照しなくなった時点で破棄し、`max_track_validation_entries` を超えた分は最も古いエントリから FIFO で退避する（1 エントリ 64 バイトを `max_session_buffered_bytes` に計上する）。property decode 失敗のうち Object/Track Properties 以外の field や `InvalidTrackPropertyValue`（`DEFAULT_PUBLISHER_PRIORITY` / `DEFAULT_PUBLISHER_GROUP_ORDER` の値不正）は従来どおり decode error として session を `PROTOCOL_VIOLATION` (0x3) で閉じる。relay は `TrackNotice` を受けて、該当 Track の下流 subscription link を `PUBLISH_DONE` `MALFORMED_TRACK` (0x12) で終了し、開いている Object stream と fill fetch / FETCH data stream を `MALFORMED_TRACK` で reset し、未受理の FETCH と保留中の購読を `REQUEST_ERROR` `MALFORMED_TRACK` で拒否し、該当 Track の上流購読・FETCH・outgoing `PUBLISH` を取消す。

Immutable Properties (0x0B, Draft 22 §10.7) は Track / Object Property の両方で有効で、値は nested Key-Value-Pair list として扱う。property の lookup（DEFAULT_PUBLISHER_PRIORITY / DEFAULT_PUBLISHER_GROUP_ORDER / MAX_CACHE_DURATION など）は mutable properties と Immutable Properties を serialize 順に走査し、Immutable Properties 内の値にも一致する。1 つの list 内で Immutable Properties が入れ子になる場合と 2 回以上現れる場合は `NestedImmutableProperties` / `DuplicateImmutableProperties` で拒否し、varint 値は `InvalidTrackProperties` とする。空の Immutable Properties は受理し、`immutable_properties(properties)` は raw nested bytes を返す。Prior Group ID Gap (0x3C, §10.8) と Prior Object ID Gap (0x3E, §10.9) は Object Property 専用の varint で、mutable properties または Immutable Properties のどちらからも抽出し、複数出現・非 varint・malformed list を拒否する。gap が Group ID / Object ID を超える場合と、受信済み・通知済みの gap と矛盾する場合は malformed として扱い、Subgroup / Datagram / FETCH object の decode と encode の両方で検証する。Track Properties に 0x3C / 0x3E が現れた場合は malformed とする。

Track Alias の重複は `DUPLICATE_TRACK_ALIAS` (0x5) で扱う。受信 PUBLISH や SUBSCRIBE_OK で既存の Track Alias と衝突する alias を受けた場合、session は `DUPLICATE_TRACK_ALIAS` (0x5) で接続を閉じ、`SessionError::AliasInUse` の disposition も `ConnectionClose(0x5)` になる。ローカル publish API の重複 alias は session を閉じずに `AliasInUse` を返す。

DEFAULT_PUBLISHER_GROUP_ORDER（Track Property 0x22、Draft 22 §10.5）は 1（Ascending）と 2（Descending）だけを有効とし、それ以外の値と DEFAULT_PUBLISHER_PRIORITY（0x0E）の 255 を超える値は `InvalidTrackPropertyValue` の decode error として `PROTOCOL_VIOLATION` (0x3) で session を閉じる。省略時は `default_priority`（128）を使う。malformed な Track Property list、nested/duplicate Immutable Properties、Track Properties 内の Object-only Prior Gap は §12.1 の per-track malformed として処理する。Track Property は PUBLISH / SUBSCRIBE_OK / FETCH_OK の decode と encode で検証し、ローカル publish API は不正値を `SessionError::InvalidTrackProperties` で拒否する。effective group order は明示 `GROUP_ORDER` parameter、Track Property、Ascending の優先順で解決する。`SUBSCRIBE` / `SUBSCRIBE_TRACKS` で省略時は配信者の Track 設定を使い、`FETCH` で省略時は §9.20.8 のとおり Ascending とする。fill fetch は所有する購読の effective order を継承し、peer が開始した購読の fill fetch もその購読の order を使う。

relay の下流送信は link ごとの優先度スケジューラ（`src/relay_core/scheduler.mbt`）で Draft 22 §5.1.2 の順序を全順序のキーとして適用する: 購読者優先度、配信者優先度、group order が異なる fill fetch は subscription 配送より後、group order の方向と group ID、同じ group では fill 優先・datagram 優先・subgroup ID・object ID 昇順、最後に到着順と link ID。同じ接続の複数 link 間では同じキーで選択する。`SubscriberLink` は購読 parameter の Subscriber Priority（省略時 128）と Track Property の DEFAULT_PUBLISHER_PRIORITY（0x0E、省略時 128）を保持し、subgroup/datagram header の publisher priority が優先する。`priority_scheduling` が `false` なら全キューを到着順（グローバル FIFO）で drain する。キュー済み Object Datagram は link・接続・全体の送信バッファ予算（`max_link_queued_bytes` / `max_buffered_bytes_per_connection` / `max_buffered_bytes_total`）に数え、超過時は破棄して `dropped_datagrams` と `link_overflows` に数える。standalone FETCH 応答と relayed upstream FETCH job のバッファは優先度スケジューラを通さず FIFO で drain する。Session の Object 送信 API と `SessionDriver` の pending queue は FIFO のままで、優先度スケジューリングは relay の送信キューにだけ適用する（§5.1.2 は SHOULD のため）。control stream と request stream は driver が別経路で扱う。

relay は下流 `SUBSCRIBE` の対象 Track に直接の publisher がいないが、同じ namespace prefix を publish している client（`PUBLISH_NAMESPACE`）がいる場合、その接続へ upstream `SUBSCRIBE` を送る。upstream `SUBSCRIBE` の parameter は下流の `NEW_GROUP_REQUEST` と正規化済み Authorization Token だけを転送する。下流 subscription は `SUBSCRIBE_OK` 受理・拒否・待機期限（`RENDEZVOUS_TIMEOUT` を `max_rendezvous_timeout_ms` と `max_request_wait_ms` で上限づけたもの）まで pending として保持し、`PUBLISH_NAMESPACE` が pending な `SUBSCRIBE` の後に到着した場合も upstream `SUBSCRIBE` を開始して一致するすべての namespace publisher に送る。同じ Track の inbound `PUBLISH` が成立した場合は重複する namespace 経由の upstream `SUBSCRIBE` を取消し、namespace publisher の終了・取消・GOAWAY・接続終了ではその namespace 経由の upstream `SUBSCRIBE` を取消して下流の pending subscription を該当する request error（期限切れは `TIMEOUT`）で拒否する。上流 `SUBSCRIBE_OK` の parameter と Track Properties から `DYNAMIC_GROUPS`、`MAX_CACHE_DURATION`、`LARGEST_OBJECT` を取り込む。

relay は pause/resume のため publisher source と upstream subscription に `REQUEST_UPDATE` を送る。下流 link・publisher source・upstream subscription ごとに `FORWARD` を保持し、`FORWARD=0` の link には Object と Datagram を配送せず、`REQUEST_UPDATE` が `FORWARD` を省略した場合は既存の pause 状態を維持して他の parameter だけを merge する。いずれかの下流 link が forwarding を再開したとき、または pause している source が現れたとき、下流が unpaused なら paused な source に `REQUEST_UPDATE` `FORWARD=1` を送る。受信した `PUBLISH_STATE_NOTIFY` は `FORWARD` と `LARGEST_OBJECT` を relay の状態に反映する。`NEW_GROUP_REQUEST` は `DYNAMIC_GROUPS=1` の source にだけ転送し、未応答の更新がある間は同じかより小さい値を coalesce し、`LARGEST_OBJECT` が進んだ時点で outstanding を解除する。送った `REQUEST_UPDATE` が拒否された場合は楽観的に反映した pause 状態を元に戻す。

relay は `MAX_CACHE_DURATION` (Track Property 0x04) を publisher / upstream `SUBSCRIBE` / `FETCH_OK` の Track Properties から source ごとに保持し、Object を cache と送信キューに `now + duration` の期限付きで保持する。duration 0 の Object は cache も転送もしない。期限切れの cache entry は cycle ごとに破棄して cache 予算を解放し、期限切れの Object は cache miss の FETCH を再び upstream に出す。送信待ちの期限切れ Object は送らず、Object stream target は `CANCELLED` (0x1) で abort し、Datagram は破棄する。FETCH 応答では連続する期限切れ Object を最後の位置の Unknown range marker 1 つにまとめる。cache の同じ `(Group ID, Object ID)` への書き込みは不変内容（Subgroup ID、Priority、Datagram/Subgroup の別、Immutable Properties、payload）が同一なら受理して mutable Object Properties だけを更新して重複追加せず、異なる場合は期限切れ後でも malformed として publisher を取消して relay の malformed track 処理を実行する。

relay の `LARGEST_OBJECT` は `HubTrack::largest_object` として cache とは別に単調最大で保持し、PUBLISH の `LargestObject`、上流 `SUBSCRIBE_OK` / `REQUEST_UPDATE_OK` の `LARGEST_OBJECT`、`PUBLISH_STATE_NOTIFY` の `LargestObject`、受信 Object（Subgroup / Datagram / upstream FETCH）の位置の最大値で更新する。`TRACK_STATUS`、`SUBSCRIBE_OK`、`FETCH` の bounds 解決、location 伝播にはこの値を使い、cache entry が予算超過や期限切れで消えても保持する。新しい publisher が付いた時点で metadata とともにリセットする。

relay は `FILL_TIMEOUT` (0x0A) を standalone `FETCH` と peer 起点 fill fetch で扱う。`FILL_TIMEOUT=0` の `FETCH` は upstream `FETCH` を出さず cache だけで応答し、cache に無い区間を Timed-Out range marker で示す。0 以外の `FILL_TIMEOUT` を伴う relayed upstream `FETCH` は `min(FILL_TIMEOUT, max_request_wait_ms)` の期限を持ち、期限切れ時は上流を取消し、受理済みの下流応答 stream は残りの範囲を Timed-Out range marker で終了し、未受理なら cache から Timed-Out gap 付きで応答できる場合を除き `TIMEOUT` で拒否する。upstream `FETCH` job の `max_request_wait_ms` 期限切れも同じ Timed-Out 終了経路を使う。peer 起点 fill fetch は `FILL_TIMEOUT` が指定されているとき Timed-Out gap、指定が無いとき Unknown gap を返す。

E2E 経路は Browser WebTransport ↔ aiomoqt relay ↔ Native raw QUIC と、Browser WebTransport ↔ Native relay ↔ Native raw QUIC の 2 系統がある。
