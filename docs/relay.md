# ネイティブリレーサーバー

`src/cmd/moq_relay` は Draft 22 リレーサーバーであり、raw QUIC と WebTransport (HTTP/3) のクライアントを同じ UDP port で受け付ける。`src/relay` パッケージの `RelayServer` を使う。プロトコル状態と配信ロジックは Sans-I/O の `src/relay_core` パッケージ（`RelayCore`）にあり、`src/relay` は QUIC listener、接続、`QuicSessionPump`、時計を供給するネイティブアダプターに留まる。設計全体と driver/transport 契約、`RelayConfig` の既定値と 0 の意味は [architecture notes](architecture.md) を正本とする。`RelayServer::listen_tls` は単調ミリ秒の時刻源を `clock~` で差し替えられる（既定は `@transport.monotonic_now_ms()`）。

## 起動

起動コマンドと証明書生成例は [README](../README.mbt.md#native-relay-server) を参照する。既定は `--bind=0.0.0.0`、`--port=4443`。起動すると実際の待受アドレスを含む `Listening on HOST:PORT` を stdout に出力する。TLS の供給元は次のいずれか 1 つで、指定がない場合、複数指定、ペア不足は起動せず usage を stderr に出して exit code 2 で終わる。位置引数（以前の `CERT KEY`）は受け付けず、指定すると明確なエラーと usage を出して exit code 2 になる。

- `--listen-tls-cert=PATH` と `--listen-tls-key=PATH`: それぞれちょうど 1 回指定する PEM 証明書鎖と秘密鍵。証明書ファイルは起動時に 1 回だけ読み、同じバイトを 0600 の一時 PEM に書いて MsQuic に渡し、`/certificate.sha256` の値も同じバイトから計算する。空パスやフラグの不足・重複は CLI 検証で exit code 2 になる。
- `--listen-tls-generate=HOST[,HOST...]`: 起動時に ECDSA P-256 自己署名証明書を生成する。指定したホストは DNS 名または IPv4/IPv6 リテラルとして検証し、DNS は SAN の dNSName、IP は iPAddress として入れる。フラグの繰り返しとカンマ区切りは 1 つの SAN 一覧に結合する。CN は固定の `moq-mbt`、BasicConstraints は CA:FALSE、KeyUsage は digitalSignature のみ。有効期間は `notBefore = 起動時刻 - 1 日`、`notAfter = notBefore + 14 日`（2050 年以降は GeneralizedTime）で、serial は非ゼロの 16 bytes 乱数。WebTransport の 14 日上限と時刻ずれを吸収する値で、定数は `src/transport/tls_generate.mbt` に置く。生成した証明書と PKCS#8 秘密鍵は権限 `0600` の一時 PEM ファイルに書き、MsQuic の `ConfigurationLoadCredential` に渡した直後に削除する。証明書のホットリロードは行わない。

`--web-http-listen=HOST:PORT`（IPv6 は `[::1]:PORT`）を指定すると、平文 HTTP/1.1 listener も起動し、実際の待受アドレスを `Serving certificate SHA-256 at http://HOST:PORT/certificate.sha256` として stdout に出力する。主要な上限とタイムアウトは `--max-connections=`, `--max-tracks=`, `--max-namespaces=`, `--max-cache-bytes-per-track=`, `--max-cache-bytes-total=`, `--max-buffered-bytes-per-destination=`, `--max-buffered-bytes-total=`, `--max-buffered-bytes-per-connection=`, `--max-link-queued-bytes=`, `--max-request-wait-ms=`, `--max-pending-subscriptions=`, `--max-rendezvous-timeout-ms=`, `--max-upstream-fetch-jobs=`, `--max-filter-ranges=`, `--goaway-timeout-ms=`, `--publish-done-retry-ms=`, `--publish-done-retry-max-ms=`, `--max-session-buffered-bytes=`, `--pending-overflow=backpressure|fail-session`, `--max-fetch-response-bytes=`, および transport 側の `--max-queued-bytes=`, `--max-queued-events=`, `--max-local-streams=`, `--max-active-incoming-streams=`, `--max-active-outgoing-streams=`, `--max-peer-bidi-streams=`, `--max-peer-unidi-streams=`, `--handshake-timeout-ms=`, `--idle-timeout-ms=`, `--close-timeout-ms=` で指定できる。`session_config` / `driver_config` の上記以外の個別項目は CLI には出さず、`RelayConfig` を組み立てて `RelayServer::listen_tls(tls, config~)` を呼ぶ埋め込み利用で設定する。

## 証明書フィンガープリントの HTTP エンドポイント

`--web-http-listen` で起動する平文 HTTP listener は `GET /certificate.sha256` に、サービス中の葉証明書 DER の SHA-256 を小文字 hex 64 文字で返す（改行なし、`Content-Type: text/plain; charset=utf-8`）。値は TLS 供給元が `Files` でも `Generate` でも、実際に MsQuic に渡した証明書から計算する。`Server::certificate_sha256` / `RelayServer::certificate_sha256` でも同じ 32 bytes を取得できる。クエリ文字列は無視し、存在しないパスは 404、非 `GET` は 405 (`Allow: GET`)、不正なリクエスト行は 400、8192 bytes を超えるヘッダは 431 を返して接続を閉じる。レスポンスは常に `Connection: close` で、接続は非ブロッキングで最大 16 件、5 秒応答が進まない接続は閉じる。CLI は `RelayServer::poll(10)` と HTTP listener の `poll()` を同じループで回す。

~~~sh
moon run --release --target native src/cmd/moq_relay -- \
  --listen-tls-generate=localhost,127.0.0.1 \
  --bind=127.0.0.1 --port=4443 --web-http-listen=127.0.0.1:8080
FP=$(curl -fsS http://127.0.0.1:8080/certificate.sha256)
moon run src/cmd/setup_probe -- 127.0.0.1 4443 /interop --tls-fingerprint="$FP"
~~~

ブラウザでは同じ値を WebTransport の `serverCertificateHashes` に渡す。ネイティブクライアントの fingerprint pin は CA 検証とホスト名検証をバイパスするため、`--tls-system-roots` や root ファイルとは併用せず、`--tls-fingerprint` / `TLS_FINGERPRINT` だけで指定する。`Trust::Roots` のカスタムルートは Linux の MsQuic OpenSSL backend でのみ対応し、非 Linux では fail closed のエラーになる。`--tls-system-roots` は `--tls-root` と併用するときだけ有効で、単独指定は exit code 2 のエラーになる。クライアント側の信頼設定（`Trust::System` / `Roots` / `Fingerprints` / `Insecure`）と CLI の排他規則は [README](../README.mbt.md#native-probes) と [local interop notes](interop-local.md) を参照する。

## 動作

- クライアント接続は ALPN `moqt-22`（`protocol.alpn_for(Draft22)`）の raw QUIC で受け付け、サーバー側 `SETUP`（`MAX_FILTER_RANGES=64`、`MOQT_IMPLEMENTATION` は `protocol.implementation_name_bytes("moq-mbt-relay")` が返す `moq-mbt-relay/0.11.0`）を送る。実装名の version は `protocol.implementation_version` を単一情報源とし、`moon.mod` の `version` と同期する。
- listener は raw QUIC の ALPN に加えて `h3` を提供する。`h3` を交渉した接続は HTTP/3 サーバーとして振る舞い、WebTransport over HTTP/3 draft-02（Chromium 159 の既定）でセッションを確立し、拡張 CONNECT が `moqt-22` subprotocol を選択した後に MoQ セッションを開始する。ストリームのリセットコードに使う WebTransport のアプリケーションエラーコード範囲は Chromium 159 に合わせて 32-bit の `0x52e4a40fa8db..0x52e5ac983162` を使う（draft-02 の古い 8-bit 範囲は使わない）。WebTransport セッションの close は CONNECT ストリームの終了と `CLOSE_WEBTRANSPORT_SESSION` capsule で扱い、relay から閉じるときも capsule と FIN を送る。`http3` の上限は [architecture notes](architecture.md) を参照する。
- `PUBLISH` を受理して track を登録し、`SUBSCRIBE` / `REQUEST_UPDATE` を受理して Object stream と Datagram を subscriber ごとの Track Alias に書き換えて転送する。複数 publisher が同じ track を公開している間は track を維持する。
- 停止処理中の link（`SUBSCRIBE_TRACKS` の終了など）は新しい Object stream target や Datagram を開かず、`REQUEST_UPDATE` を `0x0` で拒否して retire し、既存 target の drain が済んでから `PUBLISH_DONE` を完了する。publisher 終了時も既存の停止 `PUBLISH_DONE` code を上書きしない。停止した link が drain 完了または peer による PUBLISH 終了で片付いたときは、その元の `SUBSCRIBE_TRACKS` registration が残り、現在の prefix が track に再び一致していれば PUBLISH を再評価する。
- 受信した Normal Object を track ごとにメモリへ保持し、standalone `FETCH` と `FILL_PARAMETERS` の fill fetch を提供する。キャッシュに無い範囲を含む standalone `FETCH` は、生存中の publisher がいれば relay から upstream `FETCH` を発行し、返却された Object をキャッシュしつつ転送する。キャッシュ内の欠落区間は Unknown Range の range end marker で示す。publisher がいない、または upstream `FETCH` が応答前に失敗してキャッシュに Object がある場合はキャッシュから返す。track に Object が無い、または start が largest より後の場合は `INVALID_RANGE` で拒否する。start が largest 以下で要求範囲に Object が無い場合は `FETCH_OK` と空ストリームで応答する。session が `PeerFetchBounds::Resolved` を通知した場合はその bounds をそのまま使い、`PeerFetchBounds::Unresolved` を通知した場合は相対 `LocationFilter` を `cache.tail`（無ければ PUBLISH の `LargestObject`）から解決する。`NextObject` や解決後の start が largest より後になる指定は `INVALID_RANGE` とする。cache tail が進むと、その track の local registration を持つ各接続へ largest published location を伝播する（`SUBSCRIBE_TRACKS` の outgoing publish の local publish request も link 作成時に seed し、以後の tail 更新を伝播する）。fill fetch はキャッシュと range end marker のみを使う。relayed upstream FETCH job と `SUBSCRIBE_TRACKS` 起点の outgoing `PUBLISH` は `max_request_wait_ms` の待機締切を持ち、上流の応答・Object・range end・完了や link 作成で更新・解除する。期限切れの FETCH job は上流を取消し、下流未受理なら cache 提供または `TIMEOUT` 拒否、受理済みなら下流を取消して mapping とバッファを解放する。outgoing `PUBLISH` は link が作成されるまで待機締切を持ち、未受理のままでも受理済みで link 未作成でも期限を過ぎると local request を取消して状態を削除し、link 作成後は締切を解除する。`FETCH_UPDATE` を拒否したときも relayed upstream job を解放し上流を取消す。
- `INCLUDE_PROPERTIES` を `SUBSCRIBE` / `TRACK_STATUS` / `FETCH` / `SUBSCRIBE_TRACKS` に反映する。`PUBLISH` のパラメータは track ごとに保持して後続の購読と relay からの `PUBLISH` に転送する（`SUBSCRIBE_TRACKS` 起点の `PUBLISH` には `AUTHORIZATION_TOKEN` を複製しない）。同じ接続に同じ track の直接購読がある場合は `SUBSCRIBE_TRACKS` 起点の `PUBLISH` を重複送信しない。`SUBSCRIBE_TRACKS` 起点の `PUBLISH` が先に成立している状態で同じ track の直接 `SUBSCRIBE` を受理した場合は、その outgoing `PUBLISH` を停止し、drain 後に `PUBLISH_DONE` を完了させて直接購読へ一本化する。直接購読終了後は `SUBSCRIBE_TRACKS` の現在の prefix に従って改めて配信対象へ戻す。
- `PUBLISH_NAMESPACE` / `SUBSCRIBE_NAMESPACE` / `SUBSCRIBE_TRACKS` を中継し、namespace は広告元が残る間だけ `NAMESPACE` / `NAMESPACE_DONE` を配信する。`SUBSCRIBE_TRACKS` に一致する track は relay から `PUBLISH` を送る。
- `TRACK_STATUS` は保持済みの最大 Object 位置と Track Properties を返す。未知 track への `SUBSCRIBE` は `RENDEZVOUS_TIMEOUT` があれば期限まで待って `TIMEOUT`、なければ `DOES_NOT_EXIST` で拒否する。
- キャッシュは track ごとに FIFO で、上限は `max_cache_bytes_per_track` / `max_cached_objects_per_track` と `max_cache_bytes_total` で設定する。track が無 publisher になってから新しい publisher を受け付けた時点で古いキャッシュを破棄し、その track の creation sequence を更新する。track 数が `max_tracks` に達した状態で新規 `PUBLISH` を受けた場合は、publisher・link・pending subscription を持たず未クローズの upstream FETCH job から参照されない最も古い creation sequence の track の cache を破棄して再利用し、再利用できなければ `EXCESSIVE_LOAD` で拒否する。track が消えたときは各 connection の `SUBSCRIBE_TRACKS` registration の `skipped` からその key を除去する。
- 下流の Object stream や FETCH_DATA stream の開設待ちの間に relay core が保持するフレームは、宛先ごとに `max_buffered_bytes_per_destination` を上限とする。payload と properties に加えて各フレームの固定コスト（16 bytes）を数え、empty payload のフレームや range end も同様に扱う。合計が上限を超える場合はバッファを増やさず、target を retire するか relayed FETCH job を upstream の取消とともに中断する。flush 後に保持フレームが残って上限を超えた場合も同じく中断する。接続単位の送信バッファ予算 `max_buffered_bytes_per_connection` も同じフレームコストで、開設済み link の送信キュー、開設待ち target のバッファ、下流接続がその接続である relayed upstream FETCH job のバッファを合算して数える。超過時は pending-open target と FETCH job を abort し、開設済み link は `link_overflow_policy` に従う。集約予算 `max_buffered_bytes_total` と `max_buffered_bytes_per_destination` も同時に評価し、いずれか一つでも超えれば同じ処理になる。
- 保留中の rendezvous 購読は `max_pending_subscriptions` 件まで、待機時間は `max_rendezvous_timeout_ms` に上限を設ける。
- 集約上限も `RelayConfig` で変更できる。`max_connections` を超える接続は登録せずポートを閉じ、新規 namespace の publication と新規 upstream FETCH job は上限到達時に `EXCESSIVE_LOAD` で拒否する。既存 namespace への publisher 追加は許可する。

## GOAWAY とドレイン

`RelayCore` は接続ごとのドレイン状態を持ち、`ControlGoAwayReceivedNotice` を受信した接続では新しい outgoing `PUBLISH` と上流 `FETCH` の開始を止める。既存の購読・出版・ピア起点の要求は drain 完了まで継続し、ピアが送った `SUBSCRIBE` の受理は `Session::register_published_track` が要求開始を行わないため GOAWAY 後も可能である。`RequestGoAwayReceivedNotice` は該当する outgoing `PUBLISH`、relayed upstream `FETCH`、購読 link、namespace publication、`SUBSCRIBE_TRACKS` registration、保留中購読を停止・取消する。

`RelayCore::drain()` は新しい接続を拒否し、handshake 済みの各接続に `GOAWAY`（timeout は `goaway_timeout_ms`）を送って `drain_deadline_ms` を設定する。handshake 未完了など GOAWAY を送れない接続（未開始接続）は即時 cleanup し、`drain` 開始後に `Connected` になった接続も開始せず cleanup する。セッションが既存処理を終えるか期限が切れると接続を cleanup し、全接続がなくなると core は closed になる。`RelayCore::close()` は GOAWAY を送らず全接続を即時 close する。`RelayServer::drain()` はアダプター側のドレイン開始で、`RelayServer::close()` は即時終了である。どちらも新しい接続をドレイン中は受け付けない。core が closed になった後も、`RelayServer` は close 待ちの接続が空になるまで非ブロッキングに接続を進め、`run` は listener を閉じる前にすべての close 完了を待つ。

## バックプレッシャと障害の観測

各 outgoing target は送信キューを持ち、Object stream 開設後はドライバーが `SessionOperations::backpressured()` を返している間フレームをキューに残す。キューが `max_link_queued_bytes`（または接続予算・全体予算）を超えたときの挙動は `link_overflow_policy` で選べる（既定 `DropFrames` は新規フレームを明示的に破棄して `RelayStats::dropped_frames` に数え、接続は維持する。`RelayStats::link_overflows` は target の送信キュー・接続予算・全体予算の超過（pending-open を含む）で、`link_overflow_policy` によらず加算する。`AbortTarget` は対象 target を retire する）。このポリシーは Object stream 開設後の送信キューにだけ適用し、ストリーム開設前のバッファは常に target を retire、relayed upstream FETCH job は常に下流・上流の要求を取消して中断する（`link_overflow_policy` の設定によらない）。リレー全体の送信バッファは `max_buffered_bytes_total`、接続ごとは `max_buffered_bytes_per_connection`、track cache の合計は `max_cache_bytes_total` で制限し、キャッシュ予算超過時は Object をキャッシュせず `cache_rejected_objects` に数える。既存キーの置換では新サイズと旧サイズの増分（負なら 0）を予算に照らし、超過する置換は拒否して既存 Object を残す。Largest Published Location（`cache.tail`）は予算超過で reject した Object の位置まで進める。ドライバーの出力側バックプレッシャ（deferred action や未回収 notice）は `SessionOperations::backpressured()` として target / FETCH 応答の送信ゲートに使い続けるが、relay adapter は transport イベントの読み取りを止めない。入力側バックプレッシャ（`input_backpressured()`、session に notice が残る状態）の間だけ adapter はイベント読み取りを止め、cycle ごとに driver の notice と opened stream を drain して解消する。peer FETCH 応答（standalone `FETCH` と fill fetch）も target / job と同じく `SessionOperations::backpressured()` で止まる有界キューに載せ、未送信 emission の payload・properties とオーバーヘッドを接続単位の `max_fetch_response_bytes` で制限する。上限を超える standalone `FETCH` は受理前に `EXCESSIVE_LOAD` で拒否し、fill 応答は応答をキューせず `abort_fetch` で FETCH data stream を `EXCESSIVE_LOAD` でリセットして終了する（abort に失敗した場合のみ空 FIN にフォールバックする）。キューは cycle ごとに、backpressure が解けている間だけ次の emission を送り、すべて送信したら `finish_fetch` する。

Session 操作のエラーは、link や要求が既に終了したことによる期待済みの stale エラーと、予期しないエラーに分類する。前者は `RelayStats::stale_session_errors`、後者は `unexpected_session_errors` と `RelayCore::take_failures()` の `UnexpectedSessionError` に記録する。期待済みとする分類は `SessionClosed`、`SessionDraining`、`HandshakeNotComplete`、`SubscriptionNotAccepted`、`UnknownStream`、`UnknownRequest`、`TrackNotPublished`、`RequestUpdatePending`、`UnexpectedMessage`、`ObjectStreamNotReady`、`AliasInUse` で、接続や要求の通常の終了競合で発生するため運用上の障害としては報告しない。予期しない分類だけを `UnexpectedSessionError` として通知する。転送できなかった Object Datagram（例: 購読者の最大 datagram 長超過）は `dropped_datagrams` と `DroppedDatagram` として publisher 側の障害として観測できる。driver が失敗した接続は、残っている通知を処理せず破棄してから cleanup し、`driver_failures` と `DriverFailed` に記録する。

`PUBLISH_DONE` は最後の active target が retire した時点で即座に再試行し、セッションが `ObjectStreamsStillOpen` を返した場合だけ `publish_done_retry_ms` から始まる指数バックオフ（上限 `publish_done_retry_max_ms`）で対象 link だけを再試行する。

`RelayConfig` は `session_config`、`driver_config`、`transport_config` を持ち、アダプターはこれらを各接続の `Session`、`SessionDriver`、`Server::listen_tls` に渡す。per-connection の受信予算は `session_config.max_session_buffered_bytes`、driver の pending 溢れ方針は `driver_config.pending_overflow`、SETUP の `MAX_FILTER_RANGES` は `max_filter_ranges` である。

## 対象外

- クライアントからの `PUBLISH_NAMESPACE` だけを根拠にした upstream `SUBSCRIBE` / `FETCH` の中継。公開は publisher クライアントの `PUBLISH` と relay からの `SUBSCRIBE_TRACKS` 起点 `PUBLISH` で行う。
- fill fetch のキャッシュ外範囲に対する upstream `FETCH`。fill はキャッシュと range end marker で応答する。
- 受信した `PUBLISH_STATE_NOTIFY` の下流 subscriber への転送と、relay からの upstream `REQUEST_UPDATE`。
- WebTransport over HTTP/3 の draft-17 以降（`webtransport-h3` upgrade token と `SETTINGS_WT_ENABLED`）。Chromium 159 が既定で使う draft-02 のみを実装する。
- WebTransport の Origin allowlist と拒否（[#104](https://github.com/OJII3/moq-mbt/issues/104)）。現状は受信した `Origin` を検証せずに受理する。

## 検証

~~~sh
bash scripts/check-relay.sh
bash scripts/check-relay-tls.sh
bash scripts/check-relay-webtransport.sh
~~~

`scripts/check-relay.sh` は Docker を使わずに loopback で `setup_probe`、publish/subscribe、Datagram、2 MiB Object、fan-out、`FETCH`、late-join、namespace 探索と `SUBSCRIBE_TRACKS` シナリオを実行する。`MOQ_RELAY_PORT` で待受 port、`MOQ_RELAY_SCENARIO_TIMEOUT` で各シナリオの期限を変更できる。`scripts/check-relay-tls.sh` は `Files` と `Generate` の両方で `/certificate.sha256` の値と実際の証明書の一致、`--tls-root` / `--tls-fingerprint` / `--tls-system-roots` / `--tls-disable-verify` の成功と拒否、削除した `--insecure` と位置引数 `CERT KEY` の拒否、interop client のコマンドラインと環境変数、TLS 供給元の検証エラーを確認する。

`scripts/check-relay-webtransport.sh` は `nix develop` 内で Playwright Chromium を使い、ネイティブリレーに対して raw QUIC の `setup_probe` とブラウザ WebTransport の接続を同時に実行し、ブラウザ subscriber の E2E（2 MiB Object と Object Datagram）とブラウザ publisher の E2E（2 MiB Object）を確認する。ネイティブリレーは upstream `REQUEST_UPDATE` を送らないため、ブラウザ publisher は `MOQ_INTEROP_BROWSER_WAIT_FOR_FORWARD=0` で forwarding 有効化を待たずに公開する。native probe の `track_probe publish` は既定で最初の forwarding 更新を待つので、ネイティブリレーに対しては `--no-wait-forward` を付けて PUBLISH 受理後すぐ送信を始める（または `--wait-for-start` で stdin リリースまで待つ）。relay から `REQUEST_UPDATE` を受信した場合は forwarding 状態に従って一時停止・再開する。`MOQ_RELAY_BROWSER_TIMEOUT` で各ブラウザシナリオの期限を変更できる。
