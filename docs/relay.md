# ネイティブリレーサーバー

`src/cmd/moq_relay` は raw QUIC 向けの Draft 22 リレーサーバーであり、`src/relay` パッケージの `RelayServer` を使う。プロトコル状態と配信ロジックは Sans-I/O の `src/relay_core` パッケージ（`RelayCore`）にあり、`src/relay` は QUIC listener、接続、driver、時計を供給するネイティブアダプターに留まる。`RelayServer::listen` は単調ミリ秒の時刻源を `clock~` で差し替えられる（既定はプラットフォームの単調時計 `@transport.monotonic_now_ms()`）。`RelayCore` は `RelayConnectionPort` のコールバックだけで接続を操作し、単一の単調時計を所有する。`RelayCore::advance_time(now_ms)` は以前の時刻より戻らないよう clamp した実効時刻を保存して返し、`RelayCore::current_time_ms()` で参照できる。`RelayCore::cycle(now_ms)` は `advance_time` を使い、注入された実効時刻で期限切れと cleanup を進める。core は `RelayConnectionPort::set_time` で現在時刻を各接続に伝え、`receive`・`tick`・`connected` など時刻を観測しうるコールバックの前に必ず呼ぶ。`tick` は引数を持たず、adapter は `set_time` で driver の `set_now_ms` を更新してから driver を進める。`set_now_ms` は `set_clock` の時刻源を置き換える明示時刻として扱う。`RelayServer` は cycle の先頭で時計を一度だけ読み、`core.advance_time` で得た clamp 済みの時刻を既存接続と新しく受け付けた接続の driver に設定して transport イベントを処理し、同じ値を `RelayCore::cycle(now_ms)` に渡す。`RelayServer::poll` の待ち時間は `core.current_time_ms()` から計算し、時計を二度読まない。`RelayServer::run` が raise するのは listener の失敗だけで、接続ごとの transport 失敗は `transport_closed` と cleanup に変換される。cycle は driver の notice と開設済み stream を期限切れ評価より先に処理し、期限と同時に到着した `PUBLISH` を購読成立として扱う。transport 終了などで closing になった接続も driver が失敗していなければ最後の tick を受け、queued な notice を処理してから cleanup する。closing 済み接続の開設済み stream は破棄してよいが notice は処理し、driver 出力の drain 後に cleanup queue を処理する。cleanup queue は最小の connection ID を 1 件ずつ処理し、cleanup 中に追加された ID も含めて昇順を保つ。`RelayCore::next_deadline_ms` は cleanup queue が非空または closing の接続がある間は現在時刻を返し、cleanup と最終 drain を遅らせない。cycle は期限切れ購読、relayed upstream FETCH job、outgoing PUBLISH、保留中 `PUBLISH_DONE` 再試行、不要 registration 解放の順に進め、各段階の後に driver 出力を drain する。観測可能なメッセージ生成順は connection ID、track key、namespace key、各 map key の昇順に固定し、期限切れ処理では upstream FETCH job map を job ID 順に、outgoing PUBLISH を connection ID 昇順・request ID 昇順に走査し、native adapter も接続 ID 昇順に transport イベントと cleanup を処理する。

## 起動

起動コマンドと証明書生成例は [README](../README.mbt.md#native-relay-server) を参照する。既定は `--bind=0.0.0.0`、`--port=4443`。起動すると実際の待受アドレスを含む `Listening on HOST:PORT` を stdout に出力する。`CERT` と `KEY` は MsQuic が読む PEM 証明書と秘密鍵で、loopback 試験には `scripts/check-relay.sh` と同じ一時 ECDSA P-256 証明書を使える。

## 動作

- クライアント接続は ALPN `moqt-22` の raw QUIC で受け付け、サーバー側 `SETUP`（`MAX_FILTER_RANGES=64`、`MOQT_IMPLEMENTATION=moq-mbt-relay/0.7.0`）を送る。
- `PUBLISH` を受理して track を登録し、`SUBSCRIBE` / `REQUEST_UPDATE` を受理して Object stream と Datagram を subscriber ごとの Track Alias に書き換えて転送する。複数 publisher が同じ track を公開している間は track を維持する。
- 停止処理中の link（`SUBSCRIBE_TRACKS` の終了など）は新しい Object stream target や Datagram を開かず、`REQUEST_UPDATE` を `0x0` で拒否して retire し、既存 target の drain が済んでから `PUBLISH_DONE` を完了する。publisher 終了時も既存の停止 `PUBLISH_DONE` code を上書きしない。停止した link が drain 完了または peer による PUBLISH 終了で片付いたときは、その元の `SUBSCRIBE_TRACKS` registration が残り、現在の prefix が track に再び一致していれば PUBLISH を再評価する。
- 受信した Normal Object を track ごとにメモリへ保持し、standalone `FETCH` と `FILL_PARAMETERS` の fill fetch を提供する。キャッシュに無い範囲を含む standalone `FETCH` は、生存中の publisher がいれば relay から upstream `FETCH` を発行し、返却された Object をキャッシュしつつ転送する。キャッシュ内の欠落区間は Unknown Range の range end marker で示す。publisher がいない、または upstream `FETCH` が応答前に失敗してキャッシュに Object がある場合はキャッシュから返す。どちらも無い場合は `INVALID_RANGE` で拒否する。fill fetch はキャッシュと range end marker のみを使う。relayed upstream FETCH job と `SUBSCRIBE_TRACKS` 起点の outgoing `PUBLISH` は `max_request_wait_ms` の待機締切を持ち、上流の応答・Object・range end・完了や link 作成で更新・解除する。期限切れの FETCH job は上流を取消し、下流未受理なら cache 提供または `TIMEOUT` 拒否、受理済みなら下流を取消して mapping とバッファを解放する。outgoing `PUBLISH` は link が作成されるまで待機締切を持ち、未受理のままでも受理済みで link 未作成でも期限を過ぎると local request を取消して状態を削除し、link 作成後は締切を解除する。`FETCH_UPDATE` を拒否したときも relayed upstream job を解放し上流を取消す。
- `INCLUDE_PROPERTIES` を `SUBSCRIBE` / `TRACK_STATUS` / `FETCH` / `SUBSCRIBE_TRACKS` に反映する。`PUBLISH` のパラメータは track ごとに保持して後続の購読と relay からの `PUBLISH` に転送する（`SUBSCRIBE_TRACKS` 起点の `PUBLISH` には `AUTHORIZATION_TOKEN` を複製しない）。同じ接続に同じ track の直接購読がある場合は `SUBSCRIBE_TRACKS` 起点の `PUBLISH` を重複送信しない。`SUBSCRIBE_TRACKS` 起点の `PUBLISH` が先に成立している状態で同じ track の直接 `SUBSCRIBE` を受理した場合は、その outgoing `PUBLISH` を停止し、drain 後に `PUBLISH_DONE` を完了させて直接購読へ一本化する。直接購読終了後は `SUBSCRIBE_TRACKS` の現在の prefix に従って改めて配信対象へ戻す。
- `PUBLISH_NAMESPACE` / `SUBSCRIBE_NAMESPACE` / `SUBSCRIBE_TRACKS` を中継し、namespace は広告元が残る間だけ `NAMESPACE` / `NAMESPACE_DONE` を配信する。`SUBSCRIBE_TRACKS` に一致する track は relay から `PUBLISH` を送る。
- `TRACK_STATUS` は保持済みの最大 Object 位置と Track Properties を返す。未知 track への `SUBSCRIBE` は `RENDEZVOUS_TIMEOUT` があれば期限まで待って `TIMEOUT`、なければ `DOES_NOT_EXIST` で拒否する。
- キャッシュは track ごとに FIFO で、既定では 1 track あたり 64 MiB / 65,536 Objects まで保持する。track が無 publisher になってから新しい publisher を受け付けた時点で古いキャッシュを破棄し、その track の creation sequence を更新する。track 数は既定 1024 まで。上限到達時に新規 `PUBLISH` を受けた場合は、publisher・link・pending subscription を持たず未クローズの upstream FETCH job から参照されない最も古い creation sequence の track の cache を破棄して再利用し、再利用できなければ `EXCESSIVE_LOAD` で拒否する。track が消えたときは各 connection の `SUBSCRIBE_TRACKS` registration の `skipped` からその key を除去する。
- 下流の Object stream や FETCH_DATA stream の開設待ちの間に relay core が保持するフレームは、宛先ごとに既定 16 MiB（`RelayConfig::max_buffered_bytes_per_destination`）を上限とする。payload と properties に加えて各フレームの固定コスト（16 bytes）を数え、empty payload のフレームや range end も同様に扱う。合計が上限を超える場合はバッファを増やさず、target を retire するか relayed FETCH job を upstream の取消とともに中断する。flush 後に保持フレームが残って上限を超えた場合も同じく中断する。
- 保留中の rendezvous 購読は既定 256 件まで、待機時間は 60 秒に上限を設ける。`RelayConfig` でこれらの上限を変更できる。
- 集約上限も `RelayConfig` で変更できる。`max_connections` を超える接続は登録せずポートを閉じ、新規 namespace の publication と新規 upstream FETCH job は上限到達時に `EXCESSIVE_LOAD` で拒否する。既存 namespace への publisher 追加は許可する。

## 対象外

- WebTransport サーバー（Browser との相互接続は `scripts/interop-relay.sh` の固定 aiomoqt relay を使う）。
- クライアントからの `PUBLISH_NAMESPACE` だけを根拠にした upstream `SUBSCRIBE` / `FETCH` の中継。公開は publisher クライアントの `PUBLISH` と relay からの `SUBSCRIBE_TRACKS` 起点 `PUBLISH` で行う。
- fill fetch のキャッシュ外範囲に対する upstream `FETCH`。fill はキャッシュと range end marker で応答する。
- 受信した `PUBLISH_STATE_NOTIFY` の下流 subscriber への転送と、relay からの upstream `REQUEST_UPDATE`。

## 検証

~~~sh
bash scripts/check-relay.sh
~~~

Docker を使わずに loopback で `setup_probe`、publish/subscribe、Datagram、2 MiB Object、fan-out、`FETCH`、late-join、namespace 探索と `SUBSCRIBE_TRACKS` シナリオを実行する。`MOQ_RELAY_PORT` で待受 port、`MOQ_RELAY_SCENARIO_TIMEOUT` で各シナリオの期限を変更できる。
