# 設計メモ

## 対象

MoQ Transport Draft 22 を実装する。プロトコルのバージョンはトランスポートでの交渉結果からセッション作成時に明示し、セッション中は固定する。受信データからバージョンを推測しない。

## パッケージの役割

| パッケージ | 責務 |
| --- | --- |
| `moq_core` | Sans-I/O の純粋なプロトコル規則（LOCATION_FILTER のクランプ、締切の飽和加算） |
| `protocol` | Draft 22 のメッセージ、wire format、エンコードとデコード |
| `session` | ロール非依存の MoQ セッションの状態、制御メッセージ、受信イベントと送信アクション |
| `driver` | 送信アクションをトランスポートへ流す portable な pump と queue 管理 |
| `transport` | Native の MsQuic `Connection` / `Server` listener、`SessionTransport` アダプター、QUIC セッション用 facade |
| `relay_core` | Sans-I/O のリレー状態機械（接続管理、購読配信、キャッシュ/FETCH、名前空間） |
| `relay` | Native の Draft 22 リレーサーバーアダプター（QUIC listener、接続、時計） |
| `js_adapter` | Browser の WebTransport アダプターと `BrowserClient` facade |
| `test_support` | 公開 `SessionTransport` / `SessionDriver` を使う scripted transport |

依存の向きは `session` から `protocol` / `moq_core` / `lifecycle`、`driver` から `session`、各トランスポートアダプターから `session` と `driver`、`relay_core` から `protocol` / `session` / `driver` / `moq_core`、`relay` から `relay_core` / `transport` とする。セッションは MsQuic や WebTransport の API に依存しない。Native の `transport` と Browser の `js_adapter` はどちらも共有の `SessionDriver` と `SessionTransport` 契約を使い、固有の I/O と facade だけを提供する。

## ロール境界

`session` の `Session` はクライアント専用ではなく、SETUP 後のプロトコル状態機械とリクエスト・購読・Object の状態を所有するロール非依存の公開 API とする。`Session::new(role, ...)` で `SessionRole::{Client, Server}` を明示し、Request ID の採番・検証パリティと SETUP 交換の方向はこのロールに従う。クライアント側 SETUP 交換は `client_handshake.mbt` の `ClientHandshake`、サーバー側は `server_handshake.mbt` の `ServerHandshake` が担当し、`client_handshake.mbt` にサーバー固有の処理を持ち込まない。`transport` はクライアント接続を作る `Connection::connect` と、サーバー接続を受け付ける `Server::listen` / `Server::accept` の両方を提供する。`js_adapter` の `BrowserClient` はクライアント専用 facade として残る。リレーサーバーの調停・転送・キャッシュは `relay_core` パッケージが同じ `Session` と `SessionDriver` の上に構築し、`relay` は QUIC の listener・接続・時計を供給する薄いアダプターに留める。

## リレーサーバー

`relay_core` パッケージの `RelayCore` はネットワーク I/O・プラットフォーム時計・transport 型に依存しない Sans-I/O のリレー状態機械とする。各接続は `RelayConnectionPort` のコールバック（`SessionOperations`、driver の tick/notice/期限、接続終了）だけを通じて操作し、`RelayCore::cycle(now_ms)` が注入された単調時刻で期限切れ・driver 出力・cleanup を進める。`RelayCore` は自身の単調時計を所有し、`advance_time(now_ms)` で clamp した実効時刻を保存・返却し、`current_time_ms()` で参照できる。`RelayConnectionPort` は `set_time` で core の現在時刻を受け取り、core は `receive`・`tick`・`connected` など時刻を観測しうるコールバックの前に必ず `set_time` を呼ぶ。`SUBSCRIBE_TRACKS` 起点の `PUBLISH` と直接購読が同じ接続・track で重複しないよう、直接購読の受理時には既存の outgoing `PUBLISH` を停止し、drain 後に登録を解放する。停止処理中の link は `REQUEST_UPDATE` を `0x0` で拒否して retire し、publisher 終了時も既存の停止 `PUBLISH_DONE` code を上書きしない。`FETCH_UPDATE` を拒否したときは relayed upstream FETCH job を解放し上流 FETCH を取消す。`relay` パッケージの `RelayServer` は `transport.Server` で raw QUIC 接続を受け付け、`SessionRole::Server` の `Session` と `QuicSessionDriver` を生成してポートを `RelayCore` に登録する。単一スレッドのイベントループが transport イベントと `Server::activity` / `wait` の多重化を担当し、`RelayCore::next_deadline_ms` を使って待ち時間を決める。`RelayServer::run` が raise するのは listener の失敗だけで、接続ごとの transport 失敗は `transport_closed` と cleanup に変換される。track と namespace のハブおよび上限付きキャッシュを `Session` の外側に置くことで、各接続のプロトコル状態とリレー全体の状態を分離する。`RelayCore` は `test_support.ScriptedTransport` を使った scripted テストで、実ネットワークなしに publish/subscribe と期限切れを検証できる。対応機能と制約は [relay notes](relay.md) を参照する。

`RelayCore::cycle(now_ms)` は `advance_time` で時刻を単調に clamp した後、全接続の driver を tick し、driver が保持する notice と開設済み stream を drain してから rendezvous 購読の期限切れを評価する。closing になった接続も driver が失敗していなければ最後の tick を受け、queued な notice を処理してから cleanup する。closing 済み接続の開設済み stream は破棄してよいが、notice は他の peer を更新しうるため処理し、driver 出力をすべて drain してから cleanup queue を処理する。cleanup queue は常に最小の connection ID を 1 件ずつ処理し、cleanup 中に追加された ID も含めて全体を昇順に保つ。`RelayCore::next_deadline_ms` は cleanup queue が非空または closing の接続がある間は現在時刻を返し、cleanup と最終 drain を遅らせない。tick と接続開始の前に core は `RelayConnectionPort::set_time` で現在時刻を伝え、native adapter は cycle の先頭で時計を一度だけ読んで `core.advance_time` に渡し、その clamp 済みの時刻を既存接続と受け付けた接続の driver への `set_now_ms`、transport イベント処理、`core.cycle(now)` に使う。`RelayConnectionPort::tick` は引数を持たず、`set_time` 済みの時刻で driver を進める。`RelayServer::poll` の待ち時間は `core.current_time_ms()` から計算し、時計を二度読まない。`SessionDriver::set_now_ms` は `set_clock` で設定した時刻源を置き換える明示時刻として扱う。これにより core と transport イベント処理が同じ注入時刻を使い、その時刻が driver と session に伝わる。cycle は以降、期限切れ購読、relayed upstream FETCH job の期限切れ、outgoing PUBLISH の期限切れ、保留中の `PUBLISH_DONE` 再試行、不要になった registration の解放を順に進め、各段階の後に driver 出力を drain する。期限と同じ cycle に到着した `PUBLISH` は期限切れより先に配送されるため、`TIMEOUT` ではなく購読成立になる。

リレーが観測可能なメッセージを生成する順序は決定的にする。`RelayCore::connection_ids()` は昇順の ID を返し、track と namespace の map は key 順、connection 内の registration・購読・fetch-job map は key 順に走査して `PUBLISH` / `NAMESPACE` / fetch の開始・取消・解放を行う。期限切れ処理では `expire_upstream_fetches` が upstream FETCH job map を job ID 順に、`expire_outgoing_publishes` が connection ID 昇順・request ID 昇順に走査する。native adapter も保持する接続を ID 昇順に走査して transport イベント処理と cleanup を行う。並び順が結果に影響しない内部走査だけを未整列のまま残す。

`RelayConfig` は track cache などの上限に加えて `max_buffered_bytes_per_destination`（既定 16 MiB）を持ち、下流の Object stream が開く前に relay core が保持する `OutgoingTarget` のフレームと、downstream の FETCH_DATA stream が開く前に保持する relayed upstream FETCH job のフレームを、各フレームの固定コスト（16 bytes）と payload・properties のバイト数で制限する。上限を超えるフレームは追加せず、target は retire、FETCH job は下流と上流の要求を取消して処分し、保持バッファを解放する。flush が送信できずにフレームが残った場合も、flush 後に残ったバッファが上限を超えていれば同じく FETCH job を中断する。集約上限として `max_connections`（既定 1024）、`max_namespaces`（既定 1024）、`max_upstream_fetch_jobs`（既定 256）、`max_request_wait_ms`（既定 60000、0 で無期限）を持つ。`max_connections` を超える接続は登録せずポートを閉じる。新規 namespace の publication は `max_namespaces` 到達時に `EXCESSIVE_LOAD` で拒否し、既存 namespace への publisher 追加は許可する。relayed upstream FETCH job は `max_upstream_fetch_jobs` 到達時に新規 upstream FETCH を `EXCESSIVE_LOAD` で拒否する。`max_request_wait_ms` は relayed upstream FETCH job と `SUBSCRIBE_TRACKS` 起点の outgoing `PUBLISH` の待機締切で、上流 FETCH の応答・Object・range end・完了や outgoing `PUBLISH` の link 作成で更新・解除する。期限を過ぎた FETCH job は上流を取消し、下流未受理なら cache 提供または `TIMEOUT` 拒否、受理済みなら下流を取消して全 mapping とバッファを解放する。outgoing `PUBLISH` は link が作成されるまで待機締切を持ち（未受理のままでも、受理済みで link 未作成でも）、期限を過ぎると状態を削除して local request を取消し、link 作成後は締切を解除する。track 数が `max_tracks` に達した状態で新規 `PUBLISH` を受けた場合は、publisher・link・pending subscription を持たず、閉じていない upstream FETCH job からも参照されていない最も古い creation sequence の track を選び、新規 `PUBLISH` の受理が成功してから cache を破棄して枠を再利用する。creation sequence は track の cache を新しい publisher incarnation で破棄するたびに更新し、track が消えたときは各 connection の `SUBSCRIBE_TRACKS` registration の `skipped` からその key を除去する。受理できない場合はその track を変更しない。再利用できる track が無い場合だけ `EXCESSIVE_LOAD` で拒否する。

## セッションとトランスポートの境界

セッションはネットワーク I/O やスレッドを持たない Sans-I/O の状態機械とする。受信バイト列や datagram、ストリームの終了・リセット、明示的な時刻更新を入力として受け取り、トランスポート操作の `SessionAction` を返す。`SessionAction` はストリームの開設・送信・abort・stop receiving・接続終了だけを表し、アプリケーション向けの `SessionNotice` は別のキューに入る。生の `Session` は送信アクションを実行した後に `take_notices()` を呼んで notice を回収する必要がある。`SessionDriver` は `dispatch`、`receive`、`pump`、`tick`、`take_notices`、失敗処理の各境界でセッションの notice を自動的に回収するため、driver を使うアダプターや facade は個別に session を drain しない。また、直接呼んだ `accept_*` などのセッション操作が返すアクションを `dispatch` する前でも、その操作が発行した notice は `dispatch` 入口で失われずに driver の queue へ移される。`SessionDriver::operations()` は transport 型に依存しない driver 所有の `SessionOperations` handle を返す。handle の各操作は session の notice を driver の queue へ自動で回収し、driver の共有時計を進め、操作が返した `SessionAction` を呼び出し元へ返さず driver の上限付き保留 queue と pump に流す。エラーは `SessionOperationError` で session の拒否 (`Session`) と driver の終端失敗 (`Driver`) を区別し、driver が失敗済みなら session を変更せず拒否する。`Session::open_object_group` / `begin_object` が返す writer も driver 所有の `SessionObjectGroupWriter` / `SessionObjectWriter` が包み、各操作の action を自動で流す。生の `Session` は action を自分で管理する Sans-I/O 呼び出し元向けの API として残る。生の `Session` は呼び出し元が渡す `Clock` イベントだけで時刻を管理し、プラットフォーム時計の読み取り関数は持たない。ドライバー経由では `SessionDriver` が単一の時計を所有する。

アダプターはセッションの送信アクションを QUIC / WebTransport の操作に変換し、トランスポートの受信イベントをセッションへ渡す。セッションと driver の境界では、Request ID、Stream ID、Track Alias、Object stream token、Object Datagram token をそれぞれ別の newtype（`RequestId`、`StreamId`、`TrackAlias`、`ObjectStreamToken`、`DatagramToken`）で表し、raw な数値の取り違えを型で防ぐ。`SessionAction` / `SessionEvent` / `SessionNotice` と `SessionTransport` の stream 引数も `StreamId` を使い、datagram の token は `DatagramToken`、Object stream の token は `ObjectStreamToken` を使う。ワイヤ上の Request ID、終了コード、締切時刻（ミリ秒）、Object/Group ID などは引き続き `UInt64` として扱う。実際の MsQuic / WebTransport API が要求する raw な stream 参照や datagram send ID はバックエンド境界でのみ `StreamId` / `DatagramToken` と変換し、それ以外の session-facing な状態は型付き ID で保持する。

Native 側は `transport` の `QuicSessionTransport` が `Connection` に対する `SessionTransport` の primitive 操作を実装し、send と datagram の完了を `TransportWriteOutcome` の callback へ対応付ける。`QuicSessionTransport` の待機表は session-facing な stream を `StreamId` で、datagram send をバックエンドが割り当てる raw な datagram send ID で管理し、`Connection` の raw `Int64` stream ID との変換は実際の操作呼び出しと完了イベント受信の境界でだけ行う。stream send は stream ごとに、datagram send は `DatagramSendStateChanged` が運ぶ datagram send ID ごとに待機し、final state でのみ待機を解放する（`Acknowledged` / `AcknowledgedSpurious` は `Written`、`Canceled` は `WriteCanceled`、`LostDiscarded` は `WriteFailed(Unavailable)`、`Sent` / `LostSuspect` / `Unknown` は待機を継続）。接続終了や close 時は完了イベントが来ない残りの datagram waiter を `Abandoned` として解放し、driver の in-flight slot を回収する。失敗は `TransportFailure`（MsQuic の status は `Backend`、利用不能は `Unavailable` など）として返す。`QuicSessionDriver` は `SessionDriver` を生成し、stream delivery capability を `committed=true, abort_after_fin=true` に設定し、単一の単調時計（既定はプラットフォームの単調時計 `@transport.monotonic_now_ms()`、呼び出し元が `clock` で差し替え可能）を driver 経由で session と共有する。また `@transport.Event` を session event や transport completion へ変換する `handle_transport_event` を提供する。Browser 側の `WebTransportSessionDriver` と `BrowserClient` も同じ `SessionDriver` と `SessionTransport` 契約を使い、アプリケーションや probe は facade の `operations()`、`start`、`next_notice`、`next_opened_stream`、`pump`/`tick`、`take_notices`、`take_opened_streams`、`failure` だけを扱う。`transport` の `QuicSessionDriver` も `operations()` を公開し、facade は生の `Session` や `dispatch` を露出しない。

アダプターがローカル上限（受信イベント数、受信バイト数、active stream 数）に達した場合、Native adapter は該当 stream の受信 callback を停止し、アプリケーションが event を取り出した後に再開する。停止したまま継続できない stream は `SessionEvent::StreamDropped` でそのストリームだけを通知する。session は該当ストリームの受信状態と Object drain を解放し、`SessionNotice::StreamDropped` で理由をアプリケーションへ返す。`TransportFailed` は接続全体の I/O が継続できない場合に限る。control stream の停止だけはプロトコルを継続できないため session の終了にする。

送信アクションの実行は `driver` の `SessionDriver` に集約する。アダプターは `SessionTransport` の primitive 操作だけを実装する。driver は Stream ごとの順序を守り、transport の一時的な拒否を再試行する。`SessionDriverConfig` は送信中の操作数や待機キューの上限を設定する。`dispatch` が `QueueFull` を返した場合、呼び出し元は同じアクションを保持し、空きができた後に再試行する。session 操作自体は繰り返さない。`TooLarge` はバッチまたは単一アクションが上限を超えたことを示す。バッチは順序を保って小さく分割し、それぞれを再ディスパッチできる。単一アクションがバイト上限を超える場合だけは再試行できない。notice はアクションバッチの admission や再試行の対象外であり、`QueueFull` や `TooLarge` でアクションが拒否されてもセッション操作で発生した notice は一度だけ driver の notice queue に届き、同じアクションを再ディスパッチしても重複しない。

driver は開設や書き込みの完了、失敗をセッションイベントに変換する。書き込みのローカル完了と、FIN を含む Stream 全体が transport で確定した `StreamDataCommitted` は別のイベントである。どちらも相手アプリケーションの処理完了を意味しない。Subgroup Delivery Timeout は Stream 確定まで有効とする。

`SessionDriver` は単一スレッド専用で、公開メソッドと完了 callback は同じスレッド上で直列に呼び出す。別スレッドで完了する transport は callback を driver 所有スレッドへ戻してから呼び出す。driver 内で callback と pump の共有状態をロックして直列化する仕組みは持たない。

`AbortSend` を受けた driver は、そのストリームに残っている未送信アクションを破棄する。session は `AbortSend` を返した時点でそのストリームの保留送信数を閉じるため、GOAWAY の drain は abort した Object stream を待たない。abort 後に遅れて届いた `SendCompleted` は無視してよい。この契約により、アプリケーションが `SendCompleted` を注入して drain を補う必要はない。

受信側のバッファ上限、データのコピーまたは保持期間も API ごとに明示する。session の受信バッファ上限と閉鎖・廃棄後の request stream tombstone 保持数は `SessionConfig` に集約し、`Session::new` の `config` 引数で指定する。未指定時は `SessionConfig::default()` を使う。control stream の受信バッファ上限は SETUP handshake 中のバッファにも適用される。

## Session の状態所有

`Session` をプロトコル操作の公開 API とし、Request ID、Track Alias、リクエストの応答・終了状態、購読、および Object stream の状態を所有させる。リクエストストリームの受信バッファと応答デコードは PUBLISH / SUBSCRIBE で同じ経路を使い、受理状態や Alias の正本を一つにする。Alias からリクエストへの検索表は、この状態を参照するための索引として扱う。

双方向の request stream からプロトコル上の所有者への索引は `Session` の単一の route map に集約する。route は local の PUBLISH / SUBSCRIBE response、peer PUBLISH、peer SUBSCRIBE、FETCH、namespace publication / subscription、TRACK_STATUS、SUBSCRIBE_TRACKS の各 family を区別し、payload 状態の正本は family ごとの map / struct に残す。ストリームの開設、受信した最初のメッセージの分類、存在確認、FIN / reset / cancel / end、protocol error 時の処理、Request ID の逆引き、drain の稼働判定は、いずれもこの route を通じて family へ委譲する。request stream の route は、双方向とも閉じた後に tombstone として残し、終了後に遅れて届いた event を別の family や新しい peer request として誤配送しない。tombstone は `SessionConfig::max_closed_request_stream_routes` で上限を設け、上限超過時は最も古い closed route から退避する。退避後の lightweight な discarded marker も同じ上限の FIFO で管理し、古い marker から解放する。

`Session` の family 状態は `ControlState`、`RequestRoutingState`、`TrackRequestsState`、`FetchState`、`NamespaceState`、`SubscriptionTracksState`、`TrackStatusState`、`ObjectStreamsState` の private な構造体に分ける。route map と tombstone 索引は `RequestRoutingState` が持ち、各 family の正本状態は family ごとの構造体が所有する。相互参照は route の `RequestStreamOwner`、`RequestLifetime` アクセサ、subscription stream から publisher request を解く helper に閉じる。route の遷移、route が指す lifetime の更新、protocol error 時の処分（session 終了 / request cancel / stream の停止のみ）、inbound token の route 検証は、owner family ごとの分岐を各ファイルに分散させず、`RequestStreamOwner` をキーにした private helper に集約する。

要求の受理段階（pending / accepted / terminal）は共有の `RequestPhase` として扱い、`RequestLifetime` の送受信方向の終了とは別の状態にする。track の PUBLISH / SUBSCRIBE、FETCH、namespace publication / subscription、TRACK_STATUS 要求、SUBSCRIBE_TRACKS はこの phase を使い、peer 側の受信 TRACK_STATUS だけは応答を返したかどうかを表す family 固有の `answered` を持つ。terminal でも `PUBLISH_DONE` 後の Object drain が残るため、stream 数・稼働数・保留中の完了通知と drain 完了条件は `ObjectDrain` に集約する。Datagram の配送可否も同じ `ClientRequest` の状態判断を参照する。

Subgroup の reader / writer と送信完了待ちの状態は private なストリーム状態として管理し、処理を責務ごとのファイルへ分割する。Publisher / Subscriber の利便 API が必要になった場合は、`Session` の操作と通知を使う上位のラッパーとして構築する。

track 名の逆引きは session が所有する。`track_for_request`、`subscription_track`、`track_alias_for_request` を公開し、`LocalPublishAccepted`、`LocalSubscriptionEnded` / `PeerSubscriptionEnded`、`ObjectReceived`、`ObjectDatagramReceived` の notice には track を載せ、`LocalPublishAccepted` は alias も返す。アプリケーションは track 名だけを目的とした対応表を持たない。

Object の送信も session 側の状態を使う。`send_object_datagram_for_track` は publisher 側の track から forwarding 中の subscription を列挙し、subscription ごとの Track Alias に詰め替えて datagram を返す。`ObjectGroupWriter` は `open_object_group` が返す `ObjectStreamToken` ベースの thin な handle で、Object ID の採番、`rotate`、FIN 待ち、abort を session の状態だけで説明する。`StreamPurpose::Object(ObjectStreamToken)` と `ObjectGroupWriter::token()` は同じ token を公開する。128 objects ごとの rotation のような方針はアプリケーション側に残す。

Object の送信は Stream の開設後に受け付ける。大きな Object は `begin_object` で長さを宣言し、`ObjectWriter::write` で分割して渡し、`finish` で入力の完了を検証する。各操作が返すアクションは driver に渡す。`write` の chunk は driver の待機バイト上限以下にする。既に生成した単一アクションが上限を超えると `TooLarge` からの再試行はできず、Subgroup の abort が必要になる。受信側は Object を一つの値として組み立て、そのバッファの上限は `SessionConfig::max_object_buffer_bytes` で指定する（既定 16 MiB）。

## セッション設定

`SessionConfig` は session のメモリ上限と route tombstone・完了リクエストの保持数を一か所に集約する public な設定値で、全項目を `UInt64` で表す。`Session::next_deadline_ms()` が返す締切に合わせて、アダプターは `tick` を予約する。

| フィールド | 既定値 | 意味 |
| --- | --- | --- |
| `control_stream_buffer_limit` | 1 MiB | peer control stream の受信バッファ上限。SETUP handshake 中も含む |
| `request_stream_buffer_limit` | 65546 bytes | 全 request family の受信 request-stream メッセージバッファ上限。peer request と local request の response に共通 |
| `fetch_data_buffer_limit` | 1 MiB | 受信 FETCH data stream のバッファ上限 |
| `unclassified_stream_buffer_limit` | 1 MiB | 種類確定前の受信 stream header バッファ上限 |
| `max_object_buffer_bytes` | 16 MiB | 1 つの受信 Subgroup / Object を組み立てるバッファ上限 |
| `max_closed_request_stream_routes` | 1024 | 双方向とも閉じた request stream route tombstone と、退避後の discarded marker をそれぞれ保持する FIFO の上限 |
| `max_completed_requests` | 1024 | 完了して参照されなくなったリクエストレコードの保持上限。0 は無制限 |

バイト上限はバッファ容量であり、`0` はそのバッファに 1 byte も保持できないことを意味する。`max_closed_request_stream_routes` と `max_completed_requests` の `0` だけが無制限保持を意味する。どちらの場合も `Session::new(role, ..., config=config)` で明示し、native の `QuicSessionDriver` は session を渡す形で、browser の `WebTransportSessionDriver::from_setup` と `BrowserClient::connect` は `config` 引数で同じ設定を受け取る。

Delivery Timeout の意味論は `Session` が所有する。`Session` は期限付きアクションの締切を計算し、期限切れ時に適用する送信停止コード、`AbortSend`、notice、保留中の datagram send の解放を決める。`Session` は最後に受け取った `Clock` イベントの時刻を期限付き操作の現在時刻として使う。`SessionDriver` は単一の単調時計を所有し、イベント配送・アクション投入・pump・`tick` の境界で共有時刻を `Clock` としてセッションへ供給し、Object stream や GOAWAY の期限切れを進める。driver は transport への投入直前にも時計を確認し、待機中の期限付きアクションが期限を過ぎていれば、protocol の停止コードや停止通知を捏造せず、中立な `ActionDeadlineExpired(TimedActionId)`（`StreamSend` / `DatagramSend`）イベントで session へ通知し、その待機アクションと同一 stream の待機アクションを破棄する。session はこのイベントを受けて、chunk にはローカル送信停止（コード 2）相当の処理、datagram には保留送信の解放を適用する。したがって driver を使うアダプターは `Clock` イベントを手動で注入しない。生の Sans-I/O `Session` を直接使う場合は、期限付きの Object 入力や Subgroup の終了の前に `Clock` イベントを渡す。adapter は Stream 確定と FIN 後の abort の能力を session に登録する。Browser の Web Streams は close 処理中の abort を保証できないため、非ゼロの Subgroup Delivery Timeout は明示的に拒否する。

Object Datagram の送信は `DatagramToken` で追跡する。`send_object_datagram` は `(DatagramToken, actions)` を返し、`send_object_datagram_for_track` は fan-out した datagram ごとの `DatagramToken` を返す。session は投入時に `DatagramQueued(token)`、transport がローカル書き込みに失敗した時に `DatagramLocalWriteFailed(token, failure)` を通知する。`failure` は魔法の数値ではなく `TransportFailure` で、実バックエンドの数値コードは `Backend` に格納する。`DatagramQueued` はローカル transport への投入であり、ピアへの到達や QUIC ACK を意味しない。送信可能な最大サイズは `max_datagram_length()` で問い合わせる。

## 再接続時の購読復元

`Session` はアプリケーションが作成した SUBSCRIBE を desired subscription として保持する。接続が切れたら `desired_subscriptions()` で状態を取り出し、再接続用の `Session::new(..., desired_subscriptions=desired, config=config)` に渡す。新sessionはSETUP完了後に購読を再発行し、新しいrequest IDを割り当てる。個別のdesiredを終了するには `cancel_request` を使い、切断中にtrackのdesiredを外すには `forget_desired_subscriptions` を使う。

ネットワーク接続の再試行や待ち時間は引き続きアダプターまたはアプリケーションが決める。sessionは再接続後の購読状態とrequest IDの再作成を担当する。

`SessionError::message()` と `Show` はユーザー表示用の説明を返す。`close_code()` は接続終了コードを持つHandshakeErrorの場合に限って値を返す。その他のsession errorはローカルAPIの誤用やstream単位の失敗でも発生するため、共通の接続終了コードへ変換しない。

## リクエスト lifecycle の notice と受信 token

`SessionNotice` のうちリクエスト lifecycle を表す通知は、方向を接頭辞で明示する。セッションが開始・送信したリクエストの受理・拒否・更新・終了は `Local`、peer が開始したリクエストとその更新の要求・受理・拒否・終了は `Peer` とする。たとえば local PUBLISH / SUBSCRIBE の結果は `LocalPublishAccepted` / `LocalSubscribeEstablished`、peer 側の要求は `PeerPublicationRequested` / `PeerSubscriptionRequested`、更新の要求は `PeerSubscriptionUpdateRequested`、local 側の更新結果は `LocalSubscriptionUpdateAccepted` / `LocalSubscriptionUpdateRejected` になる。handshake、control、data、object、stream、session の通知は方向に依存しない名前を保つ。

peer が開始した request と update の通知は、raw な Request ID / Stream ID の組ではなく不透明な `InboundRequest` / `InboundRequestUpdate` token を運ぶ。対象には `PeerFetchCancelled` や `PeerNamespaceDiscovered` / `PeerNamespaceNoLongerAvailable` のように peer が開始した namespace subscription に紐づく通知も含む。token は `new(...)` と `request_id()`、`update_id()`、`stream()` getter だけを公開し、フィールドは package 内に閉じる。アプリケーションは `Peer*Requested` や `Peer*UpdateRequested` で受け取った token をそのまま対応する `accept_*` / `reject_*`、`accept_*_update` / `reject_*_update` に渡す。session は渡された token の Request ID、update ID、Stream ID を既存の route と family の保留状態に照合し、別 family、古い、または別 stream の token を状態を変えずにエラーで拒否する。local / outbound の操作は引き続き `RequestId` や `StreamId` を直接受け取る。

`PeerFetchReset(RequestId, StreamId, UInt64)` は token を運ばない例外とする。これは peer が送信側 fetch data stream の受信を停止したことを表し、`StreamId` は request stream ではなく fetch data stream、`RequestId` はその data stream に対応する fetch 状態の Request ID を表す。対応する fetch には peer が開始した FETCH だけでなく、peer の SUBSCRIBE に付いた fill fetch（独自の request stream を持たない）もあるため、`InboundRequest` token では表現しない。

## Request stream lifetime

local PUBLISH、local SUBSCRIBE、peer SUBSCRIBE は同じ `RequestLifetime` で local send と peer send の終了を記録する。FIN は peer send 方向だけを閉じ、request の取消や Object stream の終了にはしない。RESET、STOP_SENDING、明示取消は共通遷移を通し、まだ開いている方向への transport action と `LocalSubscriptionEnded` / `PeerSubscriptionEnded` を一度だけ返す。`PUBLISH_DONE` の受信と Subgroup/Object stream の drain は request cancellation とは別に管理する。

`PUBLISH_DONE` と初回要求への `REQUEST_ERROR` を受信したら、local send 方向に一度だけ FIN を送る。`PUBLISH_DONE` 後も、通知された stream 数に達するまで遅着 Object を受信する。送信側は開設待ちの Object stream の callback も待ち、開設後に reset した空の stream も `PUBLISH_DONE` の stream 数に含める。

ローカル SUBSCRIBE で今後の更新が不要になった場合は、`finish_subscription_updates` で更新の送信方向だけを閉じる。以後の更新送信は拒否するが、相手の応答と Object の受信は継続する。

request stream の route 索引は、local / peer の FIN、reset、cancel、end によって両方向とも閉じた route だけを tombstone として保持する。active または片方向だけ閉じた route は退避対象にせず、終了後に遅れて届いた event を新しい peer request として誤配送しない。tombstone は直ちに消さず、`SessionConfig::max_closed_request_stream_routes` を超えた時に最も古い closed tombstone から退避する。退避した stream は軽量な discarded 状態として遅着 event を無視し、unwrap や新しい request への誤分類を避ける。discarded marker も同じ上限の FIFO で管理して上限超過時に古いものから解放し、各 stream の FIN または RESET でも marker と関連 buffer を解放する。`max_closed_request_stream_routes = 0` は無制限に保持し、session の終了時は bound にかかわらず全 route と tombstone を解放する。Object stream tombstone はその stream の FIN または RESET で解放する。通常の SUBSCRIBE Alias は、`PUBLISH_DONE` の stream 数と観測済み stream 数が一致し、active Object stream がなくなった時に解放する。

## Draft 22 のスコープと制約

購読フィルターは stream と Datagram の Object 送信に共通して適用する。相対フィルターの開始位置は初回要求の受理時とフィルターを明示した更新時に確定し、他のパラメーターだけの更新では維持する。`NEW_GROUP_REQUEST` の送信には、相手の `SUBSCRIBE_OK` に `DYNAMIC_GROUPS=1` が必要となる。

Draft 22 は `LOCATION_FILTER` に明示的な filter type を持ち、`FETCH` の範囲もこのパラメーターで運ぶ。Joining FETCH は削除され、過去の範囲は `FILL_PARAMETERS` を付けた購読が開く fill fetch stream で取得する。`GOAWAY` からは Request ID が削除され、新しい要求を開始しない境界としてだけ扱う。購読更新には `REQUEST_UPDATE`、キャンセルには開いているストリーム方向への `STOP_SENDING` / reset を使う。仕様の [§3.3](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-3.3)、[§3.4](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-3.4)、[§9.20.9](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-9.20.9) を参照する。

Range Filter パラメーター（0x25〜0x29）は、購読と FETCH の publisher API で Object 選択に適用する。同じ SetID の filter は AND、異なる SetID は OR として評価し、Subgroup ID、Object ID、Publisher Priority、Object Property の範囲で Object を絞り込む。`MAX_FILTER_RANGES` は SETUP で広告・保存し、範囲数の上限を超える filter と構文上不正な filter は `INVALID_FILTER` で拒否する。Track Property Filter（0x29）は `SUBSCRIBE_TRACKS` の Track 選択に使う。

`SUBSCRIBE_TRACKS` は namespace prefix と parameter を保持し、peer の受理・拒否・prefix 更新・`PUBLISH_SKIPPED` の送受信を扱う。Publisher が送る PUBLISH も受信・受理・拒否でき、PUBLISH ごとの Object stream と Datagram、`PUBLISH_DONE`、`PUBLISH_STATE_NOTIFY`、`REQUEST_UPDATE` を購読と同じ drain 管理に載せる。`TRACK_STATUS` は購読状態を作らず、要求と応答（`LARGEST_OBJECT` と Track Properties）だけを通知する。

E2E 経路は Browser WebTransport ↔ aiomoqt relay ↔ Native raw QUIC である。Native WebTransport は未対応。Origin allowlist と拒否は [#104](https://github.com/OJII3/moq-mbt/issues/104) で扱う。
