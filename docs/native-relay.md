# ネイティブリレーサーバー

`src/cmd/relay_server` は Draft 22 リレーサーバーであり、raw QUIC と WebTransport (HTTP/3) のクライアントを同じ UDP port で受け付ける。レイヤー構成と設計判断は [architecture notes](architecture.md)、`SessionDriver` / `SessionTransport` 契約は `src/driver`（と各型の field コメント）を参照する。CLI フラグの一覧は `--help` と `src/cmd/relay_server/main.mbt` を参照する。

## 起動と TLS 証明書

- 既定は `--bind=0.0.0.0`、`--port=4443`。待受開始時に実際の待受アドレスを含む `Listening on HOST:PORT` を stdout に出力する。
- TLS の供給元は次のいずれか 1 つで、指定なし・複数指定・ペア不足は起動せず usage を stderr に出して exit code 2 で終わる。位置引数も拒否して usage と exit code 2 になる。
- `--listen-tls-cert=PATH` と `--listen-tls-key=PATH`: PEM 証明書鎖と秘密鍵。それぞれちょうど 1 回指定し、空パス・不足・重複は CLI 検証で exit code 2 になる。起動時に 1 回だけ読み、同じバイトを 0600 の一時 PEM に書いて MsQuic に渡す。`/certificate.sha256` の値も同じバイトから計算する。
- `--listen-tls-generate=HOST[,HOST...]`: 起動時に ECDSA P-256 自己署名証明書を生成する。指定したホストは DNS 名または IPv4/IPv6 リテラルとして検証し、SAN に入れる。フラグの繰り返しとカンマ区切りは 1 つの SAN 一覧に結合する。CN は `protocol.native_probe_product_name`。有効期間は `notBefore = 起動時刻 - 1 日`、`notAfter = notBefore + 14 日`（WebTransport の 14 日上限と時刻ずれを吸収する値）。生成した証明書と PKCS#8 秘密鍵は権限 `0600` の一時 PEM に書き、MsQuic に渡した直後に削除する。証明書のホットリロードは行わない。

## 証明書フィンガープリントの HTTP エンドポイント

`--web-http-listen=HOST:PORT`（IPv6 は `[::1]:PORT`）を指定すると平文 HTTP/1.1 listener を起動し、実際の待受アドレスを `Serving certificate SHA-256 at http://HOST:PORT/certificate.sha256` として stdout に出力する。`GET /certificate.sha256` はサービス中の葉証明書 DER の SHA-256 を小文字 hex 64 文字で返す（改行なし、`Content-Type: text/plain; charset=utf-8`）。値は TLS 供給元が Files でも Generate でも、実際に MsQuic に渡した証明書から計算し、`Server::certificate_sha256` / `RelayServer::certificate_sha256` でも同じ 32 bytes を取得できる。クエリ文字列は無視し、存在しないパスは 404、非 `GET` は 405（`Allow: GET`）、不正なリクエスト行は 400、8192 bytes を超えるヘッダは 431 を返して接続を閉じる。レスポンスは常に `Connection: close`。

この値は probe の `--tls-fingerprint=`、interop client の `TLS_FINGERPRINT`、またはブラウザ WebTransport の `serverCertificateHashes` に渡す（取得例は [README](../README.md#native-relay-server)）。クライアント側の信頼設定と CLI の排他規則は [README](../README.md#native-probes) を正本とする。

## セキュリティ上の制限

- WebTransport の Origin allowlist と拒否は未実装で、受信した `Origin` を検証せずに受理する（[#104](https://github.com/OJII3/moq-mbt/issues/104)）。
