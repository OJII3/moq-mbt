#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

task_tmp=$(mktemp -d)
relay_pid=
cleanup() {
  if [[ -n "$relay_pid" ]]; then
    kill "$relay_pid" 2>/dev/null || true
    wait "$relay_pid" 2>/dev/null || true
  fi
  rm -rf "$task_tmp"
}
trap cleanup EXIT

fail() {
  local name=$1
  shift
  echo "relay TLS check failed: $name" >&2
  local log
  for log in "$@"; do
    if [[ -n "$log" && -f "$log" ]]; then
      cat "$log" >&2 || true
    fi
  done
  exit 1
}

relay_bin=_build/native/debug/build/cmd/moq_relay/moq_relay.exe
setup_probe=_build/native/debug/build/cmd/setup_probe/setup_probe.exe
track_probe=_build/native/debug/build/cmd/track_probe/track_probe.exe
if [[ ${MOQ_SKIP_BUILD:-0} == 1 ]]; then
  for binary in "$relay_bin" "$setup_probe" "$track_probe"; do
    if [[ ! -f "$binary" ]]; then
      fail "missing prebuilt binary: $binary (unset MOQ_SKIP_BUILD or build it first)"
    fi
  done
elif ! moon build --target native src/cmd/moq_relay src/cmd/setup_probe src/cmd/track_probe \
  >"$task_tmp/build.log" 2>&1; then
  fail "build" "$task_tmp/build.log"
fi

wait_for_log() {
  local pattern=$1
  local file=$2
  local pid=$3
  local name=$4
  for ((attempt = 0; attempt < 1500; attempt++)); do
    if grep -Fq "$pattern" "$file" 2>/dev/null; then
      return 0
    fi
    if ! kill -0 "$pid" 2>/dev/null || ((attempt == 1499)); then
      fail "$name" "$file"
    fi
    sleep 0.01
  done
}

stop_relay() {
  if [[ -n "$relay_pid" ]]; then
    kill "$relay_pid" 2>/dev/null || true
    wait "$relay_pid" 2>/dev/null || true
    relay_pid=
  fi
}

fetch_body() {
  node -e '
    fetch(process.argv[1]).then(async (response) => {
      if (!response.ok) {
        process.stderr.write("HTTP " + response.status);
        process.exit(1);
      }
      process.stdout.write(await response.text());
    }).catch((error) => {
      process.stderr.write(String(error));
      process.exit(1);
    });
  ' "$1"
}

fetch_status() {
  node -e '
    fetch(process.argv[1], { method: process.argv[2] || "GET" }).then((response) => {
      process.stdout.write(String(response.status));
    }).catch((error) => {
      process.stderr.write(String(error));
      process.exit(1);
    });
  ' "$1" "${2:-GET}"
}

run_setup() {
  local name=$1
  shift
  local log="$task_tmp/$name.log"
  if ! timeout --signal=TERM --kill-after=5s 15s "$setup_probe" 127.0.0.1 "$port" /interop "$@" \
    >"$log" 2>&1; then
    fail "$name" "$log"
  fi
  if ! grep -Fq "Client SETUP acknowledged" "$log"; then
    fail "$name verification" "$log"
  fi
  echo "ok - $name"
}

run_setup_fail() {
  local name=$1
  local expected=$2
  shift 2
  local log="$task_tmp/$name.log"
  if timeout --signal=TERM --kill-after=5s 15s "$setup_probe" 127.0.0.1 "$port" /interop "$@" \
    >"$log" 2>&1; then
    fail "$name unexpectedly succeeded" "$log"
  fi
  if ! grep -Fq "$expected" "$log"; then
    fail "$name message" "$log"
  fi
  echo "ok - $name"
}

run_interop() {
  local name=$1
  shift
  local log="$task_tmp/$name.log"
  if ! timeout --signal=TERM --kill-after=5s 15s "$track_probe" --relay="moqt://127.0.0.1:$port/interop" \
    "$@" >"$log" 2>&1; then
    fail "$name" "$log"
  fi
  if ! grep -Fq "ok 1 - setup-only" "$log"; then
    fail "$name verification" "$log"
  fi
  echo "ok - $name"
}

run_expect_exit() {
  local name=$1
  local expected=$2
  local expected_text=$3
  shift 3
  local log="$task_tmp/$name.log"
  set +e
  timeout --signal=TERM --kill-after=5s 15s "$@" >"$log" 2>&1
  local status=$?
  set -e
  if ((status != expected)); then
    fail "$name exited $status (expected $expected)" "$log"
  fi
  if [[ -n "$expected_text" ]] && ! grep -Fq "$expected_text" "$log"; then
    fail "$name message" "$log"
  fi
  echo "ok - $name"
}

openssl ecparam -name prime256v1 -genkey -noout -out "$task_tmp/key.pem" \
  >"$task_tmp/openssl.log" 2>&1
openssl req -x509 -new -key "$task_tmp/key.pem" -sha256 -days 1 \
  -subj /CN=localhost -addext 'subjectAltName=DNS:localhost,IP:127.0.0.1' \
  -out "$task_tmp/cert.pem" >>"$task_tmp/openssl.log" 2>&1
expected_fingerprint=$(openssl x509 -in "$task_tmp/cert.pem" -outform DER \
  | sha256sum | cut -d' ' -f1)
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
  -keyout "$task_tmp/ca1.key" -out "$task_tmp/ca1.pem" -days 1 \
  -subj /CN=moq-test-ca1 \
  -addext 'basicConstraints=critical,CA:TRUE' \
  -addext 'keyUsage=critical,keyCertSign,cRLSign' \
  >>"$task_tmp/openssl.log" 2>&1
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
  -keyout "$task_tmp/ca2.key" -out "$task_tmp/ca2.pem" -days 1 \
  -subj /CN=moq-test-ca2 \
  -addext 'basicConstraints=critical,CA:TRUE' \
  -addext 'keyUsage=critical,keyCertSign,cRLSign' \
  >>"$task_tmp/openssl.log" 2>&1
openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
  -keyout "$task_tmp/server2.key" -out "$task_tmp/server2.csr" \
  -subj /CN=localhost >>"$task_tmp/openssl.log" 2>&1
printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\nbasicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\n' \
  >"$task_tmp/server2.ext"
openssl x509 -req -in "$task_tmp/server2.csr" -CA "$task_tmp/ca2.pem" \
  -CAkey "$task_tmp/ca2.key" -CAcreateserial -out "$task_tmp/server2.pem" \
  -days 1 -sha256 -extfile "$task_tmp/server2.ext" \
  >>"$task_tmp/openssl.log" 2>&1

"$relay_bin" --listen-tls-cert="$task_tmp/cert.pem" --listen-tls-key="$task_tmp/key.pem" \
  --bind=127.0.0.1 --port=0 --web-http-listen=127.0.0.1:0 \
  >"$task_tmp/files-relay.log" 2>&1 &
relay_pid=$!
wait_for_log "Listening on" "$task_tmp/files-relay.log" "$relay_pid" "files relay startup"
wait_for_log "Serving certificate" "$task_tmp/files-relay.log" "$relay_pid" "files HTTP startup"
port=$(grep -Fm1 "Listening on" "$task_tmp/files-relay.log" | sed 's/.*:\([0-9]*\)$/\1/')
http_port=$(grep -Fm1 "Serving certificate" "$task_tmp/files-relay.log" | sed 's|.*127.0.0.1:\([0-9]*\)/.*|\1|')
http_url="http://127.0.0.1:$http_port"

body=$(fetch_body "$http_url/certificate.sha256")
if [[ "$body" != "$expected_fingerprint" ]]; then
  fail "files fingerprint endpoint" "$task_tmp/files-relay.log"
fi
if [[ "$body" != "$(printf '%s' "$body" | tr '[:upper:]' '[:lower:]')" ]]; then
  fail "files fingerprint lowercase" "$task_tmp/files-relay.log"
fi
echo "ok - files certificate fingerprint endpoint"

status=$(fetch_status "$http_url/not-certificate")
[[ "$status" == "404" ]] || fail "HTTP 404" "$task_tmp/files-relay.log"
status=$(fetch_status "$http_url/certificate.sha256" "POST")
[[ "$status" == "405" ]] || fail "HTTP 405" "$task_tmp/files-relay.log"
echo "ok - HTTP status handling"

run_setup "files pinned setup" "--tls-fingerprint=$expected_fingerprint"
run_setup "files root setup" "--tls-root=$task_tmp/cert.pem"
run_setup "files multiple roots setup" "--tls-root=$task_tmp/cert.pem" "--tls-root=$task_tmp/cert.pem"
run_setup "files root plus system setup" "--tls-root=$task_tmp/cert.pem" "--tls-system-roots=true"
run_setup "files tls-disable-verify setup" "--tls-disable-verify"
run_setup_fail "wrong fingerprint" "does not match" "--tls-fingerprint=0000000000000000000000000000000000000000000000000000000000000000"
run_setup_fail "default system trust rejects self-signed" "QUIC failed while connecting"
run_expect_exit "fingerprint and root conflict exit 2" 2 "cannot be combined" \
  "$setup_probe" 127.0.0.1 "$port" /interop \
  "--tls-fingerprint=$expected_fingerprint" "--tls-root=$task_tmp/cert.pem"
run_expect_exit "system roots false without roots exit 2" 2 "requires at least one --tls-root" \
  "$setup_probe" 127.0.0.1 "$port" /interop "--tls-system-roots=false"
run_expect_exit "system roots true without roots exit 2" 2 "requires at least one --tls-root" \
  "$setup_probe" 127.0.0.1 "$port" /interop "--tls-system-roots=true"
run_expect_exit "empty tls root rejected exit 2" 2 "invalid TLS root certificate path" \
  "$setup_probe" 127.0.0.1 "$port" /interop "--tls-root="
run_expect_exit "invalid fingerprint length exit 2" 2 "32 bytes" \
  "$setup_probe" 127.0.0.1 "$port" /interop "--tls-fingerprint=00"
run_expect_exit "unknown setup option exit 2" 2 "unknown option" \
  "$setup_probe" 127.0.0.1 "$port" /interop "--bogus"
run_expect_exit "tls-disable-verify with root exit 2" 2 "cannot be combined" \
  "$setup_probe" 127.0.0.1 "$port" /interop "--tls-disable-verify" "--tls-root=$task_tmp/cert.pem"
run_expect_exit "insecure alias rejected exit 2" 2 "unknown option" \
  "$setup_probe" 127.0.0.1 "$port" /interop "--insecure"
run_interop "interop fingerprint" "--test=setup-only" "--tls-fingerprint=$expected_fingerprint"
if ! RELAY_URL="moqt://127.0.0.1:$port/interop" TLS_FINGERPRINT="$expected_fingerprint" \
  timeout --signal=TERM --kill-after=5s 15s "$track_probe" --test=setup-only \
  >"$task_tmp/interop-env.log" 2>&1; then
  fail "interop env fingerprint" "$task_tmp/interop-env.log"
fi
grep -Fq "ok 1 - setup-only" "$task_tmp/interop-env.log" \
  || fail "interop env fingerprint verification" "$task_tmp/interop-env.log"
echo "ok - interop env fingerprint"
run_expect_exit "interop env root+disable conflict exit 2" 2 "cannot be combined" \
  env RELAY_URL="moqt://127.0.0.1:$port/interop" TLS_ROOT="$task_tmp/cert.pem" TLS_DISABLE_VERIFY=1 \
  "$track_probe" --test=setup-only
run_expect_exit "interop env root+fingerprint conflict exit 2" 2 "cannot be combined" \
  env RELAY_URL="moqt://127.0.0.1:$port/interop" TLS_ROOT="$task_tmp/cert.pem" \
  TLS_FINGERPRINT="$expected_fingerprint" "$track_probe" --test=setup-only
run_expect_exit "interop env standalone system roots exit 2" 2 "requires at least one --tls-root" \
  env RELAY_URL="moqt://127.0.0.1:$port/interop" TLS_SYSTEM_ROOTS=true \
  "$track_probe" --test=setup-only
run_expect_exit "interop cli standalone system roots exit 2" 2 "requires at least one --tls-root" \
  "$track_probe" --relay="moqt://127.0.0.1:$port/interop" --test=setup-only --tls-system-roots=false
run_expect_exit "interop cli invalid fingerprint exit 2" 2 "32 bytes" \
  "$track_probe" --relay="moqt://127.0.0.1:$port/interop" --test=setup-only --tls-fingerprint=00
run_expect_exit "interop cli empty root exit 2" 2 "invalid TLS root certificate path" \
  "$track_probe" --relay="moqt://127.0.0.1:$port/interop" --test=setup-only --tls-root=
stop_relay

# Files flags CLI starts a normal listener and serves the same certificate hash.
"$relay_bin" --listen-tls-cert="$task_tmp/cert.pem" --listen-tls-key="$task_tmp/key.pem" \
  --bind=127.0.0.1 --port=0 --web-http-listen=127.0.0.1:0 \
  >"$task_tmp/files-flags-relay.log" 2>&1 &
relay_pid=$!
wait_for_log "Listening on" "$task_tmp/files-flags-relay.log" "$relay_pid" "files flags relay startup"
wait_for_log "Serving certificate" "$task_tmp/files-flags-relay.log" "$relay_pid" "files flags HTTP startup"
http_port=$(grep -Fm1 "Serving certificate" "$task_tmp/files-flags-relay.log" | sed 's|.*127.0.0.1:\([0-9]*\)/.*|\1|')
flags_fingerprint=$(fetch_body "http://127.0.0.1:$http_port/certificate.sha256")
if [[ "$flags_fingerprint" != "$expected_fingerprint" ]]; then
  fail "files flags fingerprint endpoint" "$task_tmp/files-flags-relay.log"
fi
echo "ok - files flags listener startup"
stop_relay

"$relay_bin" --listen-tls-generate=localhost,127.0.0.1 \
  --bind=127.0.0.1 --port=0 --web-http-listen=127.0.0.1:0 \
  >"$task_tmp/generate-relay.log" 2>&1 &
relay_pid=$!
wait_for_log "Listening on" "$task_tmp/generate-relay.log" "$relay_pid" "generate relay startup"
wait_for_log "Serving certificate" "$task_tmp/generate-relay.log" "$relay_pid" "generate HTTP startup"
port=$(grep -Fm1 "Listening on" "$task_tmp/generate-relay.log" | sed 's/.*:\([0-9]*\)$/\1/')
http_port=$(grep -Fm1 "Serving certificate" "$task_tmp/generate-relay.log" | sed 's|.*127.0.0.1:\([0-9]*\)/.*|\1|')
generated_fingerprint=$(fetch_body "http://127.0.0.1:$http_port/certificate.sha256")
if [[ ! "$generated_fingerprint" =~ ^[0-9a-f]{64}$ ]]; then
  fail "generated fingerprint format" "$task_tmp/generate-relay.log"
fi
echo "ok - generated certificate fingerprint endpoint"
run_setup "generated pinned setup" "--tls-fingerprint=$generated_fingerprint"
run_setup_fail "generated wrong pin" "does not match" \
  "--tls-fingerprint=0000000000000000000000000000000000000000000000000000000000000000"
stop_relay

# Roots(system=false) must exclude the OpenSSL default verify paths, while
# system=true includes them alongside custom roots.
"$relay_bin" --listen-tls-cert="$task_tmp/server2.pem" --listen-tls-key="$task_tmp/server2.key" \
  --bind=127.0.0.1 --port=0 >"$task_tmp/ca-relay.log" 2>&1 &
relay_pid=$!
wait_for_log "Listening on" "$task_tmp/ca-relay.log" "$relay_pid" "CA isolation relay startup"
port=$(grep -Fm1 "Listening on" "$task_tmp/ca-relay.log" | sed 's/.*:\([0-9]*\)$/\1/')
if env SSL_CERT_FILE="$task_tmp/ca2.pem" timeout --signal=TERM --kill-after=5s 15s \
  "$setup_probe" 127.0.0.1 "$port" /interop "--tls-root=$task_tmp/ca1.pem" \
  >"$task_tmp/roots-exclude-system.log" 2>&1; then
  fail "system=false accepted a certificate from SSL_CERT_FILE" "$task_tmp/roots-exclude-system.log"
fi
echo "ok - roots system=false excludes SSL_CERT_FILE trust"
if ! env SSL_CERT_FILE="$task_tmp/ca2.pem" timeout --signal=TERM --kill-after=5s 15s \
  "$setup_probe" 127.0.0.1 "$port" /interop "--tls-root=$task_tmp/ca1.pem" --tls-system-roots=true \
  >"$task_tmp/roots-include-system.log" 2>&1; then
  fail "system=true did not include SSL_CERT_FILE trust" "$task_tmp/roots-include-system.log"
fi
grep -Fq "Client SETUP acknowledged" "$task_tmp/roots-include-system.log" \
  || fail "roots system=true verification" "$task_tmp/roots-include-system.log"
echo "ok - roots system=true includes OpenSSL default roots"
if ! env SSL_CERT_FILE="$task_tmp/ca1.pem" timeout --signal=TERM --kill-after=5s 15s \
  "$setup_probe" 127.0.0.1 "$port" /interop "--tls-root=$task_tmp/ca2.pem" \
  >"$task_tmp/roots-custom-only.log" 2>&1; then
  fail "system=false did not accept the custom root" "$task_tmp/roots-custom-only.log"
fi
grep -Fq "Client SETUP acknowledged" "$task_tmp/roots-custom-only.log" \
  || fail "roots custom-only verification" "$task_tmp/roots-custom-only.log"
echo "ok - roots system=false trusts only custom roots"
stop_relay

run_expect_exit "relay missing TLS source exit 2" 2 "no TLS certificate source" \
  "$relay_bin" --bind=127.0.0.1 --port=0
run_expect_exit "relay cert without key exit 2" 2 "exactly one --listen-tls-cert and one --listen-tls-key" \
  "$relay_bin" --listen-tls-cert="$task_tmp/cert.pem" --bind=127.0.0.1 --port=0
run_expect_exit "relay empty cert path exit 2" 2 "requires a non-empty path" \
  "$relay_bin" --listen-tls-cert= --listen-tls-key="$task_tmp/key.pem" --bind=127.0.0.1 --port=0
run_expect_exit "relay empty key path exit 2" 2 "requires a non-empty path" \
  "$relay_bin" --listen-tls-cert="$task_tmp/cert.pem" --listen-tls-key= --bind=127.0.0.1 --port=0
run_expect_exit "relay generate plus files exit 2" 2 "cannot be combined" \
  "$relay_bin" --listen-tls-cert="$task_tmp/cert.pem" --listen-tls-key="$task_tmp/key.pem" \
  --listen-tls-generate=localhost --bind=127.0.0.1 --port=0
run_expect_exit "relay positional CERT KEY exit 2" 2 "positional CERT KEY is not supported" \
  "$relay_bin" "$task_tmp/cert.pem" "$task_tmp/key.pem" --bind=127.0.0.1 --port=0
run_expect_exit "relay positional plus flags exit 2" 2 "positional CERT KEY is not supported" \
  "$relay_bin" "$task_tmp/cert.pem" "$task_tmp/key.pem" --listen-tls-generate=localhost
run_expect_exit "relay invalid generate host exit 2" 2 "invalid TLS host name" \
  "$relay_bin" --listen-tls-generate="bad host" --bind=127.0.0.1 --port=0
run_expect_exit "relay invalid http listen exit 2" 2 "invalid --web-http-listen" \
  "$relay_bin" --listen-tls-generate=localhost --web-http-listen=bad --bind=127.0.0.1 --port=0
echo "ok - relay TLS source validation and exit codes"

echo "Native relay TLS checks passed"
