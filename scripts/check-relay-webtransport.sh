#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

task_tmp=$(mktemp -d)
relay_pid=
raw_pid=
webtransport_pid=
cleanup() {
  local pid
  for pid in "$raw_pid" "$webtransport_pid" "$relay_pid"; do
    if [[ -n "$pid" ]]; then
      kill "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
    fi
  done
  rm -rf "$task_tmp"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

fail() {
  local name=$1
  shift
  echo "native relay WebTransport check failed: $name" >&2
  local log
  for log in "$@"; do
    if [[ -n "$log" && -f "$log" ]]; then
      echo "--- $log ---" >&2
      cat "$log" >&2 || true
    fi
  done
  if [[ -f "$task_tmp/relay.log" ]]; then
    echo "--- relay log ---" >&2
    cat "$task_tmp/relay.log" >&2 || true
  fi
  exit 1
}

if [[ -z "${PLAYWRIGHT_CORE_PATH:-}" ]]; then
  echo "PLAYWRIGHT_CORE_PATH must point at the Playwright core package; run inside nix develop" >&2
  exit 1
fi

relay_bin=_build/native/debug/build/cmd/relay_server/relay_server.exe
setup_probe=_build/native/debug/build/cmd/setup_probe/setup_probe.exe
track_probe=_build/native/debug/build/cmd/track_probe/track_probe.exe
browser_bundle=_build/js/release/build/cmd/web_interop_probe/web_interop_probe.js
if [[ ${MOQ_SKIP_BUILD:-0} == 1 ]]; then
  for required in "$relay_bin" "$setup_probe" "$track_probe" "$browser_bundle"; do
    if [[ ! -f "$required" ]]; then
      fail "missing prebuilt file: $required (unset MOQ_SKIP_BUILD or build it first)"
    fi
  done
else
  if ! moon build --target native \
    src/cmd/relay_server src/cmd/setup_probe src/cmd/track_probe \
    >"$task_tmp/build-native.log" 2>&1; then
    fail "native build" "$task_tmp/build-native.log"
  fi
  if ! moon build --release --target js src/cmd/web_interop_probe \
    >"$task_tmp/build-js.log" 2>&1; then
    fail "browser probe build" "$task_tmp/build-js.log"
  fi
fi

scenario_timeout=${MOQ_RELAY_SCENARIO_TIMEOUT:-60s}
browser_timeout=${MOQ_RELAY_BROWSER_TIMEOUT:-180s}

if ! openssl ecparam -name prime256v1 -genkey -noout -out "$task_tmp/key.pem" \
  >"$task_tmp/cert.log" 2>&1; then
  fail "certificate key generation" "$task_tmp/cert.log"
fi
if ! openssl req -x509 -new -key "$task_tmp/key.pem" -sha256 -days 1 \
  -subj /CN=localhost -addext 'subjectAltName=DNS:localhost,IP:127.0.0.1' \
  -out "$task_tmp/cert.pem" >>"$task_tmp/cert.log" 2>&1; then
  fail "certificate generation" "$task_tmp/cert.log"
fi
if ! fingerprint=$(openssl x509 -in "$task_tmp/cert.pem" -outform DER \
  | openssl dgst -sha256 -binary | openssl base64 -A); then
  fail "certificate fingerprint" "$task_tmp/cert.log"
fi

"$relay_bin" --listen-tls-cert="$task_tmp/cert.pem" --listen-tls-key="$task_tmp/key.pem" \
  --bind=127.0.0.1 --port=0 >"$task_tmp/relay.log" 2>&1 &
relay_pid=$!

port=
for ((attempt = 0; attempt < 1000; attempt++)); do
  if grep -Fq 'Listening on' "$task_tmp/relay.log"; then
    listening_line=$(grep -Fm1 'Listening on' "$task_tmp/relay.log" || true)
    parsed_port=${listening_line##*:}
    if [[ "$parsed_port" =~ ^[0-9]+$ ]] && ((parsed_port > 0)); then
      port=$parsed_port
      break
    fi
  fi
  if ! kill -0 "$relay_pid" 2>/dev/null || ((attempt == 999)); then
    fail "relay startup" "$task_tmp/relay.log"
  fi
  sleep 0.01
done
if [[ -z "$port" ]]; then
  fail "relay startup port" "$task_tmp/relay.log"
fi
echo "Native relay listening on 127.0.0.1:$port"

timeout --signal=TERM --kill-after=5s "$scenario_timeout" \
  "$setup_probe" 127.0.0.1 "$port" /interop --tls-disable-verify \
  >"$task_tmp/raw.log" 2>&1 &
raw_pid=$!
timeout --signal=TERM --kill-after=5s "$browser_timeout" \
  node scripts/lib/interop-webtransport.cjs \
  "https://127.0.0.1:$port/" "$fingerprint" \
  >"$task_tmp/webtransport.log" 2>&1 &
webtransport_pid=$!

status=0
if wait "$raw_pid"; then
  :
else
  status=1
fi
raw_pid=
if wait "$webtransport_pid"; then
  :
else
  status=1
fi
webtransport_pid=
if ((status != 0)); then
  fail "raw QUIC and browser WebTransport concurrency" \
    "$task_tmp/raw.log" "$task_tmp/webtransport.log"
fi
cat "$task_tmp/raw.log" "$task_tmp/webtransport.log"
echo "ok - raw QUIC setup_probe and browser WebTransport setup ran concurrently"

for test_case in setup-only moq-test-datagram; do
  wt_log="$task_tmp/track-probe-wt-$test_case.log"
  if ! RELAY_URL="https://127.0.0.1:$port/" TLS_DISABLE_VERIFY=1 \
    timeout --signal=TERM --kill-after=5s "$scenario_timeout" \
    "$track_probe" --test "$test_case" >"$wt_log" 2>&1; then
    fail "native relay track_probe WebTransport $test_case" "$wt_log"
  fi
  if ! grep -Fxq "ok 1 - $test_case" "$wt_log" ||
    ! grep -Fxq '      transport: "webtransport-h3"' "$wt_log" ||
    ! grep -Fxq '      alpn: "h3"' "$wt_log" ||
    ! grep -Fxq '      webtransport_protocol: "moqt-22"' "$wt_log"; then
    fail "native relay track_probe WebTransport metadata $test_case" "$wt_log"
  fi
  cat "$wt_log"
done
echo "ok - native relay track_probe WebTransport scenarios"

run_browser_case() {
  local label=$1
  local log_name=$2
  local mode=$3
  shift 3
  local log="$task_tmp/$log_name.log"
  if ! timeout --signal=TERM --kill-after=5s "$browser_timeout" \
    env "$@" node scripts/lib/interop-browser-e2e.cjs \
    "$mode" "https://127.0.0.1:$port/" "$fingerprint" "$port" \
    "$browser_bundle" >"$log" 2>&1; then
    fail "$label" "$log"
  fi
  cat "$log"
  echo "ok - $label"
}

run_browser_case "native relay browser WebTransport subscribe E2E" \
  "browser-subscribe" subscribe \
  MOQ_INTEROP_BROWSER_GROUPS=1 \
  MOQ_INTEROP_BROWSER_OBJECTS=1 \
  MOQ_INTEROP_BROWSER_OBJECT_BYTES=2097152 \
  MOQ_INTEROP_BROWSER_DATAGRAMS=1
run_browser_case "native relay browser WebTransport publish E2E" \
  "browser-publish" publish \
  MOQ_INTEROP_BROWSER_GROUPS=1 \
  MOQ_INTEROP_BROWSER_OBJECTS=1 \
  MOQ_INTEROP_BROWSER_OBJECT_BYTES=2097152 \
  MOQ_INTEROP_BROWSER_WAIT_FOR_FORWARD=0

echo "Native relay WebTransport checks passed"
