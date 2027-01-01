#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

task_tmp=$(mktemp -d)
relay_pid=
background_pids=()
cleanup() {
  local pid
  for pid in ${background_pids[@]+"${background_pids[@]}"}; do
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  done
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
  echo "relay check failed: $name" >&2
  local log
  for log in "$@"; do
    if [[ -n "$log" && -f "$log" ]]; then
      cat "$log" >&2 || true
    fi
  done
  if [[ -f "$task_tmp/relay.log" ]]; then
    cat "$task_tmp/relay.log" >&2 || true
  fi
  exit 1
}

relay_bin=_build/native/debug/build/cmd/relay_server/relay_server.exe
setup_probe=_build/native/debug/build/cmd/setup_probe/setup_probe.exe
track_probe=_build/native/debug/build/cmd/track_probe/track_probe.exe
if [[ ${MOQ_SKIP_BUILD:-0} == 1 ]]; then
  for binary in "$relay_bin" "$setup_probe" "$track_probe"; do
    if [[ ! -f "$binary" ]]; then
      fail "missing prebuilt binary: $binary (unset MOQ_SKIP_BUILD or build it first)"
    fi
  done
elif ! moon build --target native src/cmd/relay_server src/cmd/setup_probe src/cmd/track_probe \
  >"$task_tmp/build.log" 2>&1; then
  fail "build" "$task_tmp/build.log"
fi

openssl ecparam -name prime256v1 -genkey -noout -out "$task_tmp/key.pem" \
  >"$task_tmp/openssl.log" 2>&1
openssl req -x509 -new -key "$task_tmp/key.pem" -sha256 -days 1 \
  -subj /CN=localhost -addext 'subjectAltName=DNS:localhost,IP:127.0.0.1' \
  -out "$task_tmp/cert.pem" >>"$task_tmp/openssl.log" 2>&1

port_arg=${MOQ_RELAY_PORT:-0}
port=
scenario_timeout=${MOQ_RELAY_SCENARIO_TIMEOUT:-60s}
"$relay_bin" --listen-tls-cert="$task_tmp/cert.pem" --listen-tls-key="$task_tmp/key.pem" \
  --bind=127.0.0.1 --port="$port_arg" >"$task_tmp/relay.log" 2>&1 &
relay_pid=$!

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

run_probe() {
  local name=$1
  shift
  local log="$task_tmp/$name.log"
  if ! timeout --signal=TERM --kill-after=5s "$scenario_timeout" "$@" \
    >"$log" 2>&1; then
    fail "$name" "$log"
  fi
  echo "ok - $name"
}

run_retry_probe() {
  local name=$1
  local timeout_seconds=$2
  local probe_timeout=$3
  shift 3
  local log="$task_tmp/$name.log"
  local deadline=$((SECONDS + timeout_seconds))
  while true; do
    if timeout --signal=TERM --kill-after=5s "$probe_timeout" "$@" \
      >"$log" 2>&1; then
      echo "ok - $name"
      return 0
    fi
    if ! kill -0 "$relay_pid" 2>/dev/null; then
      fail "$name" "$log"
    fi
    if ((SECONDS >= deadline)); then
      fail "$name" "$log"
    fi
    sleep 0.1
  done
}

run_probe "setup" "$setup_probe" 127.0.0.1 "$port" /interop --tls-disable-verify

run_publish_subscribe() {
  local name=$1
  local groups=$2
  local objects=$3
  shift 3
  local fifo="$task_tmp/$name.stdin"
  mkfifo "$fifo"
  exec 3<>"$fifo"
  local pub_log="$task_tmp/$name-publisher.log"
  local sub_log="$task_tmp/$name-subscriber.log"
  timeout --signal=TERM --kill-after=5s "$scenario_timeout" \
    "$track_probe" publish 127.0.0.1 "$port" /interop interop \
    "$name" "$groups" "$objects" "$@" --wait-for-start \
    <&3 >"$pub_log" 2>&1 &
  local pub_pid=$!
  background_pids+=("$pub_pid")
  wait_for_log 'PUBLISH request accepted' "$pub_log" "$pub_pid" \
    "$name publisher did not start"
  timeout --signal=TERM --kill-after=5s "$scenario_timeout" \
    "$track_probe" subscribe 127.0.0.1 "$port" /interop interop \
    "$name" "$groups" "$objects" "$@" >"$sub_log" 2>&1 &
  local sub_pid=$!
  background_pids+=("$sub_pid")
  wait_for_log 'SUBSCRIBE_OK received' "$sub_log" "$sub_pid" \
    "$name subscriber did not subscribe"
  printf '\n' >&3
  exec 3>&-
  if ! wait "$sub_pid"; then
    fail "$name subscriber" "$pub_log" "$sub_log"
  fi
  if ! wait "$pub_pid"; then
    fail "$name publisher" "$pub_log" "$sub_log"
  fi
  if ! grep -Fq 'PUBLISH_DONE' "$sub_log"; then
    fail "$name verification" "$pub_log" "$sub_log"
  fi
  echo "ok - $name"
}

run_publish_subscribe "basic" 2 2 --tls-disable-verify
run_publish_subscribe "datagrams" 2 2 --datagrams --tls-disable-verify
datagram_sub_log="$task_tmp/datagrams-subscriber.log"
for pattern in \
  'Received Object Datagram (normal payload)' \
  'Received Object Datagram (last object in Group)' \
  'Received Object Datagram (EndOfGroup status)' \
  'Received Object Datagram (EndOfTrack status)'; do
  if ! grep -Fq "$pattern" "$datagram_sub_log"; then
    fail "datagrams verification" "$datagram_sub_log"
  fi
done
run_publish_subscribe "large-object" 1 1 --object-bytes=2097152 --tls-disable-verify

run_fanout() {
  local name=$1
  local groups=$2
  local objects=$3
  local subscribers=$4
  local fifo="$task_tmp/$name.stdin"
  mkfifo "$fifo"
  exec 3<>"$fifo"
  local pub_log="$task_tmp/$name-publisher.log"
  timeout --signal=TERM --kill-after=5s "$scenario_timeout" \
    "$track_probe" publish 127.0.0.1 "$port" /interop interop \
    "$name" "$groups" "$objects" --tls-disable-verify --wait-for-start \
    <&3 >"$pub_log" 2>&1 &
  local pub_pid=$!
  background_pids+=("$pub_pid")
  wait_for_log 'PUBLISH request accepted' "$pub_log" "$pub_pid" \
    "$name publisher did not start"
  local sub_pids=()
  local index
  for ((index = 1; index <= subscribers; index++)); do
    timeout --signal=TERM --kill-after=5s "$scenario_timeout" \
      "$track_probe" subscribe 127.0.0.1 "$port" /interop interop \
      "$name" "$groups" "$objects" --tls-disable-verify \
      >"$task_tmp/$name-subscriber-$index.log" 2>&1 &
    local sub_pid=$!
    background_pids+=("$sub_pid")
    sub_pids+=("$sub_pid")
  done
  for ((index = 1; index <= subscribers; index++)); do
    wait_for_log 'SUBSCRIBE_OK received' \
      "$task_tmp/$name-subscriber-$index.log" \
      "${sub_pids[$((index - 1))]}" "$name subscriber $index did not subscribe"
  done
  printf '\n' >&3
  exec 3>&-
  local status=0
  for pid in "${sub_pids[@]}"; do
    if ! wait "$pid"; then
      status=1
    fi
  done
  if ! wait "$pub_pid"; then
    status=1
  fi
  if ((status != 0)); then
    local logs=("$pub_log")
    for ((index = 1; index <= subscribers; index++)); do
      logs+=("$task_tmp/$name-subscriber-$index.log")
    done
    fail "$name fan-out" "${logs[@]}"
  fi
  echo "ok - $name fan-out"
}

run_fanout "fanout" 2 2 2

run_fetch_live() {
  local track="fetch-track"
  local pub_log="$task_tmp/fetch-publisher.log"
  timeout --signal=TERM --kill-after=5s "$scenario_timeout" \
    "$track_probe" publish 127.0.0.1 "$port" /interop interop \
    "$track" 2 2 --tls-disable-verify --no-wait-forward --wait-for-fetch --fetch-after-groups=1 \
    >"$pub_log" 2>&1 &
  local pub_pid=$!
  background_pids+=("$pub_pid")
  wait_for_log 'Waiting for relay FETCH before sending the remaining groups' \
    "$pub_log" "$pub_pid" "fetch publisher did not cache group 0"
  run_retry_probe "fetch" 10 10s "$track_probe" fetch 127.0.0.1 "$port" \
    /interop interop "$track" 0 0 0 2 2 --tls-disable-verify
  kill "$pub_pid" 2>/dev/null || true
  wait "$pub_pid" 2>/dev/null || true
}

run_fetch_live

run_late_join() {
  local track="late-join-track"
  local pub_log="$task_tmp/late-join-publisher.log"
  timeout --signal=TERM --kill-after=5s "$scenario_timeout" \
    "$track_probe" publish 127.0.0.1 "$port" /interop interop \
    "$track" 2 2 --tls-disable-verify --no-wait-forward --wait-for-fetch --fetch-after-groups=1 \
    >"$pub_log" 2>&1 &
  local pub_pid=$!
  background_pids+=("$pub_pid")
  wait_for_log 'Waiting for relay FETCH before sending the remaining groups' \
    "$pub_log" "$pub_pid" "late-join publisher did not cache group 0"
  run_retry_probe "late-join" 25 20s "$track_probe" late-join 127.0.0.1 "$port" \
    /interop interop "$track" --tls-disable-verify
  if ! wait "$pub_pid"; then
    fail "late-join publisher" "$pub_log"
  fi
}

run_late_join

run_namespace_probe() {
  local log="$task_tmp/namespace.log"
  if ! timeout --signal=TERM --kill-after=5s "$scenario_timeout" \
    "$track_probe" namespace 127.0.0.1 "$port" /interop --tls-disable-verify \
    >"$log" 2>&1; then
    fail "namespace probe" "$log"
  fi
  if ! grep -Fq 'Verified Namespace discovery, withdrawal, and subscription cancellation' \
    "$log"; then
    fail "namespace verification" "$log"
  fi
  echo "ok - namespace"
}

run_namespace_probe

run_interop_scenario() {
  local name=$1
  local log="$task_tmp/interop-$name.log"
  if ! timeout --signal=TERM --kill-after=5s "$scenario_timeout" \
    "$track_probe" --relay="moqt://127.0.0.1:$port/interop" \
    --test="$name" --tls-disable-verify >"$log" 2>&1; then
    fail "interop $name" "$log"
  fi
  if ! grep -Fq "ok 1 - $name" "$log"; then
    fail "interop $name verification" "$log"
  fi
  echo "ok - interop $name"
}

run_interop_scenario "subscribe-error"
run_interop_scenario "rendezvous-timeout"
run_interop_scenario "subscribe-namespace-lifecycle"
run_interop_scenario "publish-namespace-multi-publisher-retention"
run_interop_scenario "namespace-discovery"

echo "Native relay server checks passed"
