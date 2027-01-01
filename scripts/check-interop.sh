#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
source scripts/lib/interop-relay.sh
implementation_version=$(sed -n 's/^pub let implementation_version : String = "\([^"]*\)"$/\1/p' src/protocol/version.mbt | head -n 1)
if [[ -z "$implementation_version" ]]; then
  echo "could not read implementation_version from src/protocol/version.mbt" >&2
  exit 1
fi
task_tmp=$(mktemp -d)
publisher_pid=
subscriber_pid=
extra_pids=()
cleanup() {
  for pid in ${extra_pids[@]+"${extra_pids[@]}"}; do
    if [[ -n "$pid" ]]; then
      kill "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
    fi
  done
  if [[ -n "$subscriber_pid" ]]; then
    kill "$subscriber_pid" 2>/dev/null || true
    wait "$subscriber_pid" 2>/dev/null || true
  fi
  if [[ -n "$publisher_pid" ]]; then
    kill "$publisher_pid" 2>/dev/null || true
    wait "$publisher_pid" 2>/dev/null || true
  fi
  interop_relay_stop
  rm -rf "$task_tmp"
}
trap cleanup EXIT

setup_probe=_build/native/debug/build/cmd/setup_probe/setup_probe.exe
runner_client=_build/native/debug/build/cmd/track_probe/track_probe.exe
if [[ ${MOQ_SKIP_BUILD:-0} == 1 ]]; then
  for required in "$setup_probe" "$runner_client"; do
    if [[ ! -f "$required" ]]; then
      echo "missing prebuilt binary: $required (unset MOQ_SKIP_BUILD or build it first)" >&2
      exit 1
    fi
  done
else
  moon build --target native src/cmd/setup_probe src/cmd/track_probe
fi
scenario_timeout=${MOQ_INTEROP_SCENARIO_TIMEOUT:-90}s
openssl ecparam -name prime256v1 -genkey -noout -out "$task_tmp/key.pem" \
  >"$task_tmp/cert.log" 2>&1
openssl req -x509 -new -key "$task_tmp/key.pem" -sha256 -days 1 \
  -subj /CN=localhost -addext 'subjectAltName=DNS:localhost,IP:127.0.0.1' \
  -out "$task_tmp/cert.pem" >>"$task_tmp/cert.log" 2>&1

port=${MOQ_INTEROP_PORT:-4443}
interop_relay_start "$task_tmp/cert.pem" "$task_tmp/key.pem" "$port" \
  "$task_tmp/relay.log"

echo "Checking Draft 22 interoperability with the pinned aiomoqt relay"

if "$setup_probe" \
  127.0.0.1 "$port" /interop >"$task_tmp/verify.log" 2>&1; then
  echo "the relay unexpectedly trusted the self-signed certificate" >&2
  exit 1
fi

if ! "$setup_probe" \
  127.0.0.1 "$port" /interop --tls-disable-verify >"$task_tmp/probe.log" 2>&1; then
  cat "$task_tmp/probe.log" >&2
  cat "$task_tmp/relay.log" >&2
  exit 1
fi
cat "$task_tmp/probe.log"

wait_for_log() {
  local pattern=$1
  local file=$2
  local pid=$3
  local message=$4
  for ((attempt = 0; attempt < 1500; attempt++)); do
    if grep -Fq "$pattern" "$file"; then
      return 0
    fi
    if ! kill -0 "$pid" 2>/dev/null || ((attempt == 1499)); then
      cat "$file" >&2 || true
      cat "$task_tmp/relay.log" >&2 || true
      echo "$message" >&2
      return 1
    fi
    sleep 0.01
  done
}

run_scaled_publish_subscribe() {
  local name=$1
  local groups=$2
  local objects=$3
  shift 3
  local publish_flags=("$@")
  local subscribe_flags=()
  local flag
  for flag in "$@"; do
    case "$flag" in
      --hold-open|--wait-for-start|--wait-for-fetch) ;;
      *) subscribe_flags+=("$flag") ;;
    esac
  done
  local publisher_log="$task_tmp/$name-publisher.log"
  local subscriber_log="$task_tmp/$name-subscriber.log"
  local fifo="$task_tmp/$name.stdin"
  mkfifo "$fifo"
  exec 3<>"$fifo"
  timeout --signal=TERM --kill-after=5s "$scenario_timeout" \
    "$runner_client" publish 127.0.0.1 "$port" /interop interop \
    "$name" "$groups" "$objects" "${publish_flags[@]}" --wait-for-start \
    <&3 >"$publisher_log" 2>&1 &
  publisher_pid=$!
  wait_for_log 'PUBLISH request accepted' "$publisher_log" "$publisher_pid" \
    "$name publisher did not register the track"
  timeout --signal=TERM --kill-after=5s "$scenario_timeout" \
    "$runner_client" subscribe 127.0.0.1 "$port" /interop interop \
    "$name" "$groups" "$objects" "${subscribe_flags[@]}" \
    >"$subscriber_log" 2>&1 &
  subscriber_pid=$!
  wait_for_log 'SUBSCRIBE_OK received' "$subscriber_log" "$subscriber_pid" \
    "$name subscriber did not subscribe"
  printf '\n' >&3
  exec 3>&-
  if ! wait "$subscriber_pid"; then
    subscriber_pid=
    cat "$publisher_log" "$subscriber_log" >&2
    cat "$task_tmp/relay.log" >&2
    echo "$name subscriber failed" >&2
    exit 1
  fi
  subscriber_pid=
  if ! wait "$publisher_pid"; then
    publisher_pid=
    cat "$publisher_log" >&2
    cat "$task_tmp/relay.log" >&2
    echo "$name publisher failed" >&2
    exit 1
  fi
  publisher_pid=
  grep -F 'Verified' "$subscriber_log" | tail -n 1
}

run_publish_fanout() {
  local name=$1
  local groups=$2
  local objects=$3
  local subscribers=$4
  local fifo="$task_tmp/$name.stdin"
  local publisher_log="$task_tmp/$name-publisher.log"
  mkfifo "$fifo"
  exec 3<>"$fifo"
  timeout --signal=TERM --kill-after=5s "$scenario_timeout" \
    "$runner_client" publish 127.0.0.1 "$port" /interop interop \
    "$name" "$groups" "$objects" --tls-disable-verify --wait-for-start \
    <&3 >"$publisher_log" 2>&1 &
  publisher_pid=$!
  wait_for_log 'PUBLISH request accepted' "$publisher_log" "$publisher_pid" \
    "$name publisher did not register the track"
  local sub_pids=()
  local index
  for ((index = 1; index <= subscribers; index++)); do
    timeout --signal=TERM --kill-after=5s "$scenario_timeout" \
      "$runner_client" subscribe 127.0.0.1 "$port" /interop interop \
      "$name" "$groups" "$objects" --tls-disable-verify \
      >"$task_tmp/$name-subscriber-$index.log" 2>&1 &
    sub_pids+=("$!")
    extra_pids+=("$!")
  done
  for ((index = 0; index < subscribers; index++)); do
    wait_for_log 'SUBSCRIBE_OK received' \
      "$task_tmp/$name-subscriber-$((index + 1)).log" "${sub_pids[$index]}" \
      "$name subscriber $((index + 1)) did not subscribe"
  done
  printf '\n' >&3
  exec 3>&-
  local status=0
  for pid in "${sub_pids[@]}"; do
    if ! wait "$pid"; then
      status=1
    fi
  done
  if ! wait "$publisher_pid"; then
    status=1
  fi
  publisher_pid=
  extra_pids=()
  if ((status != 0)); then
    cat "$publisher_log" >&2
    for ((index = 1; index <= subscribers; index++)); do
      cat "$task_tmp/$name-subscriber-$index.log" >&2
    done
    cat "$task_tmp/relay.log" >&2
    echo "$name fan-out failed" >&2
    exit 1
  fi
  for ((index = 1; index <= subscribers; index++)); do
    grep -F 'Verified' "$task_tmp/$name-subscriber-$index.log" | tail -n 1
  done
}

run_scaled_publish_subscribe multi-object 3 2 --tls-disable-verify
run_scaled_publish_subscribe large-object 1 1 --object-bytes=2097152 --tls-disable-verify
run_publish_fanout fanout 3 2 3
run_scaled_publish_subscribe bulk-objects 32 8 --tls-disable-verify

runner_tests=(
  setup-only
  announce-only
  publish-namespace-done
  subscribe-namespace-lifecycle
  publish-namespace-multi-publisher-retention
  subscribe-error
  rendezvous-timeout
  announce-subscribe
  subscribe-before-announce
  data-subgroup-basic
  publish-track-only
  publish-track-subscribe
  moq-test-subgroup-per-group-eog
  moq-test-subgroup-per-group-no-eog
  moq-test-subgroup-per-group-nonzero-start
  moq-test-subgroup-per-object
  moq-test-subgroup-per-object-sparse-ids
  moq-test-two-subgroups-eog
  moq-test-two-subgroups-no-eog
  moq-test-datagram
  moq-test-datagram-nonzero-start
  moq-test-datagram-sparse-ids
  moq-test-datagram-eog
  moq-test-extensions
  moq-test-extensions-integer-only
  moq-test-extensions-variable-only
  moq-test-object-fragmentation
  moq-test-object-large-id
  moq-test-increments
  moq-test-forward-zero
  publish-namespace-done-track
  subscribe-cancel-live
  fetch
  fetch-descending
  fetch-error-recovery
  join
  namespace-discovery
)
for test_case in "${runner_tests[@]}"; do
  runner_log="$task_tmp/runner-$test_case.log"
  runner_err="$task_tmp/runner-$test_case.err"
  if ! RELAY_URL="moqt://127.0.0.1:$port/interop" TLS_DISABLE_VERIFY=1 \
    timeout --signal=TERM --kill-after=5s "$scenario_timeout" \
    "$runner_client" --test "$test_case" >"$runner_log" 2>"$runner_err"; then
    cat "$runner_log" "$runner_err" >&2
    cat "$task_tmp/relay.log" >&2
    echo "moq-interop-runner client test failed: $test_case" >&2
    exit 1
  fi
  if [[ "$(head -n 1 "$runner_log")" != "TAP version 14" ]] ||
    ! grep -Fxq "ok 1 - $test_case" "$runner_log" ||
    ! grep -Eq '^  duration_ms: [0-9]+$' "$runner_log" ||
    ! grep -Fxq "  implementation_version: \"$implementation_version\"" "$runner_log" ||
    ! grep -Fxq '      moqt_version: "moqt-22"' "$runner_log" ||
    ! grep -Fxq '      transport: "quic"' "$runner_log" ||
    ! grep -Fxq '      alpn: "moqt-22"' "$runner_log"; then
    cat "$runner_log" "$runner_err" >&2
    cat "$task_tmp/relay.log" >&2
    echo "moq-interop-runner TAP metadata check failed: $test_case" >&2
    exit 1
  fi
  runner_revision=
  case "$test_case" in
    subscribe-namespace-lifecycle | publish-namespace-multi-publisher-retention)
      runner_revision=1
      ;;
    data-subgroup-basic)
      runner_revision=2
      ;;
  esac
  if [[ -n "$runner_revision" ]] &&
    ! grep -Fxq "  test_spec_revision: $runner_revision" "$runner_log"; then
    cat "$runner_log" "$runner_err" >&2
    cat "$task_tmp/relay.log" >&2
    echo "moq-interop-runner TAP revision check failed: $test_case" >&2
    exit 1
  fi
done
echo "moq-interop-runner client scenarios passed"

echo "Checking WebTransport over HTTP/3 interop scenarios"
for test_case in "${runner_tests[@]}"; do
  runner_log="$task_tmp/wt-runner-$test_case.log"
  runner_err="$task_tmp/wt-runner-$test_case.err"
  if ! RELAY_URL="https://127.0.0.1:$port/" TLS_DISABLE_VERIFY=1 \
    timeout --signal=TERM --kill-after=5s "$scenario_timeout" \
    "$runner_client" --test "$test_case" >"$runner_log" 2>"$runner_err"; then
    cat "$runner_log" "$runner_err" >&2
    cat "$task_tmp/relay.log" >&2
    echo "moq-interop-runner WebTransport test failed: $test_case" >&2
    exit 1
  fi
  if [[ "$(head -n 1 "$runner_log")" != "TAP version 14" ]] ||
    ! grep -Fxq "ok 1 - $test_case" "$runner_log" ||
    ! grep -Eq '^  duration_ms: [0-9]+$' "$runner_log" ||
    ! grep -Fxq "  implementation_version: \"$implementation_version\"" "$runner_log" ||
    ! grep -Fxq '      moqt_version: "moqt-22"' "$runner_log" ||
    ! grep -Fxq '      transport: "webtransport-h3"' "$runner_log" ||
    ! grep -Fxq '      alpn: "h3"' "$runner_log" ||
    ! grep -Fxq '      webtransport_protocol: "moqt-22"' "$runner_log" ||
    ! grep -Eq '^      quic_initial_destination_connection_id: "[0-9a-f]+"$' "$runner_log"; then
    cat "$runner_log" "$runner_err" >&2
    cat "$task_tmp/relay.log" >&2
    echo "moq-interop-runner WebTransport TAP metadata check failed: $test_case" >&2
    exit 1
  fi
  runner_revision=
  case "$test_case" in
    subscribe-namespace-lifecycle | publish-namespace-multi-publisher-retention)
      runner_revision=1
      ;;
    data-subgroup-basic)
      runner_revision=2
      ;;
  esac
  if [[ -n "$runner_revision" ]] &&
    ! grep -Fxq "  test_spec_revision: $runner_revision" "$runner_log"; then
    cat "$runner_log" "$runner_err" >&2
    cat "$task_tmp/relay.log" >&2
    echo "moq-interop-runner WebTransport TAP revision check failed: $test_case" >&2
    exit 1
  fi
done
echo "moq-interop-runner WebTransport scenarios passed"
