#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

usage() {
  echo "usage: $0 [native|js|all]" >&2
}

if [[ $# -gt 1 ]]; then
  usage
  exit 2
fi

mode=${1:-all}
case "$mode" in
  native|js|all) ;;
  *)
    echo "unknown mode: $mode" >&2
    usage
    exit 2
    ;;
esac

js_packages=()
while IFS= read -r pkg; do
  js_packages+=("$pkg")
done < <(
  find src -name moon.pkg -exec awk '
    {
      line = $0
      comment = index(line, "//")
      if (comment > 0) line = substr(line, 1, comment - 1)
      comment = index(line, "#")
      if (comment > 0) line = substr(line, 1, comment - 1)
      if (match(line, /supported_targets[[:space:]]*=[[:space:]]*"[^"]*"/)) {
        value = substr(line, RSTART, RLENGTH)
        sub(/^[^"]*"/, "", value)
        sub(/"$/, "", value)
        count = split(value, tokens, /[[:space:],]+/)
        for (i = 1; i <= count; i++) {
          if (tokens[i] == "js") {
            print FILENAME
            next
          }
        }
      }
    }' {} + | sed 's#/moon.pkg$##' | sort -u
)

task_tmp=$(mktemp -d)
restore() {
  if [[ -f "$task_tmp/files" ]]; then
    while IFS= read -r file; do
      [[ -n "$file" ]] || continue
      if [[ -f "$task_tmp/before/$file" ]]; then
        cp "$task_tmp/before/$file" "$file"
      else
        rm -f "$file"
      fi
    done < "$task_tmp/files"
  fi
  if [[ -f "$task_tmp/after-files" ]]; then
    while IFS= read -r file; do
      [[ -n "$file" ]] || continue
      if ! grep -Fxq "$file" "$task_tmp/files"; then
        rm -f "$file"
      fi
    done < "$task_tmp/after-files"
  fi
  rm -rf "$task_tmp"
}
trap restore EXIT

mkdir -p "$task_tmp/before"
if [[ "$mode" == "js" ]]; then
  for pkg in "${js_packages[@]}"; do
    printf '%s\n' "$pkg/pkg.generated.mbti"
  done > "$task_tmp/files"
else
  find src -name 'pkg.generated.mbti' | sort > "$task_tmp/files"
fi
while IFS= read -r file; do
  if [[ -f "$file" ]]; then
    mkdir -p "$task_tmp/before/$(dirname "$file")"
    cp "$file" "$task_tmp/before/$file"
  fi
done < "$task_tmp/files"

failed=0

run_native_check() {
  # `moon info` writes the canonical interface (native for packages that support
  # native, js for packages that support only js).
  if ! moon info; then
    echo "moon info failed" >&2
    failed=1
    return
  fi
  find src -name 'pkg.generated.mbti' | sort > "$task_tmp/after-files"

  local file
  while IFS= read -r file; do
    if [[ ! -f "$file" ]]; then
      echo "generated interface missing after moon info: $file" >&2
      failed=1
    elif ! diff -u "$task_tmp/before/$file" "$file"; then
      echo "interface drift: $file (run moon info and commit)" >&2
      failed=1
    fi
  done < "$task_tmp/files"

  while IFS= read -r file; do
    if ! grep -Fxq "$file" "$task_tmp/files"; then
      echo "new generated interface: $file (run moon info and commit)" >&2
      failed=1
    fi
  done < "$task_tmp/after-files"
}

run_js_check() {
  # `moon info` (native) does not emit interfaces for js-only packages.
  # `moon info --target js` writes them under _build/js; compare those with the
  # committed files.
  if ! moon info --target js "${js_packages[@]}" >/dev/null; then
    echo "moon info --target js failed" >&2
    failed=1
    return
  fi
  local pkg rel name generated committed
  for pkg in "${js_packages[@]}"; do
    rel=${pkg#src/}
    name=$(basename "$pkg")
    generated="_build/js/debug/check/$rel/$name.mbti"
    committed="$pkg/pkg.generated.mbti"
    if [[ ! -f "$generated" ]]; then
      echo "missing JS interface: $generated" >&2
      failed=1
      continue
    fi
    if [[ ! -f "$committed" ]]; then
      echo "missing committed interface: $committed" >&2
      failed=1
      continue
    fi
    if ! diff -u "$committed" "$generated"; then
      echo "JS interface drift: $committed (run moon info --target js and commit)" >&2
      failed=1
    fi
  done
}

case "$mode" in
  native)
    run_native_check
    ;;
  js)
    run_js_check
    ;;
  all)
    run_native_check
    run_js_check
    ;;
esac

if [[ "$failed" -ne 0 ]]; then
  echo "interface check failed" >&2
  exit 1
fi
echo "interfaces are up to date"
