#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
source scripts/lib/moon-packages.sh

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

# Packages with explicit js support are the JS-only packages. Their canonical
# interfaces are generated for the js target instead of the native target.
js_packages=()
while IFS= read -r file; do
  targets=$(moon_pkg_supported_targets "$file")
  if [[ -n "$targets" && " $targets " == *" js "* ]]; then
    js_packages+=("${file%/moon.pkg}")
  fi
done < <(find src -name moon.pkg | sort)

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
  if ((${#js_packages[@]} == 0)); then
    return 0
  fi
  # `moon info` (native) does not emit interfaces for js-only packages.
  # `moon info --target js` writes them into the target directory. Use a
  # private directory instead of the repository's _build layout and locate the
  # generated file by its package path.
  local js_target_dir="$task_tmp/js-target"
  mkdir -p "$js_target_dir"
  if ! moon info --target js --target-dir "$js_target_dir" "${js_packages[@]}" >/dev/null; then
    echo "moon info --target js failed" >&2
    failed=1
    return
  fi
  local pkg rel name generated committed
  for pkg in "${js_packages[@]}"; do
    rel=${pkg#src/}
    name=$(basename "$pkg")
    generated=$(find "$js_target_dir" -type f -path "*/$rel/$name.mbti" -print -quit)
    committed="$pkg/pkg.generated.mbti"
    if [[ -z "$generated" || ! -f "$generated" ]]; then
      echo "missing JS interface for $pkg under $js_target_dir" >&2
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
