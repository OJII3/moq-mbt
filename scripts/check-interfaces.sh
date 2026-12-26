#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

task_tmp=$(mktemp -d)
restore() {
  if [[ -d "$task_tmp/before" ]]; then
    while IFS= read -r file; do
      if [[ -f "$task_tmp/before/$file" ]]; then
        cp "$task_tmp/before/$file" "$file"
      else
        rm -f "$file"
      fi
    done < "$task_tmp/files"
  fi
  if [[ -f "$task_tmp/after-files" ]]; then
    while IFS= read -r file; do
      if ! grep -Fxq "$file" "$task_tmp/files"; then
        rm -f "$file"
      fi
    done < "$task_tmp/after-files"
  fi
  rm -rf "$task_tmp"
}
trap restore EXIT

mkdir -p "$task_tmp/before"
find src -name 'pkg.generated.mbti' | sort > "$task_tmp/files"
while IFS= read -r file; do
  mkdir -p "$task_tmp/before/$(dirname "$file")"
  cp "$file" "$task_tmp/before/$file"
done < "$task_tmp/files"

# `moon info` writes the canonical interface (native for packages that support
# native, js for packages that support only js). Compare without mutating the
# checked-in files on failure.
moon info
find src -name 'pkg.generated.mbti' | sort > "$task_tmp/after-files"

failed=0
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

# `moon info` (native) does not emit interfaces for js-only packages.
# `moon info --target js` writes them under _build/js; compare those with the
# committed files. `moon check` alone does not emit interfaces for these
# packages on a clean checkout.
js_packages=(src/js_adapter src/cmd/web_interop_probe)
moon info --target js "${js_packages[@]}" >/dev/null
moon check --target js --deny-warn "${js_packages[@]}"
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
    echo "JS interface drift: $committed (run moon check --target js and commit)" >&2
    failed=1
  fi
done

if [[ "$failed" -ne 0 ]]; then
  echo "interface check failed" >&2
  exit 1
fi
echo "interfaces are up to date"
