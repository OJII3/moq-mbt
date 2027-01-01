#!/usr/bin/env bash

# Read the supported_targets list from a moon.pkg file. Prints the target
# names separated by spaces, or nothing when the package supports every target.
moon_pkg_supported_targets() {
  awk '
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
        gsub(/[[:space:],]+/, " ", value)
        sub(/^ /, "", value)
        sub(/ $/, "", value)
        print value
        exit
      }
    }' "$1"
}

# Return success when the package supports the target.
moon_pkg_supports_target() {
  local file=$1
  local target=$2
  local targets
  targets=$(moon_pkg_supported_targets "$file")
  if [[ -z "$targets" ]]; then
    return 0
  fi
  [[ " $targets " == *" $target "* ]]
}

# List package directories under src that support the target.
list_packages_for_target() {
  local target=$1
  local file
  while IFS= read -r file; do
    if moon_pkg_supports_target "$file" "$target"; then
      printf '%s\n' "${file%/moon.pkg}"
    fi
  done < <(find src -name moon.pkg | sort)
}
