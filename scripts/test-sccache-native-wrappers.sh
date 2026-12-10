#!/usr/bin/env bash
set -euo pipefail
ROOT=$(cd -- "$(dirname -- "$0")/.." && pwd)
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT

# Real compilation and output ownership through the managed compiler client.
printf 'int demo(void) { return 0; }\n' > "$scratch/demo.c"
printf 'int demo_cpp() { return 0; }\n' > "$scratch/demo.cc"
timeout 120 "$ROOT/scripts/sccache-native-cc.sh" -c "$scratch/demo.c" -o "$scratch/demo.o"
timeout 120 "$ROOT/scripts/sccache-native-cxx.sh" -c "$scratch/demo.cc" -o "$scratch/demo++.o"
for output in "$scratch/demo.o" "$scratch/demo++.o"; do
  test -s "$output"
  [[ $(stat -c %u "$output") == "$(id -u)" ]]
done

# Missing cache client cannot silently turn into a direct compiler invocation.
mkdir "$scratch/empty"
if PATH="$scratch/empty" /bin/bash "$ROOT/scripts/sccache-native-cc.sh" -c "$scratch/demo.c" -o "$scratch/uncached.o" 2>/dev/null; then
  echo "missing sccache unexpectedly accepted" >&2
  exit 1
fi
test ! -e "$scratch/uncached.o"

cd "$ROOT"
"$ROOT/scripts/cargo-local.sh" metadata --locked --no-deps --format-version 1 >/dev/null
echo "managed native sccache wrapper tests passed"
