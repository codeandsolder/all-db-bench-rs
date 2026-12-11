#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR=$(cd -- "$(dirname -- "$0")" && pwd)
ROOT=$(cd -- "$SCRIPT_DIR/.." && pwd)
channel=$("$ROOT/scripts/toolchain-channel.sh")
rustup which rustc --toolchain "$channel" >/dev/null
# The fleet owns endpoint selection, daemon lifecycle and compiler routing.
# Do not install a second daemon or replace the managed Rust wrapper.
sccache --show-stats >/dev/null || {
  echo "Managed sccache is unavailable; refusing uncached build" >&2
  exit 70
}
wrapper=$(cd "$ROOT" && cargo "+$channel" -Z unstable-options config get --format json build.rustc-wrapper | jq -er '.build."rustc-wrapper"')
case "${wrapper##*/}" in
  sccache|sccache-client) command -v "$wrapper" >/dev/null ;;
  *) echo "Cargo must use the managed sccache compiler wrapper" >&2; exit 70 ;;
esac
export CC="$ROOT/scripts/sccache-native-cc.sh"
export CXX="$ROOT/scripts/sccache-native-cxx.sh"
export CARGO_HOME="${DB_BENCH_CARGO_HOME:-${CARGO_HOME:-$HOME/.cargo}}"
mkdir -p "$CARGO_HOME"
SQLITE_PREFIX="$ROOT/.deps/sqlite-3.54.0"
if [[ -f "$SQLITE_PREFIX/lib/libsqlite3.a" && -f "$SQLITE_PREFIX/include/sqlite3.h" ]]; then
  export SQLITE3_LIB_DIR="$SQLITE_PREFIX/lib"
  export SQLITE3_INCLUDE_DIR="$SQLITE_PREFIX/include"
  export SQLITE3_STATIC=1
fi
exec cargo "+$channel" "$@"
