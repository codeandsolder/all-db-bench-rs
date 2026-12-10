#!/usr/bin/env bash
# Resolve the tracked compiler independently of the caller's working directory
# and ambient rustup overrides. Only a dated nightly is accepted.
set -euo pipefail
root=$(cd -- "$(dirname -- "$0")/.." && pwd)
channel=$(sed -nE 's/^[[:space:]]*channel[[:space:]]*=[[:space:]]*"([^"]+)"[[:space:]]*(#.*)?$/\1/p' "$root/rust-toolchain.toml")
if [[ ! "$channel" =~ ^nightly-[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]]; then
  echo "Expected exactly one dated nightly in rust-toolchain.toml" >&2
  exit 2
fi
printf '%s\n' "$channel"
