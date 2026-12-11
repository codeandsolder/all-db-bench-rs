#!/usr/bin/env bash
set -euo pipefail
root=$(cd -- "$(dirname -- "$0")/.." && pwd)
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
channel=$(cd "$scratch" && "$root/scripts/toolchain-channel.sh")
active=$(cd "$root" && rustup show active-toolchain)
[[ "$active" == "$channel"-* ]]
rustup run "$channel" rustc --version
mkdir -p "$scratch/scripts"
cp "$root/scripts/toolchain-channel.sh" "$scratch/scripts/"
printf '[toolchain]\nchannel = "stable"\n' >"$scratch/rust-toolchain.toml"
if "$scratch/scripts/toolchain-channel.sh" >/dev/null 2>&1; then
  echo "stable compiler unexpectedly accepted" >&2
  exit 1
fi
printf '[toolchain]\nchannel = "nightly-2026-12-03"\nchannel = "nightly-2026-11-26"\n' >"$scratch/rust-toolchain.toml"
if "$scratch/scripts/toolchain-channel.sh" >/dev/null 2>&1; then
  echo "ambiguous compiler unexpectedly accepted" >&2
  exit 1
fi
echo "compiler pin contract passed"
