#!/bin/bash
set -euo pipefail

# Miri under Tree Borrows, on one target.
# Usage: ci/miri_tb.sh <TARGET>

if [ -z "${1:-}" ]; then
  echo "Error: TARGET is not provided" >&2
  exit 1
fi

TARGET="$1"

if [ "$(uname)" = "Linux" ]; then
  packages=""
  case "$TARGET" in
    aarch64-unknown-linux-gnu) packages="gcc-aarch64-linux-gnu" ;;
    i686-unknown-linux-gnu) packages="gcc-multilib" ;;
    powerpc64-unknown-linux-gnu) packages="gcc-powerpc64-linux-gnu" ;;
    s390x-unknown-linux-gnu) packages="gcc-s390x-linux-gnu" ;;
    riscv64gc-unknown-linux-gnu) packages="gcc-riscv64-linux-gnu" ;;
  esac
  if [ -n "$packages" ]; then
    sudo apt-get update
    sudo apt-get install -y --no-install-recommends "$packages"
  fi
fi

rustup toolchain install nightly --profile minimal --component miri --component rust-src
rustup override set nightly
cargo miri setup

export MIRIFLAGS="-Zmiri-strict-provenance -Zmiri-disable-isolation -Zmiri-symbolic-alignment-check -Zmiri-tree-borrows"

cargo miri test --target "$TARGET" --all-features
cargo miri test -p graphrpc-proto --target "$TARGET" --no-default-features
