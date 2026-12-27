#!/usr/bin/env bash
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$HOME/.cache/chronos-v2/target}"
scratch_root="${CHRONOS_STRESS_DIR:-$HOME/.cache/chronos-v2}"
mkdir -p -- "$scratch_root"
TMPDIR=$(mktemp -d -- "$scratch_root/stress.XXXXXXXX")
export TMPDIR
trap 'rmdir -- "$TMPDIR"' EXIT

cargo test --locked --release -p chronos-journal --test journal -- --test-threads=1
cargo test --locked --release -p chronos-replay --test pipeline -- --ignored --nocapture
