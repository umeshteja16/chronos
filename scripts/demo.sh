#!/usr/bin/env bash
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$HOME/.cache/chronos-v2/target}"
scratch_root="$HOME/.cache/chronos-v2"
mkdir -p -- "$scratch_root"
TMPDIR=$(mktemp -d -- "$scratch_root/demo.XXXXXXXX")
export TMPDIR
trap 'rmdir -- "$TMPDIR"' EXIT

printf '\nSeeded capture, queue saturation, segmented journal and indexed replay\n'
cargo test --locked --release -p chronos-replay --test pipeline -- --exact backpressured_pipeline_drains_and_replays_in_order --nocapture
cargo test --locked --release -p chronos-replay --test replay -- --exact replay_speeds_preserve_the_canonical_stream_and_final_book

printf '\nJournal crash recovery and integrity checks\n'
cargo test --locked --release -p chronos-journal --test journal

printf '\nUDP batch reception and Binance snapshot and reconnect fixtures\n'
cargo test --locked --release -p chronos-transport
