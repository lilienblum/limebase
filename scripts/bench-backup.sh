#!/usr/bin/env bash
# Use a new directory on the disk to measure, outside the checkout.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"
if [[ "${1:-}" == "" || -e "$1" ]]; then
    echo "usage: bash scripts/bench-backup.sh NEW_DIRECTORY [COMMITS [ROUNDS [STRIDE]]]" >&2
    exit 2
fi
dest=$(realpath -m "$1")
commits=${2:-4096}
rounds=${3:-3}
stride=${4:-128}
cargo fetch --locked --target "$(rustc -vV | awk '/^host:/ {print $2}')" >&2
mkdir -p "$dest"
export CARGO_TARGET_DIR="$dest/target"
cargo build --locked --release -p limebase --features cluster --example backup_churn >&2
bash "$root/scripts/run-churn.sh" "$CARGO_TARGET_DIR/release/examples/backup_churn" "$dest" "$commits" "$rounds" "$stride"
