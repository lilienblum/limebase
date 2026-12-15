#!/usr/bin/env bash
# Run from the repository root with the pinned mise toolchain on x86-64 Linux.
set -euo pipefail
out=${1:?supply a new output directory}
mkdir -p "$(dirname "$out")"
mkdir "$out"
tools=$(mktemp -d)
trap 'rm -rf -- "$tools"' EXIT
if [[ $(stat -f -c %T "$tools") == tmpfs ]]; then
  echo "Set TMPDIR to a disk-backed directory for the storage benchmarks" >&2
  exit 1
fi

fetch() {
  curl --fail --silent --show-error --location --retry 3 "$1" -o "$tools/$2"
  echo "$3  $tools/$2" | sha256sum --check -
  tar -xf "$tools/$2" -C "$tools"
}

fetch https://github.com/tursodatabase/libsql/releases/download/libsql-server-v0.24.32/libsql-server-x86_64-unknown-linux-gnu.tar.xz \
  sqld.tar.xz 71720fc8648c19efef416efebd47145ef59b62e198770533530a858e1336879f
fetch https://registry.npmjs.org/@embedded-postgres/linux-x64/-/linux-x64-18.7.0-beta.19.tgz \
  postgres.tgz 0b7fc353709292f0b24548caf18fc98af0642efdc79ccedd5393c938a1439351
bun "$tools/package/scripts/hydrate-symlinks.js"
sqld="$tools/libsql-server-x86_64-unknown-linux-gnu/sqld"
pg="$tools/package/native/bin"

{
  git rev-parse HEAD
  git status --short --untracked-files=no
  sha256sum Cargo.lock e2e/bun.lock
  uname -srm
  lscpu
  df -Th "$tools"
  rustc -Vv
  bun --version
  "$sqld" --version
  "$pg/postgres" --version
} > "$out/host.txt"

bun install --cwd e2e --frozen-lockfile
cargo build --release --locked --no-default-features --features limebase/http \
  -p limebase-server --bin limebase -p limebase --example write_paths --example replica_reads
release=${CARGO_TARGET_DIR:-target}/release
sha256sum "$release"/{limebase,examples/{write_paths,replica_reads}} >> "$out/host.txt"

"$release/examples/replica_reads" > "$out/replicas.jsonl"
bun e2e/bench/report.ts "$out" --replicas | tee "$out/report.md"
timeout -k 10s 6m bun e2e/bench/write-paths.ts --cluster > "$out/cluster.csv"
timeout -k 10s 8m bun e2e/bench/reads.ts "$sqld" "$pg" > "$out/reads.csv"
timeout -k 10s 6m bun e2e/bench/server-write-controls.ts "$sqld" "$pg" > "$out/controls.csv"
bun e2e/bench/report.ts "$out" --primary | tee -a "$out/report.md"
