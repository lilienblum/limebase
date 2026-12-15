#!/usr/bin/env bash
# Actions on x86-64 Linux. An optional base checkout selects the revision check.
# The separate local workload lives in e2e/bench/primary.ts (mise run bench).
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

{
  git rev-parse HEAD
  git status --short --untracked-files=no
  sha256sum Cargo.lock e2e/bun.lock
  uname -srm
  lscpu
  df -Th "$tools"
  rustc -Vv
  bun --version
} > "$out/host.txt"

bun install --cwd e2e --frozen-lockfile

compare() {
  sha256sum "$1" "$2" >> "$out/host.txt"
  timeout -k 10s 8m bun e2e/bench/reads.ts --compare "$1" "$2" > "$out/paired.csv"
  timeout -k 10s 8m bun e2e/bench/cluster-write-path.ts "$1" "$2" > "$out/paired-writes.csv"
  bun e2e/bench/report.ts "$out" --paired | tee -a "$out/report.md"
}

if [[ -n ${2:-} ]]; then
  # Build two stock servers, using one copy of the client and alternating order.
  git -C "$2" rev-parse HEAD > "$out/revisions.txt"
  git rev-parse HEAD >> "$out/revisions.txt"
  build=(cargo build --release --locked --no-default-features -p limebase-server --bin limebase)
  "${build[@]}" --manifest-path "$2/Cargo.toml" --target-dir target/bench-base
  "${build[@]}" --target-dir target/bench-candidate
  compare "$PWD/target/bench-base/release/limebase" "$PWD/target/bench-candidate/release/limebase"
  exit 0
fi

fetch https://github.com/tursodatabase/libsql/releases/download/libsql-server-v0.24.32/libsql-server-x86_64-unknown-linux-gnu.tar.xz \
  sqld.tar.xz 71720fc8648c19efef416efebd47145ef59b62e198770533530a858e1336879f
fetch https://registry.npmjs.org/@embedded-postgres/linux-x64/-/linux-x64-18.7.0-beta.19.tgz \
  postgres.tgz 0b7fc353709292f0b24548caf18fc98af0642efdc79ccedd5393c938a1439351
bun "$tools/package/scripts/hydrate-symlinks.js"
sqld="$tools/libsql-server-x86_64-unknown-linux-gnu/sqld"
pg="$tools/package/native/bin"

{
  "$sqld" --version
  "$pg/postgres" --version
} >> "$out/host.txt"

cargo build --release --locked --no-default-features --features limebase/http \
  -p limebase-server --bin limebase -p limebase --example write_paths --example replica_reads
release=${CARGO_TARGET_DIR:-target}/release
sha256sum "$release"/{limebase,examples/{write_paths,replica_reads}} >> "$out/host.txt"

"$release/examples/replica_reads" > "$out/replicas.jsonl"
bun e2e/bench/report.ts "$out" --replicas | tee "$out/report.md"
# Compare the same revision with one rustc switch. Isolate these binaries
# from the stock server and the example builds used for the controls.
build=(cargo rustc -p limebase-server --bin limebase --release --locked --no-default-features
       --target-dir target/bench-http)
"${build[@]}" -- --cfg bench_tcp_nodelay
cp target/bench-http/release/limebase "$tools/nodelay"
"${build[@]}"
cp target/bench-http/release/limebase "$tools/stock"
if cmp -s "$tools/stock" "$tools/nodelay"; then
  echo "The TCP comparison requires distinct server binaries" >&2
  exit 1
fi
compare "$tools/stock" "$tools/nodelay"

timeout -k 10s 6m bun e2e/bench/write-paths.ts --cluster > "$out/cluster.csv"
timeout -k 10s 8m bun e2e/bench/reads.ts "$sqld" "$pg" --short-cursor > "$out/reads.csv"
# Keep a stalled external writer from invalidating the other controls. Preserve
# partial samples and omit the whole arm on timeout. Verification errors fail.
timeout -k 10s 6m bun e2e/bench/server-write-controls.ts "$sqld" "$pg" postgres > "$out/postgres.csv"
timeout -k 10s 3m bun e2e/bench/server-write-controls.ts "$sqld" "$pg" libsql > "$out/libsql.csv" || {
  status=$?
  if [[ $status != 124 ]]; then exit "$status"; fi
  echo "libSQL write control timed out after 3 minutes" | tee "$out/libsql-timeout.txt" >&2
}
bun e2e/bench/report.ts "$out" --primary | tee -a "$out/report.md"
