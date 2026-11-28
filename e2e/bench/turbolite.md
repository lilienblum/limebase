# TurboLite shopping benchmark

This adapter runs the shared [shopping workload](commerce.ts) over loopback HTTP against the TurboLite 0.5.0 SQLite extension. One writer process serves all eight clients through one synchronous SQLite connection. Browse and history can read warm pages on that machine. SQLite uses 64 KiB pages, WAL, `synchronous=FULL`, foreign keys, and `cache_size=0` so TurboLite manages the page cache.

From the repository root, install the published wheel in a temporary environment and locate its native extension.

```sh
bun install --cwd e2e --frozen-lockfile
bench_env=$(mktemp -d)
python3 -m venv "$bench_env"
"$bench_env/bin/pip" install --only-binary=:all: turbolite==0.5.0
export TURBOLITE_BENCH_EXTENSION=$("$bench_env/bin/python" -c 'from pathlib import Path; import turbolite; print(next(p for p in Path(turbolite.__file__).parent.glob("turbolite.*") if p.suffix in (".so", ".dylib")))')
```

On macOS use a SQLite build that supports loadable extensions, for example Homebrew SQLite.

```sh
export TURBOLITE_BENCH_SQLITE="$(brew --prefix sqlite)/lib/libsqlite3.dylib"
```

Run each configuration separately. R2 uses the same `LIMEBASE_STORAGE_*` settings as the [R2 suite](../../docs/rustfs-testing.md). Each run creates and cleans its own object prefix.

```sh
bun e2e/bench/turbolite.ts local wal
bun e2e/bench/turbolite.ts r2 wal
bun e2e/bench/turbolite.ts r2 checkpoint
```

- **WAL** acknowledges a checkout after SQLite commits to the local WAL. SQLite's automatic checkpoints can fall inside a timed request. Before the R2 recovery check, the adapter finishes one explicitly timed checkpoint.
- **Checkpoint** also completes a durable `PRAGMA wal_checkpoint(TRUNCATE)` after every successful checkout and before its HTTP response. The three checkout rounds and mixed workload therefore include remote publication. Other requests on the shared connection queue during each checkpoint.

The runner kills the adapter after validating the final stock, customer points, orders and line items. R2 recovery opens the same prefix from an empty directory, checks SQLite integrity, and repeats the workload's state checks. The local-disk run retains its original directory. The final JSON includes per-round throughput, client latency, recovery readiness, verification and cleanup. Readiness ends when the new process opens SQLite and starts serving. [TurboLite durability model](https://github.com/russellromney/turbolite/blob/6a4f60741bbfd4243331bd837227fb264bdaa349/README.md#durability)
