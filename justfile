# Run all checks, including the end-to-end tests against RustFS.
test:
    cargo fmt --all --check
    cargo clippy --locked --workspace --all-features --all-targets -- -D warnings
    bun install --cwd e2e --frozen-lockfile
    bun check --project e2e/tsconfig.json
    bun test
