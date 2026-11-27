import { test } from "bun:test";
import { benchmark, benchmarkTimeout } from "./workload";
import { withRustFS } from "./rustfs";

test(
  "release cluster benchmark on local RustFS",
  () => withRustFS(benchmark),
  benchmarkTimeout,
);
