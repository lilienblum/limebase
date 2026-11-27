import { test } from "bun:test";
import { r2Settings } from "../storage";
import { benchmark, benchmarkTimeout } from "./workload";

test(
  "release cluster benchmark on remote R2",
  () => benchmark(r2Settings()),
  benchmarkTimeout,
);
