import { test } from "bun:test";
import { cloudSettings } from "../storage";
import { benchmark, benchmarkTimeout } from "./workload";

test(
  "release cluster benchmark on remote R2",
  () => benchmark(cloudSettings("Cloudflare R2")),
  benchmarkTimeout,
);
