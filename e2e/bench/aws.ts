import { test } from "bun:test";
import { cloudSettings } from "../storage";
import { benchmark, benchmarkTimeout } from "./workload";

test(
  "release cluster benchmark on Amazon S3",
  () => benchmark(cloudSettings("Amazon S3")),
  benchmarkTimeout,
);
