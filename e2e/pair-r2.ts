import { test } from "bun:test";
import { buildTestServer } from "./fixtures";
import { verifyPairFailover } from "./pair-failover";
import { withR2FaultGateway } from "./r2-fault-gateway";

buildTestServer();
test(
  "R2 fences a two-server partition and restores the lost writer disk",
  () => withR2FaultGateway("pair", 2000, verifyPairFailover),
  360_000,
);
