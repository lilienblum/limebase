import { test } from "bun:test";
import { buildTestServer } from "./fixtures";
import { verifyPaymentFailover } from "./quorum-payments";
import { withR2FaultGateway } from "./r2-fault-gateway";

buildTestServer();

test(
  "alternating payment quorums recover with APAC R2 blocked",
  () => withR2FaultGateway("quorum", 256, verifyPaymentFailover),
  360_000,
);
