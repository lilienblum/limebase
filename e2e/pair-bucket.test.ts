import { test } from "bun:test";
import { buildTestServer } from "./fixtures";
import { verifyPairFailover } from "./pair-failover";
import { withQuorumArchive } from "./quorum-fixture";

buildTestServer();
test(
  "a bucket-authoritative pair fences a live partition and recovers its ledger after writer disk loss",
  () => withQuorumArchive(verifyPairFailover),
  180_000,
);
