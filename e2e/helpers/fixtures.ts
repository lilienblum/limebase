import { beforeAll, onTestFinished } from "bun:test";
import { repo, workspace as openWorkspace } from "./workspace";
import { clusterWorkspace as openCluster } from "./cluster-scenarios";
import { fixedFixture as openFixed } from "./fixed-fixture";

export * from "./workspace";

function testFixture<Args extends unknown[], T extends AsyncDisposable>(
  open: (...args: Args) => Promise<T>,
) {
  return async (...args: Args) => {
    const resource = await open(...args);
    onTestFinished(() => resource[Symbol.asyncDispose](), 120_000);
    return resource;
  };
}

export const workspace = testFixture(openWorkspace);
export const clusterWorkspace = testFixture(openCluster);
export const fixedFixture = testFixture(openFixed);

let build: Promise<void> | undefined;
async function buildFixture() {
  await Bun.$`cargo build --locked -p limebase-server --target-dir target ${Bun.env.LIMEBASE_TEST_RELEASE === "1" ? ["--release"] : []}`.cwd(
    repo,
  );
}
export function buildTestServer() {
  beforeAll(() => (build ??= buildFixture()), 1_200_000);
}
