import { describe, test } from "bun:test";
import { repo } from "../helpers/fixtures";

describe("Rust workspace", () => {
  test("Rust workspace, embedded cluster, and storage recovery", async () => {
    await Bun.$`cargo test --locked --workspace`.cwd(repo);
  }, 1_200_000);
});
