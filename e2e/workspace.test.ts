import { test } from "bun:test";
import { repo } from "./fixtures";

test("Rust workspace, embedded cluster, and storage compatibility", async () => {
  await Bun.$`cargo test --locked --workspace`.cwd(repo);
}, 1_200_000);
