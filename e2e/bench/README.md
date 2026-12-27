# OLTP benchmarks

Run `mise run bench` locally with Docker available. The command prints CSV and compares verified results with the previous local run for the same configuration.

## CI on Bencher Cloud Free

GitHub Actions compiles the release binaries and bundles the client. The publisher on `master` packages those files with Bun and RustFS. Only the isolated [Bencher runner](https://bencher.dev/docs/concepts/bare-metal/) executes the benchmark. Each job runs three trials, stores `trials.csv` with the report and has a 300-second timeout. The `oltp-intel-v1` testbed starts a new history for the `intel-v1` hardware.

Restrict the `bencher` GitHub environment to protected branches. Configure these two settings there.

| Setting                    | Purpose                                                                                                                      |
| -------------------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| `BENCHER_PROJECT` variable | Slug or UUID of the claimed public project                                                                                   |
| `BENCHER_API_KEY` secret   | [Project key](https://bencher.dev/docs/guides/claim/#create-a-project-api-key) for the OCI registry and benchmark submission |

CI assumes the organization stays on Bencher Cloud Free. Review runner pricing before changing plans.

After setup, use **Actions → Build OLTP benchmarks → Run workflow** on `master` to seed the baseline. Look for the follow-up **Run OLTP benchmarks on Bencher** workflow and the report on the commit. PR comparisons need at least eight baseline samples for the configured thresholds.

PRs build benchmark artifacts automatically, but only a maintainer comment containing exactly `/bench` runs the benchmark. Comment after **Build OLTP benchmarks** succeeds for the current PR revision; another comment is unnecessary once that revision has a report. If the artifact has expired, rerun its build before commenting again. Master benchmarks remain automatic.
