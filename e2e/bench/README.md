# OLTP benchmarks

Run `mise run bench` locally with Docker available. The command prints CSV and compares verified results with the previous local run for the same configuration.

## CI on Bencher Cloud Free

GitHub Actions compiles the release binaries and bundles the client. The publisher on `master` packages those files with Bun and RustFS. Only the isolated [Bencher runner](https://bencher.dev/docs/concepts/bare-metal/) executes the benchmark. Each job runs three trials, stores `trials.csv` with the report and has a 300-second timeout. The `oltp-intel-v1` testbed starts a new history for the `intel-v1` hardware.

Use the protected `bencher` GitHub environment for the following settings.

| Setting                        | Purpose                                                                                                                                   |
| ------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------- |
| `BENCHER_PROJECT` variable     | Slug or UUID of a claimed public project                                                                                                  |
| `BENCHER_API_KEY` secret       | Project key for the OCI registry and benchmark submission                                                                                 |
| `BENCHER_USAGE_API_KEY` secret | User key with access to [organization usage](https://bencher.dev/docs/api/organizations/#org-usage-get) if the project key cannot read it |

Bencher requires organization management permission to read usage. Restrict the environment to protected branches. The plan check runs in a separate job without a checkout. It skips submission unless the organization reports `cloud_free` with no subscription. Trials and paid plans are ineligible. No payment method or trial is required.

After setup, use **Actions → Build OLTP benchmarks → Run workflow** on `master` to seed the baseline. Look for the follow-up **Run OLTP benchmarks on Bencher** workflow and the report on the commit. PR comparisons need at least eight baseline samples for the configured thresholds.
