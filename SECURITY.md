# Security policy

## Reporting a vulnerability

Report vulnerabilities privately through GitHub's
[private vulnerability reporting](https://github.com/lilienblum/limebase/security/advisories/new).
Please do not open a public issue for an unpatched vulnerability.

Include the affected version or commit, the deployment mode (embedded crate,
standalone server, voter or read replica), reproduction steps, and the impact you
believe it has. The advisory thread is used to coordinate the fix and
disclosure.

## Supported versions

Security fixes target the latest `0.3.x` release. Older releases may need to be
upgraded before a fix can be applied.

## Scope

In scope: the `limebase` crate, the `limebase-server` binary, and the storage,
replication and backup paths they implement.

Out of scope: vulnerabilities in upstream dependencies, which should be
reported to the relevant project, and issues that require the attacker to
already control the host, the encryption key, or the storage bucket.
