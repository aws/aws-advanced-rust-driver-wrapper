# Release Schedule

| Release Date     | Release                                                                                   |
|------------------|-------------------------------------------------------------------------------------------|
| December 10 2026 | [Release 1.0.0](https://github.com/aws/aws-advanced-rust-driver-wrapper/releases/tag/1.0.0) |

`aws-advanced-rust-driver-wrapper` [follows semver](https://semver.org/#semantic-versioning-200) which means we will
only release breaking changes in major versions. Generally speaking patches will be released to fix existing problems
without adding new features. Minor version releases will include new features as well as fixes to existing features.
We will do our best to deprecate existing features before removing them completely.

For minor version releases, `aws-advanced-rust-driver-wrapper` uses a “release-train” model. Approximately every four
weeks we release a new minor version which includes all the new features and fixes that are ready to go.
Having a set release schedule makes sure `aws-advanced-rust-driver-wrapper` is released in a predictable way and
prevents a backlog of unreleased changes.

In contrast, `aws-advanced-rust-driver-wrapper` releases new major versions only when there are a critical mass of
breaking changes (e.g. changes that are incompatible with existing APIs). This tends to happen if we need to change
the way the wrapper is currently working. In the event that the API changes we will release a version to be compatible.

Please note: Both the roadmap and the release dates reflect intentions rather than firm commitments and may change
as we learn more or encounter unexpected issues. If dates do need to change, we will be as transparent as possible,
and log all changes in the release schedule table above.

# Published Crates

This repository is a Cargo workspace. The following crates are published to [crates.io](https://crates.io):

| Crate | Purpose |
|-------|---------|
| [`aws-advanced-rust-wrapper-core`](https://crates.io/crates/aws-advanced-rust-wrapper-core) | Core plugin chain and dialect infrastructure shared by the target driver crates. |
| [`aws-advanced-rust-wrapper-sqlx-postgres`](https://crates.io/crates/aws-advanced-rust-wrapper-sqlx-postgres) | Wrapper for `sqlx-postgres`. |
| [`aws-advanced-rust-wrapper-sqlx-mysql`](https://crates.io/crates/aws-advanced-rust-wrapper-sqlx-mysql) | Wrapper for `sqlx-mysql`. |
| [`aws-advanced-rust-wrapper-tokio-postgres`](https://crates.io/crates/aws-advanced-rust-wrapper-tokio-postgres) | Wrapper for `tokio-postgres`. |
| [`aws-advanced-rust-wrapper-deadpool-internal-pooling`](https://crates.io/crates/aws-advanced-rust-wrapper-deadpool-internal-pooling) | Deadpool-backed connection provider. |
| [`aws-advanced-rust-wrapper-deadpool-sqlx-postgres`](https://crates.io/crates/aws-advanced-rust-wrapper-deadpool-sqlx-postgres) | Deadpool external connection pool for `sqlx-postgres` connections. |
| [`aws-advanced-rust-wrapper-deadpool-sqlx-mysql`](https://crates.io/crates/aws-advanced-rust-wrapper-deadpool-sqlx-mysql) | Deadpool external connection pool for `sqlx-mysql` connections. |
| [`aws-advanced-rust-wrapper-deadpool-tokio-postgres`](https://crates.io/crates/aws-advanced-rust-wrapper-deadpool-tokio-postgres) | Deadpool external connection pool for `tokio-postgres` clients. |

The crates are released together under a single version number, so the version of a target driver crate always
matches the version of the core crate it depends on. The release schedule and maintenance policy on this page apply
to that shared version.

Features of a crate are additive. Enabling a feature such as `iam`, `aws-secrets-manager`, `federated-auth`, `okta`,
`gdb-auth`, `kms`, or `deadpool-internal-pooling` turns on optional functionality and its dependencies; it does not change the behavior of code that
does not use it. Removing a feature, or changing what an existing feature enables in a way that breaks a build, is a
breaking change.

# Minimum Supported Rust Version

Each crate declares its minimum supported Rust version (MSRV) through the `rust-version` field in `Cargo.toml`.
Raising the MSRV requires a minor version bump at minimum, and will be called out in the changelog entry for that
release. A patch release will never raise the MSRV.

# Maintenance Policy

For `aws-advanced-rust-driver-wrapper` new features and active development always takes place against the newest
version. The project follows the semantic versioning specification for assigning version numbers to releases,
so you should be able to upgrade to the latest minor version of that same major version of the software without
encountering incompatible changes (e.g., 1.1.0 → 1.3.x).

Sometimes an incompatible change is unavoidable. When this happens, the software’s maintainers will increment
the major version number (e.g., increment from `aws-advanced-rust-driver-wrapper` 1.1.1 to
`aws-advanced-rust-driver-wrapper` 2.0.0). The last minor version of the previous major version of the software will
then enter a maintenance window (e.g., 1.3.x). During the maintenance window, the software will continue to receive
bug fixes and security patches, but no new features.

We follow OpenSSF’s best practices for patching publicly known vulnerabilities, and we make sure that there are
no unpatched vulnerabilities of medium or higher severity that have been publicly known for more than 60 days
in our actively maintained versions.

The duration of the maintenance window will vary from product to product and release to release.
By default, versions will remain under maintenance until the next major version enters maintenance,
or 1-year passes, whichever is longer. Therefore, at any given time, the current major version and
previous major version will both be supported, as well as older major versions that have been in maintenance
for less than 12 months. Please note that maintenance windows are influenced by the support schedules for
dependencies the software includes, community input, the scope of the changes introduced by the new version,
and estimates for the effort required to continue maintenance of the previous version.

The software maintainers will not back-port fixes or features to versions outside the maintenance window.
That said, PRs with said back-ports are welcome and will follow the project's review process.
No new releases will result from these changes, but interested parties can create their own distribution
from the updated source after the PRs are merged.

| Major Version | Latest Minor Version | Status | Initial Release | Maintenance Window Start | Maintenance Window End |
|---------------|----------------------|--------|-----------------|--------------------------|------------------------|
| 1             | 1.0                  | Current | December 10 2026 | N/A                     | N/A                    |
