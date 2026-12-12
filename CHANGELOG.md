# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and this project adheres to [Semantic Versioning](https://semver.org/#semantic-versioning-200).

## [Unreleased]

### :magic_wand: Added
- Support for Aurora DB cluster group routing endpoints (preview), resolved to the new `aurora_db_cluster_group_pg` and `aurora_db_cluster_group_mysql` dialects. The connection keeps the routing endpoint as its host list and is not probed for a more specific dialect.

## [1.0.0] - 2026-12-10
The Amazon Web Services (AWS) Advanced Rust Wrapper allows an application to take advantage of the features of clustered Aurora databases.

### :magic_wand: Added
- Support for PostgreSQL and MySQL through wrapper crates for the community drivers:
  - `aws-advanced-rust-wrapper-tokio-postgres`, on top of [`tokio-postgres`](https://crates.io/crates/tokio-postgres).
  - `aws-advanced-rust-wrapper-sqlx-postgres` and `aws-advanced-rust-wrapper-sqlx-mysql`, on top of [`sqlx`](https://crates.io/crates/sqlx).
- Support for Aurora PostgreSQL and Aurora MySQL clusters, Aurora Global Databases, RDS for PostgreSQL and RDS for MySQL instances, and RDS Multi-AZ DB clusters.
- Failover Plugin (`failover`).
- Global Database Failover Plugin (`gdb_failover`).
- Initial Connection Strategy Plugin (`initial_connection`).
- Blue/Green Deployment Plugin (`bg`).
- Automatic Read/Write Splitting Plugin (`auto_read_write_splitting`), which routes statements to the writer or a reader based on SQL analysis by the SQL Parser Plugin (`sql_parser`).
- AWS IAM Authentication Plugin (`iam`, behind the `iam` feature).
- AWS Secrets Manager Plugin (`aws_secrets_manager`, behind the `aws-secrets-manager` feature).
- Federated Authentication Plugin for AD FS (`federated_auth`, behind the `federated-auth` feature) and Okta Authentication Plugin (`okta`, behind the `okta` feature).
- Aurora Global Database endpoint support for the authentication plugins (behind the `gdb-auth` feature).
- KMS Encryption Plugin (`kms_encryption`, behind the `kms` feature) for client-side column encryption.
- Internal connection pooling backed by [`deadpool`](https://crates.io/crates/deadpool) (behind the `deadpool-internal-pooling` feature), and external Deadpool pools for each driver: `aws-advanced-rust-wrapper-deadpool-tokio-postgres`, `aws-advanced-rust-wrapper-deadpool-sqlx-postgres`, and `aws-advanced-rust-wrapper-deadpool-sqlx-mysql`.
- Session state tracking, so session settings carry over when the wrapper switches the underlying connection.

[Unreleased]: https://github.com/aws/aws-advanced-rust-driver-wrapper/compare/1.0.0...HEAD
[1.0.0]: https://github.com/aws/aws-advanced-rust-driver-wrapper/releases/tag/1.0.0
