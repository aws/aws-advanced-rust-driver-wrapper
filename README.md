# AWS Advanced Rust Driver Wrapper

[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE)

The AWS Advanced Rust Driver Wrapper sits on top of an existing Rust database driver and adds
AWS-specific functionality to its connections: fast failover for Aurora clusters and Aurora Global
Databases, IAM, AWS Secrets Manager, and SAML (ADFS and Okta) authentication, Blue/Green Deployment
support, automatic read/write splitting, KMS client-side column encryption, and connection pooling.

| Crate | Wraps |
|-------|-------|
| [`aws-advanced-rust-wrapper-tokio-postgres`](https://crates.io/crates/aws-advanced-rust-wrapper-tokio-postgres) | [`tokio-postgres`](https://crates.io/crates/tokio-postgres) 0.7 (PostgreSQL) |
| [`aws-advanced-rust-wrapper-sqlx-postgres`](https://crates.io/crates/aws-advanced-rust-wrapper-sqlx-postgres) | [`sqlx`](https://crates.io/crates/sqlx) 0.8 with PostgreSQL |
| [`aws-advanced-rust-wrapper-sqlx-mysql`](https://crates.io/crates/aws-advanced-rust-wrapper-sqlx-mysql) | [`sqlx`](https://crates.io/crates/sqlx) 0.8 with MySQL |
| [`aws-advanced-rust-wrapper-deadpool-internal-pooling`](https://crates.io/crates/aws-advanced-rust-wrapper-deadpool-internal-pooling) | [`deadpool`](https://crates.io/crates/deadpool) 0.13 connection pooling for the driver crates |
| [`aws-advanced-rust-wrapper-deadpool-tokio-postgres`](https://crates.io/crates/aws-advanced-rust-wrapper-deadpool-tokio-postgres) | [`deadpool`](https://crates.io/crates/deadpool) 0.13 external pool of `tokio-postgres` wrapper clients |
| [`aws-advanced-rust-wrapper-deadpool-sqlx-postgres`](https://crates.io/crates/aws-advanced-rust-wrapper-deadpool-sqlx-postgres) | [`deadpool`](https://crates.io/crates/deadpool) 0.13 external pool of `sqlx` PostgreSQL wrapper connections |
| [`aws-advanced-rust-wrapper-deadpool-sqlx-mysql`](https://crates.io/crates/aws-advanced-rust-wrapper-deadpool-sqlx-mysql) | [`deadpool`](https://crates.io/crates/deadpool) 0.13 external pool of `sqlx` MySQL wrapper connections |
| [`aws-advanced-rust-wrapper-core`](https://crates.io/crates/aws-advanced-rust-wrapper-core) | The plugin chain, plugins, dialects, and host list providers shared by the driver crates |

## Getting started

The crates are published on [crates.io](https://crates.io/crates/aws-advanced-rust-wrapper-tokio-postgres). Add the
crate for your driver:

```toml
[dependencies]
aws-advanced-rust-wrapper-tokio-postgres = "1.0.0"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

Or with Cargo:

```bash
cargo add aws-advanced-rust-wrapper-tokio-postgres
```

Create one `App` and open connections through it. Wrapper properties go in the connection
string alongside the driver's own:

```rust
use aws_advanced_rust_wrapper_tokio_postgres::{App, AwsGenericClient, Error, connect};

#[tokio::main]
async fn main() -> Result<(), Error> {
    let app = App::new();
    let tls = make_tls_connector(); // any tokio-postgres TLS connector
    let mut client = connect(
        &app,
        "host=my-cluster.cluster-xyz.us-east-1.rds.amazonaws.com user=<username> \
         password=<password> dbname=mydb wrapper_plugins=initial_connection,failover",
        tls,
    )
    .await?;
    let row = client.query_one("SELECT 1", &[]).await?;
    Ok(())
}
```

Plugins that call AWS services are behind Cargo features: `iam`, `aws-secrets-manager`,
`federated-auth`, `okta`, and `kms`. `gdb-auth` adds Aurora Global Database endpoint support to the
authentication plugins. Pooling is behind `deadpool-internal-pooling`. Enable them on the driver
crate, for example `aws-advanced-rust-wrapper-tokio-postgres = { version = "1.0.0", features = ["iam"] }`. Each driver crate has runnable
examples in its `examples/` directory.

An application that also depends on `sqlx` directly should declare the matching TLS backend,
`tls-rustls-aws-lc-rs`:

```toml
sqlx = { version = "0.8", features = ["runtime-tokio", "postgres", "tls-rustls-aws-lc-rs"] }
```

Do not declare `tls-rustls` or `runtime-tokio-rustls`. Both select the ring backend, and sqlx
prefers ring whenever a build enables both backends, so the wrapper's connections would silently
use it.

## Documentation

The user guide, plugin reference, compatibility matrices, and development guide are on the
[AWS Advanced Wrapper documentation site](https://aws.github.io/aws-advanced-wrapper-docs/rust/overview).

## Building and testing

Requires Rust 1.100 or later. TLS uses the aws-lc-rs backend, which builds a native library, so a
C compiler and CMake must also be on the path.

```bash
cargo build --workspace --all-features
cargo test --workspace --all-features
cargo clippy --workspace --all-features --all-targets -- -D warnings
cargo fmt --all --check
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps
```

Integration tests run against real Aurora and RDS databases; see `test/integration` and the
[integration test guide](https://aws.github.io/aws-advanced-wrapper-docs/rust/development-guide/integration-tests).

## Releases

See [Maintenance.md](Maintenance.md) for the release schedule, versioning, and maintenance
policy.

## Security

See [CONTRIBUTING](CONTRIBUTING.md#security-issue-notifications) for more information.

## License

This project is licensed under the Apache-2.0 License.
