# Benchmarks

This crate measures the cost the wrapper adds on top of the upstream drivers (tokio-postgres, sqlx-postgres and sqlx-mysql), and the cost of the wrapper's own per-call and per-connection code.
The benchmarks use [criterion](https://criterion-rs.github.io/book/) and are not published.

## Run the offline benchmarks

The offline benchmarks need no database.
A mock driver dialect stands in for the database, so every other part of the plugin pipeline runs its real code.

```bash
cargo bench -p aws-wrapper-benchmarks
```

To include the IAM token and KMS encryption benchmarks, enable their features:

```bash
cargo bench -p aws-wrapper-benchmarks --all-features
```

To run a subset, pass a regular expression that matches benchmark ids:

```bash
cargo bench -p aws-wrapper-benchmarks -- 'pipeline/execute'
```

Add `--quick` after `--` for a fast run with lower precision.

## Run the live benchmarks

The live benchmarks connect to a real database.
Set the connection URLs before you run them:

| Variable | Used by | Example |
| --- | --- | --- |
| `BENCH_PG_URL` | `pg_tokio/*`, `pg_sqlx/*`, `connect/pg_*`, `pool/*` | `postgresql://postgres:<password>@127.0.0.1:5432/postgres?sslmode=disable` |
| `BENCH_MYSQL_URL` | `mysql_sqlx/*`, `connect/mysql_sqlx` | `mysql://root:<password>@127.0.0.1:3306/bench?ssl-mode=disabled` |
| `BENCH_REQUIRE_LIVE` | every live benchmark | `1` |

The raw driver and the wrapper connect with the same URL, so put the TLS mode in the URL and keep it explicit.
When a URL is unset, its benchmarks are skipped with a message on stderr.
Set `BENCH_REQUIRE_LIVE=1` to make a missing URL panic instead, so a run cannot pass without measuring anything.

To start local databases for a run:

```bash
docker run -d --rm --name bench-pg -p 127.0.0.1:5432:5432 -e POSTGRES_PASSWORD=<password> postgres:16
docker run -d --rm --name bench-mysql -p 127.0.0.1:3306:3306 \
  -e MYSQL_ROOT_PASSWORD=<password> -e MYSQL_DATABASE=bench mysql:8.0

export BENCH_PG_URL='postgresql://postgres:<password>@127.0.0.1:5432/postgres?sslmode=disable'
export BENCH_MYSQL_URL='mysql://root:<password>@127.0.0.1:3306/bench?ssl-mode=disabled'
export BENCH_REQUIRE_LIVE=1
cargo bench -p aws-wrapper-benchmarks --bench driver_overhead --bench pool
```

Remove the containers with `docker stop bench-pg bench-mysql` when you are done.

## What each group measures

Read an overhead claim as the difference between the wrapper id and the baseline id in the same group.

| Group | Code path | Baseline |
| --- | --- | --- |
| `pipeline/execute/*` | `run_execute` per call through the plugin chain, including the per-call pipeline context | `direct`, the same closure without the pipeline |
| `pipeline/execute/auto_rw/*` | `run_execute` through `auto_read_write_splitting` on a writer with two readers: `read` and `write` stay on a host of the matching role, `alternate` switches to the parked connection of the other role on every call | `pipeline/execute/default` |
| `pipeline/open/*` | `run_open` through the chain to the mock dialect, with `wrapper_dialect` pinned | none |
| `pipeline/build_chain/*` | `build_plugin_chain`, run once per connection | none |
| `sql/analyze/*/{pg,mysql}` | `analyze_sql` for one statement shape and dialect | none |
| `sql/method/does_open_transaction` | transaction detection after an execute | none |
| `rds/identify/*`, `rds/cluster_id`, `rds/region` | RDS endpoint classification | none |
| `url/parse/*` | each driver's connection-string parser | none |
| `url/redact/*` | URL redaction before logging | none |
| `host_selector/*/{3,16,64}` | `HostSelector::get_host` per strategy and host count | none |
| `storage/get/hit/*`, `storage/get/miss`, `storage/set`, `storage/sliding/*` | `StorageService` and `SlidingExpirationCache` reads and writes; `events_on` publishes the data-access event | none |
| `auth/iam_token/sign` | IAM token signing with fixed credentials, no network (feature `iam`) | none |
| `kms/{encrypt,decrypt}/*` | column encryption with random local keys, no KMS calls (feature `kms`) | none |
| `{pg_tokio,pg_sqlx,mysql_sqlx}/{select_1,param_query,fetch_rows,transaction}/*` | one query or transaction on an open connection | `raw`, the upstream driver |
| `connect/*` | opening a connection end to end; `connect/pg_tokio/wrapper_dialect_detected` clears the dialect cache before each connect | `raw` |
| `pool/checkout/*` | pooled checkout, one `SELECT 1`, and return, through the internal pool and the `aws-advanced-rust-wrapper-deadpool-tokio-postgres` and `aws-advanced-rust-wrapper-deadpool-sqlx-postgres` pools | `deadpool_postgres_raw` |

In the live query groups, `wrapper_no_plugins` sets `wrapper_plugins=`, `wrapper_default` uses the default plugins, and `wrapper_auto_rw` adds `sql_parser` and `auto_read_write_splitting` to them.
The live databases are single hosts, so `wrapper_auto_rw` measures routing that never switches.

## Metrics criterion reports

For each benchmark id, criterion reports:

- The time per iteration as mean, median, standard deviation and median absolute deviation (MAD).
- A 95% bootstrap confidence interval for the mean and the slope estimate.
- Outliers found by the Tukey fences.
- Throughput in elements or bytes per second where a group sets it (`fetch_rows`, `kms`).
- The change against the previous or a named baseline, with its p-value.

A change counts as significant when its p-value is below 0.05 and its size is over the 1% noise threshold.
The HTML report is written to `target/criterion/report/index.html`.

## Compare two refs

Results from different machines, or from different runs on shared CI runners, are not comparable.
Run both refs on the same machine, one after the other:

```bash
git checkout main
cargo bench -p aws-wrapper-benchmarks -- --save-baseline main

git checkout my-branch
cargo bench -p aws-wrapper-benchmarks -- --baseline main
```

The second run reports each id's change against `main`.

## Run in CI

The `Benchmarks` workflow runs every benchmark against `postgres:16` and `mysql:8.0` service containers.
Start it from the Actions tab; the `filter` input takes a regular expression and `quick` turns on `--quick`.
The workflow uploads `target/criterion` and the `--output-format bencher` text as artifacts.
It is not a merge gate.
