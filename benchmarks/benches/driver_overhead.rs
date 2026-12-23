// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License").
// You may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#![forbid(unsafe_code)]

//! Wrapper overhead over each upstream driver against a live database.
//!
//! Needs `BENCH_PG_URL` and `BENCH_MYSQL_URL`; a group whose URL is unset is
//! skipped.

mod support;

use std::hint::black_box;
use std::time::{Duration, Instant};

use aws_advanced_rust_wrapper_core::database_dialect::dialect_manager::reset_endpoint_cache;
use aws_advanced_rust_wrapper_sqlx_mysql::{AwsMySqlConnection, SqlxMySqlDriverDialect};
use aws_advanced_rust_wrapper_sqlx_postgres::{AwsPgConnection, SqlxPgDriverDialect};
use aws_advanced_rust_wrapper_tokio_postgres::{
    App, AwsClient, AwsGenericClient, TokioDriverDialect,
};
use criterion::measurement::WallTime;
use criterion::{Bencher, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use sqlx::{Connection, MySqlConnection, PgConnection};
use tokio::runtime::Runtime;
use tokio_postgres::NoTls;

const ROWS: [i32; 3] = [1, 100, 1000];

/// The operations every driver variant runs, so each group compares like with
/// like.
trait Target {
    async fn select_1(&mut self);
    async fn param_query(&mut self);
    async fn fetch_rows(&mut self, rows: i32);
    async fn transaction(&mut self);
}

impl Target for tokio_postgres::Client {
    async fn select_1(&mut self) {
        black_box(
            self.query_one("SELECT 1", &[])
                .await
                .unwrap()
                .get::<_, i32>(0),
        );
    }
    async fn param_query(&mut self) {
        let row = self
            .query_one("SELECT $1::int4 + 1", &[&41i32])
            .await
            .unwrap();
        black_box(row.get::<_, i32>(0));
    }
    async fn fetch_rows(&mut self, rows: i32) {
        let sql = "SELECT generate_series(1, $1::int4)";
        black_box(self.query(sql, &[&rows]).await.unwrap().len());
    }
    async fn transaction(&mut self) {
        let tx = self.transaction().await.unwrap();
        black_box(
            tx.query_one("SELECT 1", &[])
                .await
                .unwrap()
                .get::<_, i32>(0),
        );
        tx.commit().await.unwrap();
    }
}

impl Target for AwsClient<NoTls> {
    async fn select_1(&mut self) {
        black_box(
            self.query_one("SELECT 1", &[])
                .await
                .unwrap()
                .get::<_, i32>(0),
        );
    }
    async fn param_query(&mut self) {
        let row = self
            .query_one("SELECT $1::int4 + 1", &[&41i32])
            .await
            .unwrap();
        black_box(row.get::<_, i32>(0));
    }
    async fn fetch_rows(&mut self, rows: i32) {
        let sql = "SELECT generate_series(1, $1::int4)";
        black_box(self.query(sql, &[&rows]).await.unwrap().len());
    }
    async fn transaction(&mut self) {
        let mut tx = AwsClient::transaction(self).await.unwrap();
        black_box(
            tx.query_one("SELECT 1", &[])
                .await
                .unwrap()
                .get::<_, i32>(0),
        );
        tx.commit().await.unwrap();
    }
}

macro_rules! sqlx_target {
    ($ty:ty, $int:ty, $param_sql:expr, $rows_sql:expr $(, $deref:tt)?) => {
        impl Target for $ty {
            async fn select_1(&mut self) {
                let q = sqlx::query_scalar::<_, $int>("SELECT 1");
                black_box(q.fetch_one(&mut *self).await.unwrap());
            }
            async fn param_query(&mut self) {
                let q = sqlx::query_scalar::<_, $int>($param_sql).bind(41 as $int);
                black_box(q.fetch_one(&mut *self).await.unwrap());
            }
            async fn fetch_rows(&mut self, rows: i32) {
                let q = sqlx::query($rows_sql).bind(rows);
                black_box(q.fetch_all(&mut *self).await.unwrap().len());
            }
            async fn transaction(&mut self) {
                let mut tx = self.begin().await.unwrap();
                let q = sqlx::query_scalar::<_, $int>("SELECT 1");
                black_box(q.fetch_one(&mut $($deref)? tx).await.unwrap());
                tx.commit().await.unwrap();
            }
        }
    };
}

const PG_PARAM: &str = "SELECT $1::int4 + 1";
const PG_ROWS: &str = "SELECT generate_series(1, $1::int4)";
const MYSQL_PARAM: &str = "SELECT CAST(? AS SIGNED) + 1";
const MYSQL_ROWS: &str =
    "WITH RECURSIVE s (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < ?) SELECT n FROM s";

// sqlx's own `Transaction` executes through its connection, hence the `*`.
sqlx_target!(PgConnection, i32, PG_PARAM, PG_ROWS, *);
sqlx_target!(AwsPgConnection, i32, PG_PARAM, PG_ROWS);
sqlx_target!(MySqlConnection, i64, MYSQL_PARAM, MYSQL_ROWS, *);
sqlx_target!(AwsMySqlConnection, i64, MYSQL_PARAM, MYSQL_ROWS);

/// Times `iters` sequential calls of `op` on one open connection.
fn timed<T>(
    b: &mut Bencher<'_, WallTime>,
    rt: &Runtime,
    target: &mut T,
    mut op: impl AsyncFnMut(&mut T),
) {
    b.iter_custom(|iters| {
        rt.block_on(async {
            let start = Instant::now();
            for _ in 0..iters {
                op(target).await;
            }
            start.elapsed()
        })
    });
}

/// Registers `select_1`, `param_query`, `fetch_rows` and `transaction` for one
/// driver: `raw` is the upstream driver, the wrapper runs with an empty plugin
/// list, with the default plugins, and with `auto_read_write_splitting` added.
fn query_groups<R: Target, W: Target>(
    c: &mut Criterion,
    rt: &Runtime,
    prefix: &str,
    raw: &mut R,
    no_plugins: &mut W,
    default: &mut W,
    auto_rw: &mut W,
) {
    let mut group = c.benchmark_group(format!("{prefix}/select_1"));
    group.bench_function("raw", |b| timed(b, rt, raw, async |t| t.select_1().await));
    group.bench_function("wrapper_no_plugins", |b| {
        timed(b, rt, no_plugins, async |t| t.select_1().await)
    });
    group.bench_function("wrapper_default", |b| {
        timed(b, rt, default, async |t| t.select_1().await)
    });
    group.bench_function("wrapper_auto_rw", |b| {
        timed(b, rt, auto_rw, async |t| t.select_1().await)
    });
    group.finish();

    let mut group = c.benchmark_group(format!("{prefix}/param_query"));
    group.bench_function("raw", |b| {
        timed(b, rt, raw, async |t| t.param_query().await)
    });
    group.bench_function("wrapper_no_plugins", |b| {
        timed(b, rt, no_plugins, async |t| t.param_query().await)
    });
    group.bench_function("wrapper_default", |b| {
        timed(b, rt, default, async |t| t.param_query().await)
    });
    group.bench_function("wrapper_auto_rw", |b| {
        timed(b, rt, auto_rw, async |t| t.param_query().await)
    });
    group.finish();

    let mut group = c.benchmark_group(format!("{prefix}/fetch_rows"));
    for rows in ROWS {
        group.throughput(Throughput::Elements(rows as u64));
        group.bench_function(BenchmarkId::new("raw", rows), |b| {
            timed(b, rt, raw, async |t| t.fetch_rows(rows).await)
        });
        group.bench_function(BenchmarkId::new("wrapper_no_plugins", rows), |b| {
            timed(b, rt, no_plugins, async |t| t.fetch_rows(rows).await)
        });
        group.bench_function(BenchmarkId::new("wrapper_default", rows), |b| {
            timed(b, rt, default, async |t| t.fetch_rows(rows).await)
        });
    }
    group.finish();

    let mut group = c.benchmark_group(format!("{prefix}/transaction"));
    group.bench_function("raw", |b| {
        timed(b, rt, raw, async |t| t.transaction().await)
    });
    group.bench_function("wrapper_default", |b| {
        timed(b, rt, default, async |t| t.transaction().await)
    });
    group.bench_function("wrapper_auto_rw", |b| {
        timed(b, rt, auto_rw, async |t| t.transaction().await)
    });
    group.finish();
}

async fn tokio_raw(url: &str) -> tokio_postgres::Client {
    let (client, connection) = tokio_postgres::connect(url, NoTls)
        .await
        .expect("connect tokio-postgres with BENCH_PG_URL");
    tokio::spawn(connection);
    client
}

fn no_plugins(url: &str) -> String {
    support::with_param(url, "wrapper_plugins", "")
}

fn auto_rw(url: &str) -> String {
    support::with_param(
        url,
        "wrapper_plugins",
        "initial_connection,sql_parser,auto_read_write_splitting,failover",
    )
}

/// `AwsClient` against `tokio_postgres::Client`, baseline `raw`.
fn pg_tokio(c: &mut Criterion) {
    let Some(url) = support::live_url("BENCH_PG_URL") else {
        return;
    };
    let rt = support::live_runtime();
    let app = App::<TokioDriverDialect<NoTls>>::new();
    let (mut raw, mut bare, mut default, mut rw) = rt.block_on(async {
        (
            tokio_raw(&url).await,
            aws_advanced_rust_wrapper_tokio_postgres::connect(&app, &no_plugins(&url), NoTls)
                .await
                .unwrap(),
            aws_advanced_rust_wrapper_tokio_postgres::connect(&app, &url, NoTls)
                .await
                .unwrap(),
            aws_advanced_rust_wrapper_tokio_postgres::connect(&app, &auto_rw(&url), NoTls)
                .await
                .unwrap(),
        )
    });
    query_groups(
        c,
        &rt,
        "pg_tokio",
        &mut raw,
        &mut bare,
        &mut default,
        &mut rw,
    );
}

/// `AwsPgConnection` against `sqlx::PgConnection`, baseline `raw`.
fn pg_sqlx(c: &mut Criterion) {
    let Some(url) = support::live_url("BENCH_PG_URL") else {
        return;
    };
    let rt = support::live_runtime();
    let app = aws_advanced_rust_wrapper_sqlx_postgres::App::<SqlxPgDriverDialect>::new();
    let (mut raw, mut bare, mut default, mut rw) = rt.block_on(async {
        (
            PgConnection::connect(&url)
                .await
                .expect("connect sqlx-postgres"),
            AwsPgConnection::connect(&app, &no_plugins(&url))
                .await
                .unwrap(),
            AwsPgConnection::connect(&app, &url)
                .await
                .expect("connect wrapper sqlx-postgres"),
            AwsPgConnection::connect(&app, &auto_rw(&url))
                .await
                .unwrap(),
        )
    });
    query_groups(
        c,
        &rt,
        "pg_sqlx",
        &mut raw,
        &mut bare,
        &mut default,
        &mut rw,
    );
}

/// `AwsMySqlConnection` against `sqlx::MySqlConnection`, baseline `raw`.
fn mysql_sqlx(c: &mut Criterion) {
    let Some(url) = support::live_url("BENCH_MYSQL_URL") else {
        return;
    };
    let rt = support::live_runtime();
    let app = aws_advanced_rust_wrapper_sqlx_mysql::App::<SqlxMySqlDriverDialect>::new();
    let (mut raw, mut bare, mut default, mut rw) = rt.block_on(async {
        (
            MySqlConnection::connect(&url)
                .await
                .expect("connect sqlx-mysql"),
            AwsMySqlConnection::connect(&app, &no_plugins(&url))
                .await
                .unwrap(),
            AwsMySqlConnection::connect(&app, &url)
                .await
                .expect("connect wrapper sqlx-mysql"),
            AwsMySqlConnection::connect(&app, &auto_rw(&url))
                .await
                .unwrap(),
        )
    });
    query_groups(
        c,
        &rt,
        "mysql_sqlx",
        &mut raw,
        &mut bare,
        &mut default,
        &mut rw,
    );
}

/// Few, long samples: each iteration opens a real connection.
fn connect_group<'a>(c: &'a mut Criterion, name: &str) -> criterion::BenchmarkGroup<'a, WallTime> {
    let mut group = c.benchmark_group(name);
    group
        .sample_size(10)
        .measurement_time(Duration::from_secs(20))
        .warm_up_time(Duration::from_secs(3));
    group
}

/// Connection open end to end, wrapper against `raw`. `wrapper_default` reuses
/// the cached dialect; `wrapper_dialect_detected` clears the cache first, so it
/// includes dialect detection.
fn connect(c: &mut Criterion) {
    if let Some(url) = support::live_url("BENCH_PG_URL") {
        let rt = support::live_runtime();

        let app = App::<TokioDriverDialect<NoTls>>::new();
        let mut group = connect_group(c, "connect/pg_tokio");
        group.bench_function("raw", |b| b.to_async(&rt).iter(|| tokio_raw(&url)));
        group.bench_function("wrapper_default", |b| {
            b.to_async(&rt).iter(|| async {
                aws_advanced_rust_wrapper_tokio_postgres::connect(&app, &url, NoTls)
                    .await
                    .unwrap()
            })
        });
        group.bench_function("wrapper_dialect_detected", |b| {
            b.iter_custom(|iters| {
                let mut total = Duration::ZERO;
                for _ in 0..iters {
                    reset_endpoint_cache();
                    let start = Instant::now();
                    let client = rt
                        .block_on(aws_advanced_rust_wrapper_tokio_postgres::connect(
                            &app, &url, NoTls,
                        ))
                        .unwrap();
                    total += start.elapsed();
                    drop(black_box(client));
                }
                total
            })
        });
        group.finish();

        let app = aws_advanced_rust_wrapper_sqlx_postgres::App::<SqlxPgDriverDialect>::new();
        let mut group = connect_group(c, "connect/pg_sqlx");
        group.bench_function("raw", |b| {
            b.to_async(&rt)
                .iter(|| async { PgConnection::connect(&url).await.unwrap() })
        });
        group.bench_function("wrapper_default", |b| {
            b.to_async(&rt)
                .iter(|| async { AwsPgConnection::connect(&app, &url).await.unwrap() })
        });
        group.finish();
    }

    if let Some(url) = support::live_url("BENCH_MYSQL_URL") {
        let rt = support::live_runtime();
        let app = aws_advanced_rust_wrapper_sqlx_mysql::App::<SqlxMySqlDriverDialect>::new();
        let mut group = connect_group(c, "connect/mysql_sqlx");
        group.bench_function("raw", |b| {
            b.to_async(&rt)
                .iter(|| async { MySqlConnection::connect(&url).await.unwrap() })
        });
        group.bench_function("wrapper_default", |b| {
            b.to_async(&rt)
                .iter(|| async { AwsMySqlConnection::connect(&app, &url).await.unwrap() })
        });
        group.finish();
    }
}

criterion_group! {
    name = benches;
    config = support::criterion();
    targets = pg_tokio, pg_sqlx, mysql_sqlx, connect
}
criterion_main!(benches);
