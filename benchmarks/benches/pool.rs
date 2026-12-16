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

//! Pooled checkout against a live Postgres database.
//!
//! Needs `BENCH_PG_URL`; skipped when it is unset.

mod support;

use std::hint::black_box;
use std::sync::Arc;
use std::time::Duration;

use aws_advanced_rust_wrapper_deadpool_sqlx_postgres::AwsSqlxPgPoolConfig;
use aws_advanced_rust_wrapper_deadpool_tokio_postgres::AwsPostgresPoolConfig;
use aws_advanced_rust_wrapper_tokio_postgres::{
    App, AwsGenericClient, PoolSizing, TokioDriverDialect, connect_with_profile, pooled_profile,
};
use criterion::{Criterion, criterion_group, criterion_main};
use deadpool_postgres::{Config, Runtime as PoolRuntime};
use tokio_postgres::NoTls;

const PROFILE: &str = "bench-pooled";

/// Checkout, one `SELECT 1` and return through the wrapper's internal pool
/// (`pooled_profile`) and the external `aws-advanced-rust-wrapper-deadpool-*` pools, against
/// `deadpool_postgres_raw`.
fn checkout(c: &mut Criterion) {
    let Some(url) = support::live_url("BENCH_PG_URL") else {
        return;
    };
    let rt = support::live_runtime();

    let mut config = Config::new();
    config.url = Some(url.clone());
    let raw_pool = config
        .create_pool(Some(PoolRuntime::Tokio1), NoTls)
        .expect("create deadpool-postgres pool from BENCH_PG_URL");

    let mut app = App::<TokioDriverDialect<NoTls>>::new();
    app.add_or_replace_profile(
        pooled_profile(PROFILE, PoolSizing::default(), "bench", NoTls)
            .expect("build pooled profile"),
    );

    let mut group = c.benchmark_group("pool/checkout");
    group
        .sample_size(20)
        .measurement_time(Duration::from_secs(15))
        .warm_up_time(Duration::from_secs(3));
    group.bench_function("deadpool_postgres_raw", |b| {
        b.to_async(&rt).iter(|| async {
            let client = raw_pool.get().await.unwrap();
            black_box(
                client
                    .query_one("SELECT 1", &[])
                    .await
                    .unwrap()
                    .get::<_, i32>(0),
            )
        })
    });
    group.bench_function("aws_deadpool_internal", |b| {
        b.to_async(&rt).iter(|| async {
            let mut client = connect_with_profile(&app, &url, NoTls, PROFILE)
                .await
                .unwrap();
            black_box(
                client
                    .query_one("SELECT 1", &[])
                    .await
                    .unwrap()
                    .get::<_, i32>(0),
            )
        })
    });
    let aws_pool = AwsPostgresPoolConfig::new(url.clone(), NoTls, Arc::new(App::new()))
        .build()
        .expect("build aws-advanced-rust-wrapper-deadpool-tokio-postgres pool");
    group.bench_function("aws_advanced_rust_wrapper_deadpool_tokio_postgres", |b| {
        b.to_async(&rt).iter(|| async {
            let mut client = aws_pool.get().await.unwrap();
            black_box(
                client
                    .query_one("SELECT 1", &[])
                    .await
                    .unwrap()
                    .get::<_, i32>(0),
            )
        })
    });
    let aws_sqlx_pool = AwsSqlxPgPoolConfig::new(
        url.clone(),
        Arc::new(aws_advanced_rust_wrapper_sqlx_postgres::App::new()),
    )
    .build()
    .expect("build aws-advanced-rust-wrapper-deadpool-sqlx-postgres pool");
    group.bench_function("deadpool_aws_sqlx_pg", |b| {
        b.to_async(&rt).iter(|| async {
            let mut conn = aws_sqlx_pool.get().await.unwrap();
            black_box(
                sqlx::query_scalar::<_, i32>("SELECT 1")
                    .fetch_one(&mut *conn)
                    .await
                    .unwrap(),
            )
        })
    });
    group.finish();
}

criterion_group! {
    name = benches;
    config = support::criterion();
    targets = checkout
}
criterion_main!(benches);
