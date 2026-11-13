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

//! Plugin pipeline dispatch and chain construction, against the mock dialect.

mod support;

use std::hint::black_box;

use aws_advanced_rust_wrapper_core::Error;
use aws_advanced_rust_wrapper_core::bench_internals;
use aws_advanced_rust_wrapper_core::db_method::{self, DBMethod};
use aws_advanced_rust_wrapper_core::{build_plugin_chain, run_execute};
use criterion::{Criterion, criterion_group, criterion_main};
use support::mock::{BenchDialect, BenchWrapper, Fixture};

const SQL: &str = "SELECT id, name FROM users WHERE id = $1";
const DEFAULT_SQL_PARSER: &str = "initial_connection,failover,sql_parser";
const WRITE_SQL: &str = "UPDATE users SET name = $2 WHERE id = $1";
const AUTO_RW: &str = "initial_connection,sql_parser,auto_read_write_splitting,failover";

async fn terminal(wrapper: BenchWrapper) -> (BenchWrapper, Result<u64, Error>) {
    (wrapper, Ok(black_box(1)))
}

/// `run_execute` per call, including the per-call context, against `direct`:
/// the same terminal closure without the pipeline.
fn execute(c: &mut Criterion) {
    let rt = support::offline_runtime();
    let method = DBMethod::new(db_method::QUERY, false, false, false, false);
    let mut group = c.benchmark_group("pipeline/execute");

    group.bench_function("direct", |b| {
        b.to_async(&rt)
            .iter(|| async { terminal(black_box(BenchWrapper::new())).await.1 })
    });

    let cases = [
        ("no_plugins", Some(""), SQL),
        ("default", None, SQL),
        ("default_sql_parser", Some(DEFAULT_SQL_PARSER), SQL),
    ];
    for (id, plugins, sql) in cases {
        let fixture = Fixture::new(plugins);
        fixture.install_connection(&rt);
        group.bench_function(id, |b| {
            b.to_async(&rt).iter(|| async {
                let ctx = fixture.ctx().with_sql(black_box(sql));
                run_execute(fixture.plugins(), &ctx, &method, terminal).await
            })
        });
    }
    group.finish();
}

/// `run_execute` through `auto_read_write_splitting` on a writer with two
/// readers. `read` and `write` stay on a host of the right role after the
/// first call; `alternate` switches every call, reusing the parked
/// connection to the other role.
fn execute_auto_rw(c: &mut Criterion) {
    let rt = support::offline_runtime();
    let method = DBMethod::new(db_method::QUERY, false, false, false, false);
    let mut group = c.benchmark_group("pipeline/execute/auto_rw");
    for (id, sqls) in [
        ("read", [SQL, SQL]),
        ("write", [WRITE_SQL, WRITE_SQL]),
        ("alternate", [SQL, WRITE_SQL]),
    ] {
        let fixture = Fixture::new(Some(AUTO_RW)).with_readers(2);
        fixture.install_connection(&rt);
        let mut call = 0usize;
        group.bench_function(id, |b| {
            b.to_async(&rt).iter(|| {
                call += 1;
                let sql = sqls[call % 2];
                let fixture = &fixture;
                let method = &method;
                async move {
                    let ctx = fixture.ctx().with_sql(black_box(sql));
                    run_execute(fixture.plugins(), &ctx, method, terminal).await
                }
            })
        });
    }
    group.finish();
}

/// `run_open` through the chain to the mock dialect; `wrapper_dialect` is
/// pinned so every iteration takes the same path.
fn open(c: &mut Criterion) {
    let rt = support::offline_runtime();
    let mut group = c.benchmark_group("pipeline/open");
    for (id, plugins) in [
        ("no_plugins", Some("")),
        ("default", None),
        ("auto_rw", Some(AUTO_RW)),
    ] {
        let fixture = Fixture::new(plugins);
        group.bench_function(id, |b| {
            b.to_async(&rt).iter(|| async {
                let ctx = fixture.ctx();
                bench_internals::run_open(fixture.plugins(), fixture.host(), &ctx)
                    .await
                    .unwrap()
            })
        });
    }
    group.finish();
}

/// `build_plugin_chain`, run once per new connection.
fn build_chain(c: &mut Criterion) {
    let mut group = c.benchmark_group("pipeline/build_chain");
    for (id, plugins) in [
        ("default", None),
        ("default_sql_parser", Some(DEFAULT_SQL_PARSER)),
        ("auto_rw", Some(AUTO_RW)),
    ] {
        let props = Fixture::props_for(plugins);
        let methods = support::mock::NETWORK_BOUND_METHODS;
        group.bench_function(id, |b| {
            b.iter(|| build_plugin_chain::<BenchDialect>(black_box(&props), None, methods).unwrap())
        });
    }
    group.finish();
}

criterion_group! {
    name = benches;
    config = support::criterion();
    targets = execute, execute_auto_rw, open, build_chain
}
criterion_main!(benches);
