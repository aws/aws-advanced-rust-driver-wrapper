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

//! Connection-string parsing and redaction, run on every connect.

mod support;

use std::hint::black_box;

use aws_advanced_rust_wrapper_core::connection_props::{
    ConnectionStringParser, redact_connection_url,
};
use aws_advanced_rust_wrapper_sqlx_mysql::SqlxMySqlConnectionStringParser;
use aws_advanced_rust_wrapper_sqlx_postgres::SqlxPgConnectionStringParser;
use aws_advanced_rust_wrapper_tokio_postgres::TokioPgConnectionStringParser;
use criterion::measurement::WallTime;
use criterion::{BenchmarkGroup, Criterion, criterion_group, criterion_main};

const PG_KV: &str = "host=db.example.internal port=5432 user=app password=secret dbname=app \
                     sslmode=require wrapper_plugins=initial_connection,failover";
const PG_URL: &str = "postgresql://app:secret@db.example.internal:5432/app\
                      ?sslmode=require&wrapper_plugins=initial_connection,failover";
const MYSQL_URL: &str = "mysql://app:secret@db.example.internal:3306/app\
                         ?ssl-mode=REQUIRED&wrapper_plugins=initial_connection,failover";
const SECRET_URL: &str = "postgresql://db.example.internal:5432/app?wrapper_plugins=aws_secrets_manager\
                          &secrets_manager_secret_id=arn:aws:secretsmanager:us-east-1:123456789012:secret:app-db-AbCdEf";

fn run_parse<P: ConnectionStringParser>(
    group: &mut BenchmarkGroup<'_, WallTime>,
    id: &str,
    parser: P,
    input: &str,
) {
    let input = input.to_string();
    group.bench_function(id, |b| b.iter(|| parser.parse(black_box(&input)).unwrap()));
}

/// Each driver's `ConnectionStringParser::parse`.
fn parse(c: &mut Criterion) {
    let mut group = c.benchmark_group("url/parse");
    run_parse(&mut group, "tokio_pg", TokioPgConnectionStringParser, PG_KV);
    run_parse(&mut group, "sqlx_pg", SqlxPgConnectionStringParser, PG_URL);
    run_parse(
        &mut group,
        "sqlx_mysql",
        SqlxMySqlConnectionStringParser,
        MYSQL_URL,
    );
    group.finish();
}

/// `redact_connection_url`, run before a connection URL is logged.
fn redact(c: &mut Criterion) {
    let mut group = c.benchmark_group("url/redact");
    for (id, url) in [("password", PG_URL), ("secret_arn", SECRET_URL)] {
        let url = url.to_string();
        group.bench_function(id, |b| b.iter(|| redact_connection_url(black_box(&url))));
    }
    group.finish();
}

criterion_group! {
    name = benches;
    config = support::criterion();
    targets = parse, redact
}
criterion_main!(benches);
