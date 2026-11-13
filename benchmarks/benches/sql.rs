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

//! SQL analysis used by the `sqlParser` plugin and transaction tracking.

mod support;

use std::hint::black_box;

use aws_advanced_rust_driver_wrapper_core::db_method::{self, DBMethod};
use aws_advanced_rust_driver_wrapper_core::driver_dialect::DatabaseFamily;
use aws_advanced_rust_driver_wrapper_core::{analyze_sql, does_open_transaction};
use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};

/// `(id, Postgres SQL, MySQL SQL)`.
const STATEMENTS: &[(&str, &str, &str)] = &[
    (
        "select",
        "SELECT id, name FROM users WHERE id = $1",
        "SELECT id, name FROM users WHERE id = ?",
    ),
    (
        "insert",
        "INSERT INTO users (name, email) VALUES ($1, $2) RETURNING id",
        "INSERT INTO users (name, email) VALUES (?, ?) ON DUPLICATE KEY UPDATE email = VALUES(email)",
    ),
    (
        "multi_statement",
        "BEGIN; UPDATE accounts SET balance = balance - 10 WHERE id = 1; COMMIT",
        "BEGIN; UPDATE accounts SET balance = balance - 10 WHERE id = 1; COMMIT",
    ),
    (
        "annotated",
        "/*@reader*/ SELECT id FROM orders WHERE customer_id = $1",
        "/*@reader*/ SELECT id FROM orders WHERE customer_id = ?",
    ),
];

/// `analyze_sql`, which parses the statement with the dialect's grammar.
fn analyze(c: &mut Criterion) {
    let mut group = c.benchmark_group("sql/analyze");
    for &(id, pg, mysql) in STATEMENTS {
        for (family, name, sql) in [
            (DatabaseFamily::Postgres, "pg", pg),
            (DatabaseFamily::Mysql, "mysql", mysql),
        ] {
            let sql = sql.to_string();
            group.bench_with_input(BenchmarkId::new(id, name), &sql, |b, sql| {
                b.iter(|| analyze_sql(black_box(sql), black_box(family)))
            });
        }
    }
    group.finish();
}

/// `does_open_transaction` on a raw `BEGIN`, run after every execute.
fn method(c: &mut Criterion) {
    let execute = vec![DBMethod::new(
        db_method::EXECUTE,
        false,
        false,
        false,
        false,
    )];
    let open = vec![DBMethod::new(db_method::BEGIN, false, false, false, false)];
    let sql = "BEGIN".to_string();
    let mut group = c.benchmark_group("sql/method");
    group.bench_function("does_open_transaction", |b| {
        b.iter(|| {
            does_open_transaction(
                black_box(db_method::EXECUTE),
                black_box(Some(sql.as_str())),
                black_box(true),
                &execute,
                &open,
            )
        })
    });
    // Needs `does_open_transaction_before_later_statements` exported from core:
    // group.bench_function("does_open_transaction_before_later_statements", |b| b.iter(|| does_open_transaction_before_later_statements(black_box(db_method::EXECUTE), black_box(Some("BEGIN; SELECT 1")), &execute)));
    group.finish();
}

criterion_group! {
    name = benches;
    config = support::criterion();
    targets = analyze, method
}
criterion_main!(benches);
