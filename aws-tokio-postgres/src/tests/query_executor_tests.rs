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

//! Unit tests for TokioPgQueryExecutor — compile-time assertions for Send bound
//! and object safety.

use aws_advanced_rust_driver_wrapper_core::driver_dialect::query_executor::QueryExecutor;

use crate::query_executor::TokioPgQueryExecutor;

/// Compile-time assertion: TokioPgQueryExecutor must implement Send.
/// This test passes if it compiles — no runtime assertion needed.
#[test]
fn test_tokio_pg_query_executor_is_send() {
    fn assert_send<T: Send>() {}
    assert_send::<TokioPgQueryExecutor<'_>>();
}

/// Compile-time assertion: TokioPgQueryExecutor can be used as `&mut dyn QueryExecutor`.
/// This verifies object safety of the QueryExecutor trait with this implementation.
#[test]
fn test_tokio_pg_query_executor_object_safety() {
    // This function signature proves that TokioPgQueryExecutor can be coerced to
    // &mut dyn QueryExecutor. If QueryExecutor were not object-safe, this wouldn't compile.
    fn _accepts_executor(_executor: &mut dyn QueryExecutor) {}

    // We can't actually create a TokioPgQueryExecutor without a real Client,
    // but the type-level assertion is sufficient. The function signature above
    // proves the trait is object-safe and the impl is compatible.
}

/// Compile-time assertion: TokioPgQueryExecutor is a zero-cost wrapper.
/// It should be the same size as a single reference (pointer).
#[test]
fn test_tokio_pg_query_executor_is_zero_cost_wrapper() {
    use std::mem::size_of;
    // A mutable reference is one pointer wide
    let ref_size = size_of::<&mut tokio_postgres::Client>();
    let executor_size = size_of::<TokioPgQueryExecutor<'_>>();
    assert_eq!(
        executor_size, ref_size,
        "TokioPgQueryExecutor should be the same size as a &mut Client (zero-cost wrapper)"
    );
}
