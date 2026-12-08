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

//! IAM authentication token generation.

mod support;

use std::hint::black_box;

use aws_advanced_rust_driver_wrapper_core::plugins::iam::iam_token_utility::generate_rds_iam_token;
use aws_advanced_rust_driver_wrapper_core::{Credentials, SharedCredentialsProvider};
use criterion::{Criterion, criterion_group, criterion_main};

/// `generate_rds_iam_token`: SigV4 presigning with fixed credentials, no
/// network.
fn iam_token(c: &mut Criterion) {
    let rt = support::offline_runtime();
    let provider = SharedCredentialsProvider::new(Credentials::new(
        "AKIDEXAMPLE",
        "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        None,
        None,
        "bench",
    ));
    let host = "my-cluster.cluster-xyz123abc.us-east-1.rds.amazonaws.com".to_string();
    c.bench_function("auth/iam_token/sign", |b| {
        b.to_async(&rt).iter(|| async {
            generate_rds_iam_token(&provider, "us-east-1", black_box(&host), 5432, "app")
                .await
                .unwrap()
        })
    });
}

criterion_group! {
    name = benches;
    config = support::criterion();
    targets = iam_token
}
criterion_main!(benches);
