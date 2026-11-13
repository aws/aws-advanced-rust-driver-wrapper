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

//! RDS endpoint classification, run on every connect and failover decision.

mod support;

use std::hint::black_box;

use aws_advanced_rust_driver_wrapper_core::{
    get_rds_cluster_id, get_rds_region, identify_rds_type,
};
use criterion::{Criterion, criterion_group, criterion_main};

const CLUSTER: &str = "my-cluster.cluster-xyz123abc.us-east-1.rds.amazonaws.com";
const INSTANCE: &str = "my-instance-1.xyz123abc.us-east-1.rds.amazonaws.com";
const NON_RDS: &str = "db.example.internal";

/// `identify_rds_type` with its pattern cache warm.
fn identify(c: &mut Criterion) {
    let mut group = c.benchmark_group("rds/identify");
    for (id, host) in [
        ("cluster", CLUSTER),
        ("instance", INSTANCE),
        ("non_rds", NON_RDS),
    ] {
        let host = host.to_string();
        group.bench_function(id, |b| b.iter(|| identify_rds_type(black_box(&host))));
    }
    group.finish();
}

/// `get_rds_cluster_id` and `get_rds_region` on a cluster endpoint.
fn extract(c: &mut Criterion) {
    let host = CLUSTER.to_string();
    let mut group = c.benchmark_group("rds");
    group.bench_function("cluster_id", |b| {
        b.iter(|| get_rds_cluster_id(black_box(&host)))
    });
    group.bench_function("region", |b| b.iter(|| get_rds_region(black_box(&host))));
    group.finish();
}

criterion_group! {
    name = benches;
    config = support::criterion();
    targets = identify, extract
}
criterion_main!(benches);
