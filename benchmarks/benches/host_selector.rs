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

//! Host selection strategies, run when a plugin picks a reader or writer.

mod support;

use std::hint::black_box;

use aws_advanced_rust_driver_wrapper_core::host_info::{HostRole, HostSpec};
use aws_advanced_rust_driver_wrapper_core::{
    HostSelector, Properties, STRATEGY_HIGHEST_WEIGHT, STRATEGY_RANDOM, STRATEGY_ROUND_ROBIN,
    STRATEGY_WEIGHTED_RANDOM,
};
use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};

fn readers(count: usize) -> Vec<HostSpec> {
    (0..count)
        .map(|i| {
            HostSpec::new(
                format!("instance-{i}"),
                format!("instance-{i}.xyz123abc.us-east-1.rds.amazonaws.com"),
                5432,
                HostRole::Reader,
                (i % 5) as i64 + 1,
            )
        })
        .collect()
}

/// `HostSelector::get_host` for a reader across 3, 16 and 64 hosts.
fn get_host(c: &mut Criterion) {
    let props = Properties::new();
    let mut group = c.benchmark_group("host_selector");
    for (id, strategy) in [
        ("random", STRATEGY_RANDOM),
        ("round_robin", STRATEGY_ROUND_ROBIN),
        ("weighted_random", STRATEGY_WEIGHTED_RANDOM),
        ("highest_weight", STRATEGY_HIGHEST_WEIGHT),
    ] {
        let selector = HostSelector::from_strategy_name(strategy).unwrap();
        for count in [3, 16, 64] {
            let hosts = readers(count);
            group.bench_with_input(BenchmarkId::new(id, count), &hosts, |b, hosts| {
                b.iter(|| {
                    selector
                        .get_host(black_box(hosts), Some(HostRole::Reader), &props)
                        .unwrap()
                })
            });
        }
    }
    group.finish();
}

criterion_group! {
    name = benches;
    config = support::criterion();
    targets = get_host
}
criterion_main!(benches);
