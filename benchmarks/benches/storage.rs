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

//! Shared caches read on the connect and authentication paths.

mod support;

use std::hint::black_box;
use std::time::Duration;

use aws_advanced_rust_driver_wrapper_core::plugins::token_info::TokenInfo;
use aws_advanced_rust_driver_wrapper_core::storage::SlidingExpirationCache;
use aws_advanced_rust_driver_wrapper_core::{EventPublisher, StorageService};
use criterion::{BatchSize, Criterion, criterion_group, criterion_main};
use jiff::Timestamp;

const TTL: Duration = Duration::from_secs(600);
const KEY: &str = "db.example.internal:5432/app";

fn token() -> TokenInfo {
    TokenInfo::new("token", Timestamp::now() + Duration::from_secs(900))
}

/// `StorageService::get_token_info` on a hit, with and without the data-access
/// event, and on a miss, which returns before publishing.
fn get(c: &mut Criterion) {
    // A short drain interval keeps queued events from piling up during a run.
    let storage = StorageService::new(EventPublisher::with_message_interval(
        Duration::from_millis(100),
    ));
    storage.set_token_info(KEY.to_string(), token(), TTL);
    let mut group = c.benchmark_group("storage/get");
    let key = KEY.to_string();
    for (events, register) in [("events_on", true), ("events_off", false)] {
        group.bench_function(format!("hit/{events}"), |b| {
            b.iter(|| storage.get_token_info(black_box(&key), black_box(register)))
        });
    }
    let absent = "absent:5432/app".to_string();
    group.bench_function("miss", |b| {
        b.iter(|| storage.get_token_info(black_box(&absent), black_box(true)))
    });
    group.finish();
}

/// `StorageService::set_token_info` replacing an existing entry.
fn set(c: &mut Criterion) {
    let storage = StorageService::new(EventPublisher::new());
    c.bench_function("storage/set", |b| {
        b.iter_batched(
            || (KEY.to_string(), token()),
            |(key, value)| storage.set_token_info(key, value, TTL),
            BatchSize::SmallInput,
        )
    });
}

/// `SlidingExpirationCache` get on a hit, which also extends the entry, and
/// put.
fn sliding(c: &mut Criterion) {
    let cache: SlidingExpirationCache<String, String> = SlidingExpirationCache::new();
    cache.put(KEY.to_string(), "value".to_string(), TTL);
    let key = KEY.to_string();
    let mut group = c.benchmark_group("storage/sliding");
    group.bench_function("get_hit", |b| b.iter(|| cache.get(black_box(&key), TTL)));
    group.bench_function("put", |b| {
        b.iter_batched(
            || (KEY.to_string(), "value".to_string()),
            |(key, value)| cache.put(key, value, TTL),
            BatchSize::SmallInput,
        )
    });
    group.finish();
}

criterion_group! {
    name = benches;
    config = support::criterion();
    targets = get, set, sliding
}
criterion_main!(benches);
