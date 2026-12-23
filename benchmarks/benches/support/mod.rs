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

//! Shared setup for the benchmark binaries.

// Each bench binary compiles this module and uses a different part of it.
#![allow(dead_code)]

pub mod mock;

use criterion::Criterion;
use tokio::runtime::{Builder, Runtime};

/// Criterion settings shared by every group: 5% significance, 1% noise floor.
pub fn criterion() -> Criterion {
    Criterion::default()
        .significance_level(0.05)
        .noise_threshold(0.01)
}

/// Single-threaded runtime for benches that do no I/O.
pub fn offline_runtime() -> Runtime {
    Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build current-thread runtime")
}

/// Multi-threaded runtime for benches against a live database.
pub fn live_runtime() -> Runtime {
    Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("build multi-thread runtime")
}

/// The connection URL in `var`, or `None` when it is unset.
///
/// Panics instead of skipping when `BENCH_REQUIRE_LIVE=1`, so a CI run cannot
/// pass without measuring anything.
pub fn live_url(var: &str) -> Option<String> {
    match std::env::var(var) {
        Ok(url) if !url.trim().is_empty() => Some(url),
        _ if std::env::var("BENCH_REQUIRE_LIVE").as_deref() == Ok("1") => {
            panic!("{var} is not set and BENCH_REQUIRE_LIVE=1")
        }
        _ => {
            eprintln!("skipping live benchmarks: {var} is not set");
            None
        }
    }
}

/// `url` with `key=value` appended to its query string.
pub fn with_param(url: &str, key: &str, value: &str) -> String {
    let sep = if url.contains('?') { '&' } else { '?' };
    format!("{url}{sep}{key}={value}")
}
