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

//! Shared helpers for the integration test crates in `tests/`.
//!
//! This lives at `tests/common/mod.rs` (subdirectory form) on purpose: files in
//! subdirectories of `tests/` are compiled as plain modules, NOT as their own
//! test crates, so `common` does not show up as a spurious empty test binary
//! (Rust Book ch. 11.3).
//!
//! Each integration test file pulls this in with `mod common;` and calls
//! `common::env_info()` to load the host/container contract. If the env var is
//! absent or malformed the test **panics** (= test failure in libtest), matching
//! the reference wrappers (Go/Python) — see design doc.

use std::sync::Once;

use aws_rust_integration_tests::TestEnvironmentInfo;

static INIT_LOGGER: Once = Once::new();

/// Initialize logging once per test binary. Safe to call from every test.
pub fn init_logging() {
    INIT_LOGGER.call_once(|| {
        // Ignore the error if a global logger is already installed.
        let _ = env_logger::Builder::from_default_env()
            .filter_level(log::LevelFilter::Info)
            .is_test(true)
            .try_init();
    });
}

/// Load the test environment info from `TEST_ENV_INFO_JSON`, initializing
/// logging as a side effect.
///
/// **Panics** (→ test goes RED in libtest) if the variable is absent or
/// malformed. This matches the reference wrappers (Go: `assert.Nil(t, err)`;
/// Python: `raise Exception(...)`) — integration tests MUST run under the Java
/// host, and an absent/broken contract is always a real failure, never a skip.
///
/// Engine/feature mismatch (test doesn't apply to this environment) is a
/// different concern and remains a *legitimate* skip via `require_pg` /
/// `require_feature` / `skip_for_feature` — those early-return without panicking.
/// libtest has no skip verdict, so such a test reports as PASSED.
pub fn env_info() -> TestEnvironmentInfo {
    init_logging();
    TestEnvironmentInfo::from_env().unwrap_or_else(|e| {
        panic!(
            "TEST_ENV_INFO_JSON is absent or failed to parse — \
             integration tests require the Java host to provision a database \
             and inject this variable. Error: {e}"
        )
    })
}
