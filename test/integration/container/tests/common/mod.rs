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
//! `common::init()` to set up logging and load the host/container contract.

use std::sync::Once;

use aws_rust_integration_tests::{BoxError, TestEnvironmentInfo};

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
/// logging as a side effect. Returns an error if the variable is missing or
/// malformed — tests should treat that as a setup failure.
pub fn env_info() -> Result<TestEnvironmentInfo, BoxError> {
    init_logging();
    TestEnvironmentInfo::from_env()
}

/// Load the test environment info, or return `None` (with a logged reason) when
/// `TEST_ENV_INFO_JSON` is absent/unparseable.
///
/// These integration tests are host/container-driven: they only run meaningfully
/// when the Java host provisions a database and injects the contract. Locally
/// (plain `cargo test`, no host) the variable is missing, so the test cannot
/// run. Rust's built-in harness has no native "skip", so the idiom is a runtime
/// soft-skip: the test early-returns `Ok(())` and logs why. In CI the host
/// always sets the variable, so the tests run for real there.
pub fn env_info_or_skip() -> Option<TestEnvironmentInfo> {
    match env_info() {
        Ok(info) => Some(info),
        Err(e) => {
            eprintln!("[skip] no usable TEST_ENV_INFO_JSON ({e}); skipping host-driven test");
            None
        }
    }
}
