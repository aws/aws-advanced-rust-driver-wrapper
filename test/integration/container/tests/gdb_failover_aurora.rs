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

//! The global-database failover plugin on a cluster that is *not* global.
//!
//! There is one region, the writer is always in it, and none of the plugin's
//! region-relative machinery applies, so the plugin must behave exactly like the
//! plain failover plugin. "Exactly" is the whole claim, so this file runs the
//! *same* bodies as `failover.rs` from `common::failover_suite`; only the plugin
//! code, the readiness gate, and how a mode is spelled differ.
//!
//! The plugin reads two home-relative properties instead of one `failover_mode`,
//! both set to the same value here because the writer is always in the only
//! region there is. `failover_mode` is never set: leaving it unset is what proves
//! the plugin does not read the other plugin's property.

mod common;

use common::failover_suite::{self as suite, Variant};

/// The plugin this file exercises.
const VARIANT: Variant = Variant::GdbFailover;

// ===== Writer failover =====

#[tokio::test]
async fn writer_failover_on_query() {
    suite::writer_failover_on_query(VARIANT).await;
}

#[tokio::test]
async fn fail_from_reader_to_writer() {
    suite::fail_from_reader_to_writer(VARIANT).await;
}

// ===== Writer failover inside a transaction =====
//
// Distinct table names from the plain-failover suite, so a table left behind by
// a failed run is attributable to the plugin that created it.

#[tokio::test]
async fn writer_fail_in_transaction_set_autocommit_false() {
    suite::in_transaction_failover(VARIANT, "BEGIN", "gdbfo_tx_autocommit", false).await;
}

#[tokio::test]
async fn writer_fail_in_transaction_start_transaction() {
    suite::in_transaction_failover(VARIANT, "START TRANSACTION", "gdbfo_tx_start", false).await;
}

#[tokio::test]
async fn fail_from_writer_in_transaction() {
    suite::in_transaction_failover(VARIANT, "BEGIN", "gdbfo_tx_fail_from_writer", true).await;
}

#[tokio::test]
async fn guard_commit_after_failover_fails() {
    suite::guard_commit_after_failover_fails(VARIANT, "gdbfo_tx_guard_commit").await;
}

#[tokio::test]
async fn guard_dropped_after_failover_leaves_client_usable() {
    suite::guard_dropped_after_failover_leaves_client_usable(VARIANT, "gdbfo_tx_guard_dropped")
        .await;
}

#[tokio::test]
async fn writer_failover_writer_reelected() {
    suite::writer_failover_writer_reelected(VARIANT).await;
}

// ===== Reader failover =====
//
// Each needs a mode other than `strict_writer`; the spelling lives in
// `Variant::mode_props`, so the bodies stay shared.

#[tokio::test]
async fn reader_failover_reader_or_writer() {
    suite::reader_failover_reader_or_writer(VARIANT).await;
}

#[tokio::test]
async fn reader_failover_strict_reader() {
    suite::reader_failover_strict_reader(VARIANT).await;
}

#[tokio::test]
async fn reader_failover_writer_reelected() {
    suite::reader_failover_writer_reelected(VARIANT).await;
}

// ===== Failover failure =====

#[tokio::test]
async fn failover_failed_when_all_hosts_down() {
    suite::failover_failed_when_all_hosts_down(VARIANT).await;
}

// ===== Connect failover =====

#[tokio::test]
async fn connect_failover_disabled_by_default_fails_normally() {
    suite::connect_failover_disabled_by_default_fails_normally(VARIANT).await;
}

// ===== Read-only error in strict_writer mode =====

#[tokio::test]
async fn read_only_error_in_strict_writer_mode_fails_over_to_writer() {
    suite::read_only_error_in_strict_writer_mode_fails_over_to_writer(
        VARIANT,
        "gdbfo_read_only_probe",
    )
    .await;
}

// ===== Failover disabled for RDS Proxy endpoints =====

#[tokio::test]
async fn failover_disabled_for_rds_proxy_endpoint() {
    suite::failover_disabled_for_rds_proxy_endpoint(VARIANT).await;
}

// ===== Reader to reader failover =====

#[tokio::test]
async fn reader_failover_lands_on_a_different_reader() {
    suite::reader_failover_lands_on_a_different_reader(VARIANT).await;
}
