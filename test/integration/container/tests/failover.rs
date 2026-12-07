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

//! Failover plugin integration tests.
//!
//! Gated on `FAILOVER_SUPPORTED` + `NETWORK_OUTAGES_ENABLED`, an Aurora or RDS
//! multi-az-cluster deployment, and 2+ instances. All three wrapper drivers run
//! here; each host cell enables exactly one.
//!
//! The bodies live in `common::failover_suite`, shared with
//! `gdb_failover_aurora.rs` so the two plugins' claims are comparable.
//!
//! `crash_instance` triggers a real RDS failover on Aurora and cuts Toxiproxy
//! connectivity on RDS multi-az-cluster. "Writer re-elected" cases always use a
//! bounded Toxiproxy outage so the same writer returns.

mod common;

use common::failover_suite::{self as suite, Variant};

/// The plugin this file exercises.
const VARIANT: Variant = Variant::Failover;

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

#[tokio::test]
async fn writer_fail_in_transaction_set_autocommit_false() {
    suite::in_transaction_failover(VARIANT, "BEGIN", "fo_tx_autocommit", false).await;
}

#[tokio::test]
async fn writer_fail_in_transaction_start_transaction() {
    suite::in_transaction_failover(VARIANT, "START TRANSACTION", "fo_tx_start", false).await;
}

#[tokio::test]
async fn fail_from_writer_in_transaction() {
    suite::in_transaction_failover(VARIANT, "BEGIN", "fo_tx_fail_from_writer", true).await;
}

#[tokio::test]
async fn guard_commit_after_failover_fails() {
    suite::guard_commit_after_failover_fails(VARIANT, "fo_tx_guard_commit").await;
}

#[tokio::test]
async fn guard_dropped_after_failover_leaves_client_usable() {
    suite::guard_dropped_after_failover_leaves_client_usable(VARIANT, "fo_tx_guard_dropped").await;
}

#[tokio::test]
async fn writer_failover_writer_reelected() {
    suite::writer_failover_writer_reelected(VARIANT).await;
}

// ===== Reader failover =====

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

// ===== Read-only error in strict-writer mode =====

#[tokio::test]
async fn read_only_error_in_strict_writer_mode_fails_over_to_writer() {
    suite::read_only_error_in_strict_writer_mode_fails_over_to_writer(
        VARIANT,
        "fo_read_only_probe",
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
