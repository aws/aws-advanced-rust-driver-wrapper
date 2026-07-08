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

//! Topology utilities — trait definition and shared helpers for topology discovery.
//!
//! This module provides:
//! - [`TopologyUtils`] trait: the driver-agnostic async interface for querying cluster topology
//!   and determining writer instances. Consumed via generics (`T: TopologyUtils`) for static
//!   dispatch with zero dynamic overhead.
//! - `verify_writer` (crate-internal): validates that exactly one writer exists in a host list,
//!   resolving conflicts by selecting the most recently updated writer.

use async_trait::async_trait;

use crate::driver_dialect::query_executor::QueryExecutor;
use crate::host_info::{HostRole, HostSpec};
use crate::plugins::PluginError;

/// Driver-agnostic trait for topology operations.
///
/// Consumed via generics (`T: TopologyUtils`) for static dispatch.
/// Implementations orchestrate topology queries by delegating SQL execution
/// to [`QueryExecutor`], then post-process results (deduplication, writer verification).
#[async_trait]
pub trait TopologyUtils: Send + Sync {
    /// Query the database topology and return a verified host list.
    ///
    /// Delegates SQL execution to the [`QueryExecutor`], then deduplicates
    /// and verifies the writer. Returns `None` if topology is invalid
    /// (e.g., no writer found).
    async fn query_for_topology(
        &self,
        executor: &mut dyn QueryExecutor,
        initial_host_spec: &HostSpec,
        instance_template: &HostSpec,
    ) -> Result<Option<Vec<HostSpec>>, PluginError>;

    /// Check whether the current connection is to a writer instance.
    async fn is_writer_instance(
        &self,
        executor: &mut dyn QueryExecutor,
    ) -> Result<bool, PluginError>;
}

/// Verify that exactly one writer exists in the host list.
///
/// Returns `None` if:
/// - The input is empty
/// - No writer is found
///
/// When multiple writers exist, keeps only the one with the most recent
/// `last_update_time`. The returned list has all readers first, followed
/// by the single writer as the last element.
pub(crate) fn verify_writer(hosts: Vec<HostSpec>) -> Option<Vec<HostSpec>> {
    if hosts.is_empty() {
        return None;
    }

    let mut readers: Vec<HostSpec> = Vec::new();
    let mut writers: Vec<HostSpec> = Vec::new();

    for host in hosts {
        match host.role {
            HostRole::Writer => writers.push(host),
            _ => readers.push(host),
        }
    }

    if writers.is_empty() {
        return None;
    }

    // Select the writer with the most recent last_update_time.
    // If there's only one, this is a no-op selection.
    let selected_writer = writers
        .into_iter()
        .max_by_key(|w| w.last_update_time)
        .expect("writers is non-empty");

    readers.push(selected_writer);
    Some(readers)
}

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::Timestamp;

    #[test]
    fn verify_writer_empty_input_returns_none() {
        assert!(verify_writer(vec![]).is_none());
    }

    #[test]
    fn verify_writer_no_writers_returns_none() {
        let hosts = vec![
            HostSpec::new("r1".into(), "reader1.com".into(), 5432, HostRole::Reader, 0),
            HostSpec::new("r2".into(), "reader2.com".into(), 5432, HostRole::Reader, 0),
        ];
        assert!(verify_writer(hosts).is_none());
    }

    #[test]
    fn verify_writer_single_writer_placed_last() {
        let writer = HostSpec::new("w1".into(), "writer1.com".into(), 5432, HostRole::Writer, 0);
        let reader = HostSpec::new("r1".into(), "reader1.com".into(), 5432, HostRole::Reader, 0);
        let hosts = vec![writer, reader];

        let result = verify_writer(hosts).unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(result.last().unwrap().role, HostRole::Writer);
        assert_eq!(result[0].role, HostRole::Reader);
    }

    #[test]
    fn verify_writer_multiple_writers_keeps_most_recent() {
        let ts_old = Timestamp::from_second(1_000_000).unwrap();
        let ts_new = Timestamp::from_second(2_000_000).unwrap();

        let mut writer_old = HostSpec::new(
            "w1".into(),
            "old-writer.com".into(),
            5432,
            HostRole::Writer,
            0,
        );
        writer_old.last_update_time = ts_old;

        let mut writer_new = HostSpec::new(
            "w2".into(),
            "new-writer.com".into(),
            5432,
            HostRole::Writer,
            0,
        );
        writer_new.last_update_time = ts_new;

        let reader = HostSpec::new("r1".into(), "reader1.com".into(), 5432, HostRole::Reader, 0);

        let hosts = vec![writer_old, reader, writer_new];
        let result = verify_writer(hosts).unwrap();

        // Should have reader + 1 writer = 2 hosts
        assert_eq!(result.len(), 2);
        let last = result.last().unwrap();
        assert_eq!(last.role, HostRole::Writer);
        assert_eq!(last.host_id, "w2");
        assert_eq!(last.last_update_time, ts_new);
    }
}
