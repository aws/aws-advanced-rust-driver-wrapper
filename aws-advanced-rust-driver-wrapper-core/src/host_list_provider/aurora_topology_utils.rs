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

//! Aurora-specific topology utilities.
//!
//! [`AuroraTopologyUtils`] implements the [`TopologyUtils`](super::topology_utils::TopologyUtils)
//! trait for Amazon Aurora database clusters. It orchestrates topology queries by delegating
//! SQL execution and row parsing to [`QueryExecutor`], then post-processes results
//! (deduplication by endpoint, writer verification).
//!
//! Contains NO driver-specific code — all row parsing is delegated to QueryExecutor
//! implementations in driver crates.

use std::collections::HashMap;

use async_trait::async_trait;

use crate::database_dialect::TopologyInfo;
use crate::driver_dialect::query_executor::QueryExecutor;
use crate::host_info::HostSpec;
use crate::{PluginError, database_dialect::dialect::DatabaseDialectType};

use super::topology_utils::{TopologyUtils, verify_writer};

/// Aurora-specific topology utils implementation.
///
/// Orchestrates topology queries and post-processes results.
/// Contains NO driver-specific code — all row parsing is delegated
/// to QueryExecutor implementations in driver crates.
pub struct AuroraTopologyUtils {
    topology_info: TopologyInfo,
    dialect_type: DatabaseDialectType,
}

impl AuroraTopologyUtils {
    /// Create a new `AuroraTopologyUtils` with the given topology SQL queries.
    pub fn new(topology_info: TopologyInfo, dialect_type: DatabaseDialectType) -> Self {
        Self {
            topology_info,
            dialect_type,
        }
    }
}

#[async_trait]
impl TopologyUtils for AuroraTopologyUtils {
    async fn query_for_topology(
        &self,
        executor: &mut dyn QueryExecutor,
        initial_host_spec: &HostSpec,
        instance_template: &HostSpec,
    ) -> Result<Option<Vec<HostSpec>>, PluginError> {
        let instance_host_pattern = &instance_template.host;

        let default_port = if instance_template.is_port_specified() {
            instance_template.port
        } else {
            initial_host_spec.port
        };

        let hosts = executor
            .query_topology(
                self.topology_info,
                instance_host_pattern,
                default_port,
                self.dialect_type,
            )
            .await?;

        // Deduplicate by host endpoint, keeping the entry with the most recent last_update_time.
        let mut dedup_map: HashMap<String, HostSpec> = HashMap::new();
        for host in hosts {
            dedup_map
                .entry(host.host.clone())
                .and_modify(|existing| {
                    if host.last_update_time > existing.last_update_time {
                        *existing = host.clone();
                    }
                })
                .or_insert(host);
        }

        let deduplicated: Vec<HostSpec> = dedup_map.into_values().collect();

        Ok(verify_writer(deduplicated))
    }

    async fn is_writer_instance(
        &self,
        executor: &mut dyn QueryExecutor,
    ) -> Result<bool, PluginError> {
        let writer_id_exists = executor
            .check_writer_id_exists(self.topology_info.writer_id_query, self.dialect_type)
            .await?;
        Ok(match self.dialect_type {
            DatabaseDialectType::NonMultiAzCluster => writer_id_exists,
            // On a Multi-AZ DB cluster the writer-id query returns the replication source,
            // so it only has a row when connected to a reader.
            DatabaseDialectType::MultiAzClusterPg(_)
            | DatabaseDialectType::MultiAzClusterMysql(_) => !writer_id_exists,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::driver_dialect::query_executor::MockQueryExecutor;
    use rstest::rstest;

    const WRITER_ID_QUERY: &str = "SELECT writer";

    fn utils(dialect_type: DatabaseDialectType) -> AuroraTopologyUtils {
        AuroraTopologyUtils::new(
            TopologyInfo {
                topology_query: "SELECT topology",
                writer_id_query: WRITER_ID_QUERY,
            },
            dialect_type,
        )
    }

    #[rstest]
    #[case::aurora_writer(DatabaseDialectType::NonMultiAzCluster, true, true)]
    #[case::aurora_reader(DatabaseDialectType::NonMultiAzCluster, false, false)]
    #[case::multi_az_pg_writer(DatabaseDialectType::MultiAzClusterPg("SELECT id"), false, true)]
    #[case::multi_az_pg_reader(DatabaseDialectType::MultiAzClusterPg("SELECT id"), true, false)]
    #[case::multi_az_mysql_writer(
        DatabaseDialectType::MultiAzClusterMysql("SELECT id"),
        false,
        true
    )]
    #[case::multi_az_mysql_reader(
        DatabaseDialectType::MultiAzClusterMysql("SELECT id"),
        true,
        false
    )]
    #[tokio::test]
    async fn test_is_writer_instance_uses_writer_id_query_for_dialect(
        #[case] dialect_type: DatabaseDialectType,
        #[case] writer_id_exists: bool,
        #[case] expected: bool,
    ) {
        let mut mock = MockQueryExecutor::new();
        mock.expect_check_exists().times(0);
        mock.expect_check_writer_id_exists()
            .withf(move |sql, dt| sql == WRITER_ID_QUERY && *dt == dialect_type)
            .times(1)
            .returning(move |_, _| Ok(writer_id_exists));

        let result = utils(dialect_type).is_writer_instance(&mut mock).await;

        assert!(matches!(result, Ok(is_writer) if is_writer == expected));
    }
}
