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

use crate::{
    DatabaseDialect, HostRole, PluginError, QueryExecutor,
    database_dialect::{
        HostListProviderType, TopologyInfo,
        constants::{
            MULTI_AZ_CLUSTER_MYSQL_TOPOLOGY_QUERY,
            MULTI_AZ_CLUSTER_MYSQL_TOPOLOGY_TABLE_EXISTS_QUERY,
            MULTI_AZ_CLUSTER_MYSQL_WRITER_ID_QUERY, MYSQL_HOST_ALIAS_QUERY, MYSQL_IS_READER_QUERY,
            MYSQL_VERSION_QUERY, RDS_MYSQL_HOST_ID_QUERY, RDS_MYSQL_REPORT_HOST_QUERY,
        },
        dialect_trait::Dialect,
    },
    driver_dialect::SqlValue,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MultiAzClusterMysqlDialect;

impl Dialect for MultiAzClusterMysqlDialect {
    async fn is_dialect(&self, executor: &mut dyn QueryExecutor) -> Result<bool, PluginError> {
        let table_exists = executor
            .check_exists(MULTI_AZ_CLUSTER_MYSQL_TOPOLOGY_TABLE_EXISTS_QUERY)
            .await?;
        let topology_exists = executor
            .check_exists(MULTI_AZ_CLUSTER_MYSQL_TOPOLOGY_QUERY)
            .await?;
        let table_and_topology_exist = table_exists && topology_exists;
        if !table_and_topology_exist {
            return Ok(false);
        }
        match executor.query_rows(RDS_MYSQL_REPORT_HOST_QUERY).await {
            Ok(rows) => match rows.get(1).and_then(|column| {
                column.first().map(|sql_value| match sql_value {
                    SqlValue::Text(report_host) => !report_host.is_empty(),
                    _ => false,
                })
            }) {
                Some(res) => Ok(res),
                None => Ok(false),
            },
            Err(_) => Ok(false),
        }
    }

    async fn host_role(&self, executor: &mut dyn QueryExecutor) -> Result<HostRole, PluginError> {
        match executor.query_bool(MYSQL_IS_READER_QUERY).await? {
            Some(true) => Ok(HostRole::Reader),
            Some(false) => Ok(HostRole::Writer),
            None => Err("Host role query returned no rows".into()),
        }
    }

    async fn host_id(
        &self,
        executor: &mut dyn QueryExecutor,
    ) -> Result<Option<(String, String)>, PluginError> {
        Ok(executor.query_string_pair(RDS_MYSQL_HOST_ID_QUERY).await?)
    }

    fn default_port(&self) -> u16 {
        3306
    }

    fn dialect_update_candidates(&self) -> &'static [DatabaseDialect] {
        &[]
    }

    fn host_alias_query(&self) -> &'static str {
        MYSQL_HOST_ALIAS_QUERY
    }

    fn server_version_query(&self) -> &'static str {
        MYSQL_VERSION_QUERY
    }

    fn supports_topology(&self) -> bool {
        true
    }

    fn topology_info(&self) -> Option<TopologyInfo> {
        Some(TopologyInfo {
            topology_query: MULTI_AZ_CLUSTER_MYSQL_TOPOLOGY_QUERY,
            writer_id_query: MULTI_AZ_CLUSTER_MYSQL_WRITER_ID_QUERY,
        })
    }

    fn host_list_provider_type(&self) -> HostListProviderType {
        HostListProviderType::MultiAzCluster
    }
}
