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
            MULTI_AZ_CLUSTER_PG_IS_RDS_CLUSTER_QUERY, MULTI_AZ_CLUSTER_PG_TOPOLOGY_QUERY,
            MULTI_AZ_CLUSTER_PG_WRITER_ID_QUERY, PG_HOST_ALIAS_QUERY, PG_HOST_ROLE_QUERY,
            PG_SERVER_VERSION_QUERY, RDS_PG_HOST_ID_QUERY,
        },
        dialect_trait::Dialect,
    },
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MultiAzClusterPgDialect;

impl Dialect for MultiAzClusterPgDialect {
    async fn is_dialect(&self, executor: &mut dyn QueryExecutor) -> Result<bool, PluginError> {
        match executor
            .query_string(MULTI_AZ_CLUSTER_PG_IS_RDS_CLUSTER_QUERY)
            .await
        {
            Ok(Some(_)) => {
                log::debug!("[MultiAzClusterPgDialect] dialect confirmed");
                Ok(true)
            }
            Ok(None) => Ok(false),
            Err(_) => Ok(false),
        }
    }

    async fn host_role(&self, executor: &mut dyn QueryExecutor) -> Result<HostRole, PluginError> {
        match executor.query_bool(PG_HOST_ROLE_QUERY).await? {
            Some(true) => Ok(HostRole::Reader),
            Some(false) => Ok(HostRole::Writer),
            None => Err("Host role query returned no rows".into()),
        }
    }

    async fn host_id(
        &self,
        executor: &mut dyn QueryExecutor,
    ) -> Result<Option<(String, String)>, PluginError> {
        Ok(executor.query_string_pair(RDS_PG_HOST_ID_QUERY).await?)
    }

    fn default_port(&self) -> u16 {
        5432
    }

    fn dialect_update_candidates(&self) -> &'static [DatabaseDialect] {
        &[]
    }

    fn host_alias_query(&self) -> &'static str {
        PG_HOST_ALIAS_QUERY
    }

    fn server_version_query(&self) -> &'static str {
        PG_SERVER_VERSION_QUERY
    }

    fn supports_topology(&self) -> bool {
        true
    }

    fn topology_info(&self) -> Option<TopologyInfo> {
        Some(TopologyInfo {
            topology_query: MULTI_AZ_CLUSTER_PG_TOPOLOGY_QUERY,
            writer_id_query: MULTI_AZ_CLUSTER_PG_WRITER_ID_QUERY,
        })
    }

    fn host_list_provider_type(&self) -> HostListProviderType {
        HostListProviderType::MultiAzCluster
    }
}
