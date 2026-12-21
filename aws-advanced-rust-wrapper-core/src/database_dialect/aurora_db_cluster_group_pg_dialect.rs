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

//! Aurora PostgreSQL DB cluster group dialect (routing endpoint).

use crate::database_dialect::DatabaseDialect;
use crate::database_dialect::dialect_trait::{BlueGreenInfo, Dialect};
use crate::database_dialect::rds_pg_dialect::RdsPgDialect;
use crate::driver_dialect::query_executor::QueryExecutor;
use crate::errors::Error;
use crate::host_info::HostRole;

/// Dialect for the routing endpoint of an Aurora PostgreSQL DB cluster group.
///
/// The endpoint reaches an AWS-managed routing layer that rejects most catalog queries.
/// It sends the rest to the writer of whichever member cluster holds the data, so a probe
/// either fails or describes a member rather than the router. Upgrading on that answer
/// would pin the connection to a member's dialect and move the host list off the routing
/// endpoint. This dialect therefore offers no update candidates and keeps the trait's
/// `ConnectionString` host list provider.
///
/// Every answer except the update candidates is forwarded to [`RdsPgDialect`], because a
/// member cluster is an RDS PostgreSQL deployment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AuroraDbClusterGroupPgDialect;

impl Dialect for AuroraDbClusterGroupPgDialect {
    async fn is_dialect(&self, executor: &mut dyn QueryExecutor) -> Result<bool, Error> {
        RdsPgDialect.is_dialect(executor).await
    }

    async fn host_role(&self, executor: &mut dyn QueryExecutor) -> Result<HostRole, Error> {
        RdsPgDialect.host_role(executor).await
    }

    async fn host_id(
        &self,
        executor: &mut dyn QueryExecutor,
    ) -> Result<Option<(String, String)>, Error> {
        RdsPgDialect.host_id(executor).await
    }

    fn default_port(&self) -> u16 {
        RdsPgDialect.default_port()
    }

    /// No caller reaches the upgrade loop with this dialect, since every path that
    /// resolves it sets `can_update` false. The empty list keeps it terminal if one
    /// ever does.
    fn dialect_update_candidates(&self) -> &'static [DatabaseDialect] {
        &[]
    }

    fn host_alias_query(&self) -> &'static str {
        RdsPgDialect.host_alias_query()
    }

    fn server_version_query(&self) -> &'static str {
        RdsPgDialect.server_version_query()
    }

    fn blue_green_info(&self) -> Option<BlueGreenInfo> {
        RdsPgDialect.blue_green_info()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A routing endpoint offers nothing to upgrade to.
    #[test]
    fn offers_no_dialect_update_candidates() {
        assert!(
            AuroraDbClusterGroupPgDialect
                .dialect_update_candidates()
                .is_empty()
        );
        assert!(
            !RdsPgDialect.dialect_update_candidates().is_empty(),
            "RdsPgDialect now offers no candidates either, so this test no longer proves the empty list is deliberate"
        );
    }

    /// A member cluster is an RDS PostgreSQL deployment, so every answer except the update
    /// candidates must match [`RdsPgDialect`], including the four topology and provider answers
    /// both leave at their trait defaults. `prepare_connect_properties` returns no value
    /// to compare, and neither dialect overrides it.
    #[test]
    fn delegates_engine_specifics_to_the_rds_dialect() {
        assert_eq!(
            AuroraDbClusterGroupPgDialect.default_port(),
            RdsPgDialect.default_port()
        );
        assert_eq!(
            AuroraDbClusterGroupPgDialect.host_alias_query(),
            RdsPgDialect.host_alias_query()
        );
        assert_eq!(
            AuroraDbClusterGroupPgDialect.server_version_query(),
            RdsPgDialect.server_version_query()
        );
        assert_eq!(
            AuroraDbClusterGroupPgDialect.supports_topology(),
            RdsPgDialect.supports_topology()
        );
        assert_eq!(
            AuroraDbClusterGroupPgDialect.topology_info(),
            RdsPgDialect.topology_info()
        );
        assert_eq!(
            AuroraDbClusterGroupPgDialect.global_topology_info(),
            RdsPgDialect.global_topology_info()
        );
        assert_eq!(
            AuroraDbClusterGroupPgDialect.host_list_provider_type(),
            RdsPgDialect.host_list_provider_type()
        );
        assert_eq!(
            AuroraDbClusterGroupPgDialect.blue_green_info(),
            RdsPgDialect.blue_green_info()
        );
    }
}
