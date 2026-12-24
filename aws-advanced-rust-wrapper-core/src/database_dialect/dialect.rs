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

//! DatabaseDialect — enum-dispatched database-engine-specific queries and configuration.
//!
//! Each variant wraps a dialect struct that implements the internal `Dialect` trait.
//! The enum delegates all method calls to the inner struct via a macro.
//! This gives us:
//! - Separate files per dialect for readability
//! - Enum dispatch (no heap allocation, no vtable)
//! - `impl QueryExecutor` instead of `&mut dyn QueryExecutor`

use crate::database_dialect::aurora_db_cluster_group_mysql_dialect::AuroraDbClusterGroupMysqlDialect;
use crate::database_dialect::aurora_db_cluster_group_pg_dialect::AuroraDbClusterGroupPgDialect;
use crate::database_dialect::aurora_mysql_dialect::AuroraMysqlDialect;
use crate::database_dialect::aurora_pg_dialect::AuroraPgDialect;
use crate::database_dialect::constants::{
    MULTI_AZ_CLUSTER_MYSQL_INSTANCE_ID_QUERY, MULTI_AZ_CLUSTER_PG_INSTANCE_ID_QUERY,
};
use crate::database_dialect::dialect_trait::{
    BlueGreenInfo, Dialect, GlobalTopologyInfo, HostListProviderType, TopologyInfo,
};
use crate::database_dialect::global_aurora_mysql_dialect::GlobalAuroraMysqlDialect;
use crate::database_dialect::global_aurora_pg_dialect::GlobalAuroraPgDialect;
use crate::database_dialect::multi_az_cluster_mysql_dialect::MultiAzClusterMysqlDialect;
use crate::database_dialect::multi_az_cluster_pg_dialect::MultiAzClusterPgDialect;
use crate::database_dialect::mysql_dialect::MysqlDialect;
use crate::database_dialect::pg_dialect::PgDialect;
use crate::database_dialect::rds_mysql_dialect::RdsMysqlDialect;
use crate::database_dialect::rds_pg_dialect::RdsPgDialect;
use crate::driver_dialect::DatabaseFamily;
use crate::driver_dialect::query_executor::QueryExecutor;
use crate::errors::Error;
use crate::errors::error_handler::ErrorCategory;
use crate::host_info::{HostRole, HostSpec};
use crate::properties::Properties;
use crate::rds_utils::{self, RdsUrlType};

// ─── Delegation macro ────────────────────────────────────────────────────────

/// Delegates a method call to the inner dialect struct for all concrete variants.
/// `Unknown` is excluded — it must be handled explicitly at each call site.
macro_rules! delegate {
    ($self:expr, $method:ident $(, $arg:expr)*) => {
        match $self {
            DatabaseDialect::Pg(d) => d.$method($($arg),*),
            DatabaseDialect::AuroraPg(d) => d.$method($($arg),*),
            DatabaseDialect::GlobalAuroraPg(d) => d.$method($($arg),*),
            DatabaseDialect::RdsPg(d) => d.$method($($arg),*),
            DatabaseDialect::AuroraDbClusterGroupPg(d) => d.$method($($arg),*),
            DatabaseDialect::MultiAzClusterPg(d) => d.$method($($arg),*),
            DatabaseDialect::Mysql(d) => d.$method($($arg),*),
            DatabaseDialect::AuroraMysql(d) => d.$method($($arg),*),
            DatabaseDialect::GlobalAuroraMysql(d) => d.$method($($arg),*),
            DatabaseDialect::RdsMysql(d) => d.$method($($arg),*),
            DatabaseDialect::AuroraDbClusterGroupMysql(d) => d.$method($($arg),*),
            DatabaseDialect::MultiAzClusterMysql(d) => d.$method($($arg),*),
            DatabaseDialect::Unknown => {
                unreachable!("Unknown dialect does not support this operation")
            }
        }
    };
}

/// Same as `delegate!` but for async methods — appends `.await`.
macro_rules! delegate_async {
    ($self:expr, $method:ident $(, $arg:expr)*) => {
        match $self {
            DatabaseDialect::Pg(d) => d.$method($($arg),*).await,
            DatabaseDialect::AuroraPg(d) => d.$method($($arg),*).await,
            DatabaseDialect::GlobalAuroraPg(d) => d.$method($($arg),*).await,
            DatabaseDialect::RdsPg(d) => d.$method($($arg),*).await,
            DatabaseDialect::AuroraDbClusterGroupPg(d) => d.$method($($arg),*).await,
            DatabaseDialect::MultiAzClusterPg(d) => d.$method($($arg),*).await,
            DatabaseDialect::Mysql(d) => d.$method($($arg),*).await,
            DatabaseDialect::AuroraMysql(d) => d.$method($($arg),*).await,
            DatabaseDialect::GlobalAuroraMysql(d) => d.$method($($arg),*).await,
            DatabaseDialect::RdsMysql(d) => d.$method($($arg),*).await,
            DatabaseDialect::AuroraDbClusterGroupMysql(d) => d.$method($($arg),*).await,
            DatabaseDialect::MultiAzClusterMysql(d) => d.$method($($arg),*).await,
            DatabaseDialect::Unknown => {
                unreachable!("Unknown dialect does not support this operation")
            }
        }
    };
}

// ─── DatabaseDialect Enum ────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DatabaseDialectType {
    MultiAzClusterPg(&'static str),
    MultiAzClusterMysql(&'static str),
    NonMultiAzCluster,
}

/// Database dialect — provides engine-specific queries, probing logic, and configuration.
///
/// Each variant wraps a zero-sized dialect struct that implements the `Dialect` trait.
/// Methods are delegated via macro to the inner struct.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DatabaseDialect {
    Pg(PgDialect),
    AuroraPg(AuroraPgDialect),
    GlobalAuroraPg(GlobalAuroraPgDialect),
    RdsPg(RdsPgDialect),
    AuroraDbClusterGroupPg(AuroraDbClusterGroupPgDialect),
    MultiAzClusterPg(MultiAzClusterPgDialect),
    Mysql(MysqlDialect),
    AuroraMysql(AuroraMysqlDialect),
    GlobalAuroraMysql(GlobalAuroraMysqlDialect),
    RdsMysql(RdsMysqlDialect),
    AuroraDbClusterGroupMysql(AuroraDbClusterGroupMysqlDialect),
    MultiAzClusterMysql(MultiAzClusterMysqlDialect),

    /// Placeholder for unidentified database engines.
    ///
    /// Used transiently during dialect resolution when the host URL doesn't match
    /// any known pattern. `try_upgrade` will probe all candidates; if none matches,
    /// confirmation fails with an error. This is never a valid final state.
    Unknown,
}

impl DatabaseDialect {
    // ─── Async methods (use QueryExecutor) ───

    /// Probe whether this dialect matches the connection.
    pub async fn is_dialect(&self, executor: &mut dyn QueryExecutor) -> Result<bool, Error> {
        if matches!(self, Self::Unknown) {
            return Ok(false);
        }
        delegate_async!(self, is_dialect, executor)
    }

    /// Determine the role of the connected host (Writer or Reader).
    pub async fn host_role(&self, executor: &mut dyn QueryExecutor) -> Result<HostRole, Error> {
        if matches!(self, Self::Unknown) {
            return Err(Error::Configuration(
                "Cannot determine host role: dialect has not been confirmed".to_string(),
            ));
        }
        delegate_async!(self, host_role, executor)
    }

    /// Retrieve the instance identifier of the connected host.
    /// Returns `(instance_id, instance_name)` or `None` if not available.
    pub async fn host_id(
        &self,
        executor: &mut dyn QueryExecutor,
    ) -> Result<Option<(String, String)>, Error> {
        if matches!(self, Self::Unknown) {
            return Err(Error::Configuration(
                "Cannot determine host ID: dialect has not been confirmed".to_string(),
            ));
        }
        delegate_async!(self, host_id, executor)
    }

    // ─── Pure methods (no I/O) ───
    pub fn dialect_type(&self) -> DatabaseDialectType {
        match self {
            DatabaseDialect::MultiAzClusterPg(_) => {
                DatabaseDialectType::MultiAzClusterPg(MULTI_AZ_CLUSTER_PG_INSTANCE_ID_QUERY)
            }
            DatabaseDialect::MultiAzClusterMysql(_) => {
                DatabaseDialectType::MultiAzClusterMysql(MULTI_AZ_CLUSTER_MYSQL_INSTANCE_ID_QUERY)
            }
            _ => DatabaseDialectType::NonMultiAzCluster,
        }
    }

    /// Default port for this database engine.
    pub fn default_port(&self) -> u16 {
        if matches!(self, Self::Unknown) {
            return 0;
        }
        delegate!(self, default_port)
    }

    /// The default port for a family, read from that family's base dialect.
    ///
    /// The driver layer needs the value before any dialect is resolved, and every
    /// dialect in a family shares it.
    pub fn default_port_for(family: DatabaseFamily) -> u16 {
        match family {
            DatabaseFamily::Postgres => Self::Pg(PgDialect).default_port(),
            DatabaseFamily::Mysql => Self::Mysql(MysqlDialect).default_port(),
        }
    }

    /// Dialect codes to try upgrading to after initial connection.
    pub fn dialect_update_candidates(&self) -> &'static [DatabaseDialect] {
        if matches!(self, Self::Unknown) {
            return &[
                Self::GlobalAuroraPg(GlobalAuroraPgDialect),
                Self::AuroraPg(AuroraPgDialect),
                Self::MultiAzClusterPg(MultiAzClusterPgDialect),
                Self::RdsPg(RdsPgDialect),
                Self::Pg(PgDialect),
                Self::GlobalAuroraMysql(GlobalAuroraMysqlDialect),
                Self::AuroraMysql(AuroraMysqlDialect),
                Self::MultiAzClusterMysql(MultiAzClusterMysqlDialect),
                Self::RdsMysql(RdsMysqlDialect),
                Self::Mysql(MysqlDialect),
            ];
        }
        delegate!(self, dialect_update_candidates)
    }

    /// SQL query returning the host alias (typically IP:port).
    pub fn host_alias_query(&self) -> &'static str {
        if matches!(self, Self::Unknown) {
            return "";
        }
        delegate!(self, host_alias_query)
    }

    /// SQL query returning the database server version.
    pub fn server_version_query(&self) -> &'static str {
        if matches!(self, Self::Unknown) {
            return "";
        }
        delegate!(self, server_version_query)
    }

    /// SQL query for discovering cluster topology (Aurora only).
    /// Returns `None` for non-topology dialects.
    pub fn topology_query(&self) -> Option<&'static str> {
        self.topology_info().map(|t| t.topology_query)
    }

    /// SQL query for identifying the current writer instance ID (Aurora only).
    /// Returns `None` for non-topology dialects.
    pub fn writer_id_query(&self) -> Option<&'static str> {
        self.topology_info().map(|t| t.writer_id_query)
    }

    /// Whether this dialect supports topology discovery.
    pub fn supports_topology(&self) -> bool {
        if matches!(self, Self::Unknown) {
            return false;
        }
        delegate!(self, supports_topology)
    }

    /// Get topology info if this dialect supports topology discovery.
    /// Returns `None` for non-topology dialects (Pg, Mysql, RdsPg, RdsMysql, Unknown).
    /// Returns `Some(TopologyInfo)` for Aurora dialects.
    pub fn topology_info(&self) -> Option<TopologyInfo> {
        if matches!(self, Self::Unknown) {
            return None;
        }
        delegate!(self, topology_info)
    }

    /// Get cross-region topology info if this dialect is backed by an Aurora Global
    /// Database. Returns `None` for every regional dialect and for `Unknown`.
    pub fn global_topology_info(&self) -> Option<GlobalTopologyInfo> {
        if matches!(self, Self::Unknown) {
            return None;
        }
        delegate!(self, global_topology_info)
    }

    /// Whether this dialect's topology spans more than one AWS region.
    ///
    /// True only for a dialect backed by an Aurora Global Database. Callers use this to
    /// decide whether region is a meaningful dimension at all — whether hosts can sit in
    /// regions the application cannot reach, and how long a cross-region reader set should
    /// be given to converge.
    pub fn spans_regions(&self) -> bool {
        self.global_topology_info().is_some()
    }

    /// Which host list provider type this dialect uses.
    pub fn host_list_provider_type(&self) -> HostListProviderType {
        if matches!(self, Self::Unknown) {
            return HostListProviderType::ConnectionString;
        }
        delegate!(self, host_list_provider_type)
    }

    /// Get Blue/Green deployment info if this dialect supports it.
    /// Returns `None` for dialects that don't support Blue/Green deployments
    /// (Pg, Mysql, Unknown).
    pub fn blue_green_info(&self) -> Option<BlueGreenInfo> {
        if matches!(self, Self::Unknown) {
            return None;
        }
        delegate!(self, blue_green_info)
    }

    /// Mutate connection properties with dialect-specific settings before connecting.
    pub fn prepare_connect_properties(&self, properties: &mut Properties, host_spec: &HostSpec) {
        if matches!(self, Self::Unknown) {
            return;
        }
        delegate!(self, prepare_connect_properties, properties, host_spec)
    }

    // ─── Dialect detection and upgrade ───

    /// Parse a user-specified dialect code string into a `DatabaseDialect` variant.
    /// Returns `None` for unrecognized codes.
    ///
    /// `unknown` is deliberately not parseable here: it is only used transiently
    /// during dialect resolution and is never a valid user-specified value.
    pub fn from_code(code: &str) -> Option<Self> {
        match code {
            "pg" => Some(Self::Pg(PgDialect)),
            "aurora_pg" => Some(Self::AuroraPg(AuroraPgDialect)),
            "global_aurora_pg" => Some(Self::GlobalAuroraPg(GlobalAuroraPgDialect)),
            "rds_pg" => Some(Self::RdsPg(RdsPgDialect)),
            "aurora_db_cluster_group_pg" => {
                Some(Self::AuroraDbClusterGroupPg(AuroraDbClusterGroupPgDialect))
            }
            "rds_multi_az_pg_cluster" => Some(Self::MultiAzClusterPg(MultiAzClusterPgDialect)),
            "mysql" => Some(Self::Mysql(MysqlDialect)),
            "aurora_mysql" => Some(Self::AuroraMysql(AuroraMysqlDialect)),
            "global_aurora_mysql" => Some(Self::GlobalAuroraMysql(GlobalAuroraMysqlDialect)),
            "rds_mysql" => Some(Self::RdsMysql(RdsMysqlDialect)),
            "aurora_db_cluster_group_mysql" => Some(Self::AuroraDbClusterGroupMysql(
                AuroraDbClusterGroupMysqlDialect,
            )),
            "rds_multi_az_mysql_cluster" => {
                Some(Self::MultiAzClusterMysql(MultiAzClusterMysqlDialect))
            }
            _ => None,
        }
    }

    /// All dialect codes a user may set via the `wrapper_dialect` property.
    /// `unknown` is intentionally excluded — it is only used transiently during
    /// dialect resolution and is never a valid user-specified value.
    pub fn valid_codes() -> &'static [&'static str] {
        &[
            "pg",
            "aurora_pg",
            "global_aurora_pg",
            "rds_pg",
            "aurora_db_cluster_group_pg",
            "rds_multi_az_pg_cluster",
            "mysql",
            "aurora_mysql",
            "global_aurora_mysql",
            "rds_mysql",
            "aurora_db_cluster_group_mysql",
            "rds_multi_az_mysql_cluster",
        ]
    }

    /// Return the dialect code string for this variant.
    pub fn code(&self) -> &'static str {
        match self {
            Self::Pg(_) => "pg",
            Self::AuroraPg(_) => "aurora_pg",
            Self::GlobalAuroraPg(_) => "global_aurora_pg",
            Self::RdsPg(_) => "rds_pg",
            Self::AuroraDbClusterGroupPg(_) => "aurora_db_cluster_group_pg",
            Self::MultiAzClusterPg(_) => "rds_multi_az_pg_cluster",
            Self::Mysql(_) => "mysql",
            Self::AuroraMysql(_) => "aurora_mysql",
            Self::GlobalAuroraMysql(_) => "global_aurora_mysql",
            Self::RdsMysql(_) => "rds_mysql",
            Self::AuroraDbClusterGroupMysql(_) => "aurora_db_cluster_group_mysql",
            Self::MultiAzClusterMysql(_) => "rds_multi_az_mysql_cluster",
            Self::Unknown => "unknown",
        }
    }

    /// Guess the initial dialect from the connection host without probing.
    pub fn guess_from_host(host: &str, is_postgres: bool) -> (Self, bool) {
        let url_type = rds_utils::identify_rds_type(host);

        if is_postgres {
            match url_type {
                // A global endpoint identifies a global database outright, so the dialect
                // is taken as confirmed rather than probed.
                RdsUrlType::RdsGlobalWriterCluster => {
                    (Self::GlobalAuroraPg(GlobalAuroraPgDialect), false)
                }
                RdsUrlType::RdsWriterCluster
                | RdsUrlType::RdsReaderCluster
                | RdsUrlType::RdsCustomCluster => (Self::AuroraPg(AuroraPgDialect), true),
                // A probe through the routing layer either fails or describes a member
                // cluster, so upgrading on its answer would move the host list off the
                // routing endpoint. The dialect is confirmed as resolved.
                RdsUrlType::RdsClusterGroupWriter | RdsUrlType::RdsClusterGroupReader => (
                    Self::AuroraDbClusterGroupPg(AuroraDbClusterGroupPgDialect),
                    false,
                ),
                // A data group endpoint reaches a real DB cluster, so probing applies.
                // An instance endpoint fronts no cluster topology, so it starts from RDS.
                RdsUrlType::RdsInstance
                | RdsUrlType::RdsDataGroupWriter
                | RdsUrlType::RdsDataGroupReader => (Self::RdsPg(RdsPgDialect), true),
                _ => (Self::Pg(PgDialect), true),
            }
        } else {
            match url_type {
                // A global endpoint identifies a global database outright, so the dialect
                // is taken as confirmed rather than probed.
                RdsUrlType::RdsGlobalWriterCluster => {
                    (Self::GlobalAuroraMysql(GlobalAuroraMysqlDialect), false)
                }
                RdsUrlType::RdsWriterCluster
                | RdsUrlType::RdsReaderCluster
                | RdsUrlType::RdsCustomCluster => (Self::AuroraMysql(AuroraMysqlDialect), true),
                // A probe through the routing layer either fails or describes a member
                // cluster, so upgrading on its answer would move the host list off the
                // routing endpoint. The dialect is confirmed as resolved.
                RdsUrlType::RdsClusterGroupWriter | RdsUrlType::RdsClusterGroupReader => (
                    Self::AuroraDbClusterGroupMysql(AuroraDbClusterGroupMysqlDialect),
                    false,
                ),
                // A data group endpoint reaches a real DB cluster, so probing applies.
                // An instance endpoint fronts no cluster topology, so it starts from RDS.
                RdsUrlType::RdsInstance
                | RdsUrlType::RdsDataGroupWriter
                | RdsUrlType::RdsDataGroupReader => (Self::RdsMysql(RdsMysqlDialect), true),
                _ => (Self::Mysql(MysqlDialect), true),
            }
        }
    }

    /// Try to upgrade to a more specific dialect by probing the connection.
    ///
    /// A candidate whose probe the server rejects counts the same as a probe that answers
    /// `false`. A server that routes only some statement types, or a role without catalog
    /// access, rejects the rest, and that rejection says the deployment is not that
    /// dialect. A network error still propagates, so a dead connection is never confirmed
    /// and cached as a dialect.
    pub async fn try_upgrade(&self, executor: &mut impl QueryExecutor) -> Result<Self, Error> {
        let mut current = *self;
        loop {
            let candidates = current.dialect_update_candidates();
            let mut upgraded = false;
            for &candidate in candidates {
                match candidate.is_dialect(executor).await {
                    Ok(true) => {
                        current = candidate;
                        upgraded = true;
                        break;
                    }
                    Ok(false) => {}
                    Err(e) => {
                        // Verify if the error is a network error or a dialect rejection. If it's a network error, propagate it.
                        let info = e.error_info();
                        let rejected = info.sql_state.as_deref().is_some_and(|sql_state| {
                            crate::error_manager::classify(candidate, sql_state, info.error_code)
                                != ErrorCategory::Network
                        });
                        if !rejected {
                            return Err(e);
                        }
                        log::trace!(
                            "[DatabaseDialect] database dialect detection query {} failed \
                             (SQLSTATE {}), trying the next database dialect candidate: {e}",
                            candidate.code(),
                            e.error_info().sql_state.as_deref().unwrap_or("none")
                        );
                    }
                }
            }
            if !upgraded {
                break;
            }
        }
        Ok(current)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::driver_dialect::query_executor::{MockQueryExecutor, SqlValue};
    use crate::host_info::HostRole;
    use rstest::rstest;
    use std::collections::HashSet;

    // ─── Pure method tests ───────────────────────────────────────────────────────

    #[rstest]
    #[case::pg(DatabaseDialect::Pg(PgDialect))]
    #[case::aurora_pg(DatabaseDialect::AuroraPg(AuroraPgDialect))]
    #[case::rds_pg(DatabaseDialect::RdsPg(RdsPgDialect))]
    #[case::global_aurora_pg(DatabaseDialect::GlobalAuroraPg(GlobalAuroraPgDialect))]
    fn test_pg_dialects_use_port_5432(#[case] dialect: DatabaseDialect) {
        assert_eq!(dialect.default_port(), 5432);
    }

    /// The driver layer reads the engine default through this lookup, so it has to
    /// agree with the dialects of the same family.
    #[rstest]
    #[case::postgres(DatabaseFamily::Postgres, 5432)]
    #[case::mysql(DatabaseFamily::Mysql, 3306)]
    fn default_port_for_matches_the_family(#[case] family: DatabaseFamily, #[case] expected: u16) {
        assert_eq!(DatabaseDialect::default_port_for(family), expected);
    }

    /// A cluster host and an instance host of the same Aurora cluster guess different
    /// dialects, and those dialects probe for different objects. Acting on the guess before
    /// it is confirmed can therefore bind blue/green monitoring to an object that does not
    /// exist on the deployment, which presents as "no deployment" rather than as an error.
    #[test]
    fn guess_from_host_differs_between_cluster_and_instance_endpoints() {
        let (cluster_dialect, cluster_can_update) = DatabaseDialect::guess_from_host(
            "cl-pg-bg-1.cluster-cx422ywmsto6.us-east-2.rds.amazonaws.com",
            true,
        );
        let (instance_dialect, instance_can_update) = DatabaseDialect::guess_from_host(
            "cl-pg-bg-1-instance-1.cx422ywmsto6.us-east-2.rds.amazonaws.com",
            true,
        );

        assert_eq!(cluster_dialect, DatabaseDialect::AuroraPg(AuroraPgDialect));
        assert_eq!(instance_dialect, DatabaseDialect::RdsPg(RdsPgDialect));

        // Both are guesses, so neither may be treated as authoritative.
        assert!(cluster_can_update);
        assert!(instance_can_update);

        let cluster_probe = cluster_dialect
            .blue_green_info()
            .expect("aurora pg supports blue/green")
            .status_exists_query;
        let instance_probe = instance_dialect
            .blue_green_info()
            .expect("rds pg supports blue/green")
            .status_exists_query;

        assert_ne!(
            cluster_probe, instance_probe,
            "the guessed dialect changes which object blue/green monitoring probes for"
        );
    }

    /// A data group endpoint reaches a real DB cluster, so it starts from the RDS
    /// dialect, which exposes no topology until a probe upgrades it.
    #[rstest]
    #[case::pg_data_group_writer(
        "database-test-name.XYZ.data-group.us-east-2.rds.amazonaws.com",
        true,
        DatabaseDialect::RdsPg(RdsPgDialect)
    )]
    #[case::pg_data_group_reader(
        "database-test-name.ro-XYZ.data-group.us-east-2.rds.amazonaws.com",
        true,
        DatabaseDialect::RdsPg(RdsPgDialect)
    )]
    #[case::mysql_data_group_writer(
        "database-test-name.XYZ.data-group.us-east-2.rds.amazonaws.com",
        false,
        DatabaseDialect::RdsMysql(RdsMysqlDialect)
    )]
    #[case::mysql_data_group_reader(
        "database-test-name.ro-XYZ.data-group.us-east-2.rds.amazonaws.com",
        false,
        DatabaseDialect::RdsMysql(RdsMysqlDialect)
    )]
    fn guess_from_host_treats_data_group_endpoints_as_rds(
        #[case] host: &str,
        #[case] is_postgres: bool,
        #[case] expected: DatabaseDialect,
    ) {
        let (dialect, can_update) = DatabaseDialect::guess_from_host(host, is_postgres);
        assert_eq!(dialect, expected);
        assert!(
            can_update,
            "a data group endpoint reaches a real cluster, so a probe can still identify it"
        );
        assert!(!dialect.supports_topology());
    }

    // ─── DB cluster group routing endpoints ──────────────────────────────────

    /// A probe through the routing layer either fails or describes a member cluster,
    /// so upgrading on its answer would move the host list off the routing endpoint.
    /// The endpoint keeps its cluster group dialect and is never queried to upgrade it.
    #[rstest]
    #[case::pg_writer(
        "group-test-name.rw-XYZ.db-cluster-group.us-east-2.rds.amazonaws.com",
        true,
        DatabaseDialect::AuroraDbClusterGroupPg(AuroraDbClusterGroupPgDialect)
    )]
    #[case::pg_reader(
        "group-test-name.ro-XYZ.db-cluster-group.us-east-2.rds.amazonaws.com",
        true,
        DatabaseDialect::AuroraDbClusterGroupPg(AuroraDbClusterGroupPgDialect)
    )]
    #[case::mysql_writer(
        "group-test-name.rw-XYZ.db-cluster-group.us-east-2.rds.amazonaws.com",
        false,
        DatabaseDialect::AuroraDbClusterGroupMysql(AuroraDbClusterGroupMysqlDialect)
    )]
    #[case::mysql_reader(
        "group-test-name.ro-XYZ.db-cluster-group.us-east-2.rds.amazonaws.com",
        false,
        DatabaseDialect::AuroraDbClusterGroupMysql(AuroraDbClusterGroupMysqlDialect)
    )]
    fn guess_from_host_pins_the_cluster_group_dialect(
        #[case] host: &str,
        #[case] is_postgres: bool,
        #[case] expected: DatabaseDialect,
    ) {
        let (dialect, can_update) = DatabaseDialect::guess_from_host(host, is_postgres);
        assert_eq!(dialect, expected);
        assert!(
            !can_update,
            "the router must never be probed for an upgrade"
        );
        assert!(
            dialect.dialect_update_candidates().is_empty(),
            "nothing to upgrade to, so the candidate list stays empty"
        );
        assert!(!dialect.supports_topology());
    }

    /// Both codes round-trip, so an application behind a router can pin the dialect
    /// with the `wrapper_dialect` property.
    #[rstest]
    #[case::pg(
        "aurora_db_cluster_group_pg",
        DatabaseDialect::AuroraDbClusterGroupPg(AuroraDbClusterGroupPgDialect)
    )]
    #[case::mysql(
        "aurora_db_cluster_group_mysql",
        DatabaseDialect::AuroraDbClusterGroupMysql(AuroraDbClusterGroupMysqlDialect)
    )]
    fn cluster_group_dialect_codes_round_trip(
        #[case] code: &str,
        #[case] expected: DatabaseDialect,
    ) {
        assert_eq!(DatabaseDialect::from_code(code), Some(expected));
        assert_eq!(expected.code(), code);
        assert!(DatabaseDialect::valid_codes().contains(&code));
    }

    #[rstest]
    #[case::mysql(DatabaseDialect::Mysql(MysqlDialect))]
    #[case::aurora_mysql(DatabaseDialect::AuroraMysql(AuroraMysqlDialect))]
    #[case::rds_mysql(DatabaseDialect::RdsMysql(RdsMysqlDialect))]
    #[case::global_aurora_mysql(DatabaseDialect::GlobalAuroraMysql(GlobalAuroraMysqlDialect))]
    fn test_mysql_dialects_use_port_3306(#[case] dialect: DatabaseDialect) {
        assert_eq!(dialect.default_port(), 3306);
    }

    #[rstest]
    #[case::pg(DatabaseDialect::Pg(PgDialect))]
    #[case::aurora_pg(DatabaseDialect::AuroraPg(AuroraPgDialect))]
    #[case::rds_pg(DatabaseDialect::RdsPg(RdsPgDialect))]
    #[case::mysql(DatabaseDialect::Mysql(MysqlDialect))]
    #[case::aurora_mysql(DatabaseDialect::AuroraMysql(AuroraMysqlDialect))]
    #[case::rds_mysql(DatabaseDialect::RdsMysql(RdsMysqlDialect))]
    #[case::global_aurora_pg(DatabaseDialect::GlobalAuroraPg(GlobalAuroraPgDialect))]
    #[case::global_aurora_mysql(DatabaseDialect::GlobalAuroraMysql(GlobalAuroraMysqlDialect))]
    fn test_dialect_update_candidates_are_unique(#[case] dialect: DatabaseDialect) {
        let candidates = dialect.dialect_update_candidates();
        let unique: HashSet<&DatabaseDialect> = candidates.iter().collect();
        assert_eq!(unique.len(), candidates.len());
    }

    #[rstest]
    #[case::aurora_pg(DatabaseDialect::AuroraPg(AuroraPgDialect), true)]
    #[case::aurora_mysql(DatabaseDialect::AuroraMysql(AuroraMysqlDialect), true)]
    #[case::pg(DatabaseDialect::Pg(PgDialect), false)]
    #[case::mysql(DatabaseDialect::Mysql(MysqlDialect), false)]
    #[case::rds_pg(DatabaseDialect::RdsPg(RdsPgDialect), false)]
    #[case::rds_mysql(DatabaseDialect::RdsMysql(RdsMysqlDialect), false)]
    // The global dialects answer `None` here on purpose; see
    // `test_global_dialects_withhold_the_regional_topology_info`.
    #[case::global_aurora_pg(DatabaseDialect::GlobalAuroraPg(GlobalAuroraPgDialect), false)]
    #[case::global_aurora_mysql(
        DatabaseDialect::GlobalAuroraMysql(GlobalAuroraMysqlDialect),
        false
    )]
    fn test_topology_query(#[case] dialect: DatabaseDialect, #[case] has_topology: bool) {
        assert_eq!(dialect.topology_query().is_some(), has_topology);
    }

    #[rstest]
    #[case::aurora_pg(DatabaseDialect::AuroraPg(AuroraPgDialect), true)]
    #[case::aurora_mysql(DatabaseDialect::AuroraMysql(AuroraMysqlDialect), true)]
    #[case::pg(DatabaseDialect::Pg(PgDialect), false)]
    #[case::mysql(DatabaseDialect::Mysql(MysqlDialect), false)]
    #[case::rds_pg(DatabaseDialect::RdsPg(RdsPgDialect), false)]
    #[case::rds_mysql(DatabaseDialect::RdsMysql(RdsMysqlDialect), false)]
    // The global dialects carry their writer-id query on `global_topology_info` instead;
    // see `test_global_dialects_reuse_the_regional_writer_probe`.
    #[case::global_aurora_pg(DatabaseDialect::GlobalAuroraPg(GlobalAuroraPgDialect), false)]
    #[case::global_aurora_mysql(
        DatabaseDialect::GlobalAuroraMysql(GlobalAuroraMysqlDialect),
        false
    )]
    fn test_writer_id_query(#[case] dialect: DatabaseDialect, #[case] has_writer_id: bool) {
        assert_eq!(dialect.writer_id_query().is_some(), has_writer_id);
    }

    #[rstest]
    #[case::aurora_pg(DatabaseDialect::AuroraPg(AuroraPgDialect), true)]
    #[case::aurora_mysql(DatabaseDialect::AuroraMysql(AuroraMysqlDialect), true)]
    #[case::pg(DatabaseDialect::Pg(PgDialect), false)]
    #[case::mysql(DatabaseDialect::Mysql(MysqlDialect), false)]
    #[case::rds_pg(DatabaseDialect::RdsPg(RdsPgDialect), false)]
    #[case::rds_mysql(DatabaseDialect::RdsMysql(RdsMysqlDialect), false)]
    #[case::global_aurora_pg(DatabaseDialect::GlobalAuroraPg(GlobalAuroraPgDialect), true)]
    #[case::global_aurora_mysql(DatabaseDialect::GlobalAuroraMysql(GlobalAuroraMysqlDialect), true)]
    fn test_supports_topology(#[case] dialect: DatabaseDialect, #[case] expected: bool) {
        assert_eq!(dialect.supports_topology(), expected);
    }

    // ─── Global Aurora dialect tests ─────────────────────────────────────────────

    /// Only the global dialects carry cross-region topology, and that is what the Global
    /// Aurora host list provider keys off when deciding it can operate.
    #[rstest]
    #[case::global_aurora_pg(DatabaseDialect::GlobalAuroraPg(GlobalAuroraPgDialect), true)]
    #[case::global_aurora_mysql(DatabaseDialect::GlobalAuroraMysql(GlobalAuroraMysqlDialect), true)]
    #[case::aurora_pg(DatabaseDialect::AuroraPg(AuroraPgDialect), false)]
    #[case::aurora_mysql(DatabaseDialect::AuroraMysql(AuroraMysqlDialect), false)]
    #[case::rds_pg(DatabaseDialect::RdsPg(RdsPgDialect), false)]
    #[case::rds_mysql(DatabaseDialect::RdsMysql(RdsMysqlDialect), false)]
    #[case::pg(DatabaseDialect::Pg(PgDialect), false)]
    #[case::mysql(DatabaseDialect::Mysql(MysqlDialect), false)]
    #[case::unknown(DatabaseDialect::Unknown, false)]
    fn test_global_topology_info_is_exclusive_to_global_dialects(
        #[case] dialect: DatabaseDialect,
        #[case] expected: bool,
    ) {
        assert_eq!(dialect.global_topology_info().is_some(), expected);
    }

    /// The global view reports lag and region where the regional view reports CPU and a
    /// last-update timestamp. Reading it with the regional five-column parser would
    /// misinterpret the region as a number, so the column set is pinned here.
    #[rstest]
    #[case::pg(DatabaseDialect::GlobalAuroraPg(GlobalAuroraPgDialect))]
    #[case::mysql(DatabaseDialect::GlobalAuroraMysql(GlobalAuroraMysqlDialect))]
    fn test_global_topology_query_selects_region_and_lag(#[case] dialect: DatabaseDialect) {
        let query = dialect.global_topology_info().unwrap().topology_query;

        assert!(query.contains("SERVER_ID"));
        assert!(query.contains("MASTER_SESSION_ID"));
        assert!(query.contains("VISIBILITY_LAG_IN_MSEC"));
        assert!(query.contains("AWS_REGION"));
        assert!(query.contains("aurora_global_db_instance_status"));
        assert!(!query.contains("LAST_UPDATE_TIMESTAMP"));
        assert!(!query.contains("CPU"));
    }

    /// The writer probe is inherited from the regional dialect, which resolves correctly
    /// against any member of the global cluster.
    /// A global cluster is still a blue/green-capable deployment, so the global dialects must
    /// keep their regional sibling's blue/green probe rather than dropping support.
    #[rstest]
    #[case::pg(
        DatabaseDialect::GlobalAuroraPg(GlobalAuroraPgDialect),
        DatabaseDialect::AuroraPg(AuroraPgDialect)
    )]
    #[case::mysql(
        DatabaseDialect::GlobalAuroraMysql(GlobalAuroraMysqlDialect),
        DatabaseDialect::AuroraMysql(AuroraMysqlDialect)
    )]
    fn test_global_dialects_keep_the_regional_blue_green_info(
        #[case] global: DatabaseDialect,
        #[case] regional: DatabaseDialect,
    ) {
        assert_eq!(global.blue_green_info(), regional.blue_green_info());
    }

    #[rstest]
    #[case::pg(
        DatabaseDialect::GlobalAuroraPg(GlobalAuroraPgDialect),
        DatabaseDialect::AuroraPg(AuroraPgDialect)
    )]
    #[case::mysql(
        DatabaseDialect::GlobalAuroraMysql(GlobalAuroraMysqlDialect),
        DatabaseDialect::AuroraMysql(AuroraMysqlDialect)
    )]
    fn test_global_dialects_reuse_the_regional_writer_probe(
        #[case] global: DatabaseDialect,
        #[case] regional: DatabaseDialect,
    ) {
        assert_eq!(
            global.global_topology_info().unwrap().writer_id_query,
            regional.writer_id_query().unwrap()
        );
    }

    /// Answering `topology_info` hands the caller the single-region topology parser, which
    /// would read the cross-region view's region column where it expects a number. The
    /// cross-region queries are reachable only through `global_topology_info`, which comes
    /// paired with a parser that understands them.
    #[rstest]
    #[case::pg(DatabaseDialect::GlobalAuroraPg(GlobalAuroraPgDialect))]
    #[case::mysql(DatabaseDialect::GlobalAuroraMysql(GlobalAuroraMysqlDialect))]
    fn test_global_dialects_withhold_the_regional_topology_info(#[case] dialect: DatabaseDialect) {
        assert!(dialect.topology_info().is_none());
        assert!(dialect.global_topology_info().is_some());
    }

    /// Region only becomes a meaningful dimension for a dialect backed by a global cluster,
    /// which is what gates accessible-region filtering and the wider convergence window.
    #[rstest]
    #[case::global_aurora_pg(DatabaseDialect::GlobalAuroraPg(GlobalAuroraPgDialect), true)]
    #[case::global_aurora_mysql(DatabaseDialect::GlobalAuroraMysql(GlobalAuroraMysqlDialect), true)]
    #[case::aurora_pg(DatabaseDialect::AuroraPg(AuroraPgDialect), false)]
    #[case::aurora_mysql(DatabaseDialect::AuroraMysql(AuroraMysqlDialect), false)]
    #[case::rds_pg(DatabaseDialect::RdsPg(RdsPgDialect), false)]
    #[case::rds_mysql(DatabaseDialect::RdsMysql(RdsMysqlDialect), false)]
    #[case::pg(DatabaseDialect::Pg(PgDialect), false)]
    #[case::mysql(DatabaseDialect::Mysql(MysqlDialect), false)]
    #[case::unknown(DatabaseDialect::Unknown, false)]
    fn test_spans_regions_is_true_only_for_global_dialects(
        #[case] dialect: DatabaseDialect,
        #[case] expected: bool,
    ) {
        assert_eq!(dialect.spans_regions(), expected);
    }

    #[rstest]
    #[case::pg(DatabaseDialect::GlobalAuroraPg(GlobalAuroraPgDialect))]
    #[case::mysql(DatabaseDialect::GlobalAuroraMysql(GlobalAuroraMysqlDialect))]
    fn test_global_dialects_use_the_global_aurora_provider(#[case] dialect: DatabaseDialect) {
        assert_eq!(
            dialect.host_list_provider_type(),
            HostListProviderType::GlobalAurora
        );
    }

    #[rstest]
    #[case::pg(
        "global_aurora_pg",
        DatabaseDialect::GlobalAuroraPg(GlobalAuroraPgDialect)
    )]
    #[case::mysql(
        "global_aurora_mysql",
        DatabaseDialect::GlobalAuroraMysql(GlobalAuroraMysqlDialect)
    )]
    fn test_global_dialect_codes_round_trip(#[case] code: &str, #[case] expected: DatabaseDialect) {
        assert_eq!(DatabaseDialect::from_code(code), Some(expected));
        assert_eq!(expected.code(), code);
        assert!(DatabaseDialect::valid_codes().contains(&code));
    }

    /// Detection requires the global objects to exist *and* the cluster to span more than
    /// one region; a single-region global-capable cluster is a regional cluster.
    #[rstest]
    #[case::two_regions(Some(2), true)]
    #[case::many_regions(Some(5), true)]
    #[case::one_region(Some(1), false)]
    #[case::no_regions(Some(0), false)]
    #[case::no_rows(None, false)]
    #[tokio::test]
    async fn test_global_aurora_pg_detection_requires_multiple_regions(
        #[case] region_count: Option<i64>,
        #[case] expected: bool,
    ) {
        let dialect = DatabaseDialect::GlobalAuroraPg(GlobalAuroraPgDialect);
        let mut mock = MockQueryExecutor::new();
        mock.expect_query_bool().returning(|_| Ok(Some(true)));
        mock.expect_check_exists().returning(|_| Ok(true));
        mock.expect_query_int().returning(move |_| Ok(region_count));

        assert_eq!(dialect.is_dialect(&mut mock).await.unwrap(), expected);
    }

    #[rstest]
    #[case::two_regions(Some(2), true)]
    #[case::one_region(Some(1), false)]
    #[case::no_rows(None, false)]
    #[tokio::test]
    async fn test_global_aurora_mysql_detection_requires_multiple_regions(
        #[case] region_count: Option<i64>,
        #[case] expected: bool,
    ) {
        let dialect = DatabaseDialect::GlobalAuroraMysql(GlobalAuroraMysqlDialect);
        let mut mock = MockQueryExecutor::new();
        mock.expect_check_exists().returning(|_| Ok(true));
        mock.expect_query_int().returning(move |_| Ok(region_count));

        assert_eq!(dialect.is_dialect(&mut mock).await.unwrap(), expected);
    }

    /// Without the Aurora extension there is nothing global to find, so the probe stops
    /// before looking for the status functions.
    #[tokio::test]
    async fn test_global_aurora_pg_detection_stops_without_aurora_utils() {
        let dialect = DatabaseDialect::GlobalAuroraPg(GlobalAuroraPgDialect);
        let mut mock = MockQueryExecutor::new();
        mock.expect_query_bool()
            .times(1)
            .returning(|_| Ok(Some(false)));
        mock.expect_check_exists().times(0);

        assert!(!dialect.is_dialect(&mut mock).await.unwrap());
    }

    /// Both status objects are required; the instance-status probe runs only after the
    /// cluster-status probe succeeds.
    #[tokio::test]
    async fn test_global_aurora_mysql_detection_requires_both_status_tables() {
        let dialect = DatabaseDialect::GlobalAuroraMysql(GlobalAuroraMysqlDialect);
        let mut mock = MockQueryExecutor::new();
        mock.expect_check_exists().times(1).returning(|_| Ok(false));
        mock.expect_query_int().times(0);

        assert!(!dialect.is_dialect(&mut mock).await.unwrap());
    }

    /// A broken connection must not read as "not a global database" — that would silently
    /// downgrade the dialect and disable cross-region topology.
    #[tokio::test]
    async fn test_global_aurora_detection_propagates_a_connection_failure() {
        let dialect = DatabaseDialect::GlobalAuroraMysql(GlobalAuroraMysqlDialect);
        let mut mock = MockQueryExecutor::new();
        mock.expect_check_exists().returning(|_| Ok(true));
        mock.expect_query_int().returning(|_| {
            Err(crate::errors::DriverError::without_info(
                std::io::Error::other("connection reset"),
            ))
        });

        assert!(dialect.is_dialect(&mut mock).await.is_err());
    }

    /// A status view that exists but cannot be read — most often a privilege problem —
    /// answers "not a global database" rather than failing dialect resolution, which would
    /// fail the connection for a cluster that is merely not global.
    #[rstest]
    #[case::insufficient_privilege("42501")]
    #[case::undefined_table("42S02")]
    #[tokio::test]
    async fn test_global_aurora_detection_treats_an_unreadable_status_view_as_not_global(
        #[case] sql_state: &str,
    ) {
        let dialect = DatabaseDialect::GlobalAuroraMysql(GlobalAuroraMysqlDialect);
        let sql_state = sql_state.to_string();
        let mut mock = MockQueryExecutor::new();
        mock.expect_check_exists().returning(|_| Ok(true));
        mock.expect_query_int().returning(move |_| {
            Err(crate::errors::DriverError::new(
                std::io::Error::other("cannot read status view"),
                crate::errors::ErrorInfo {
                    sql_state: Some(sql_state.clone()),
                    error_code: None,
                },
            ))
        });

        assert!(!dialect.is_dialect(&mut mock).await.unwrap());
    }

    /// The Aurora-utils probe is PostgreSQL-only, and the global PostgreSQL dialect is
    /// probed ahead of every MySQL candidate. A server that cannot parse it has answered
    /// "not a global PostgreSQL database", so dialect resolution must carry on to the next
    /// candidate rather than failing outright.
    #[tokio::test]
    async fn test_global_aurora_pg_detection_treats_an_unparsable_probe_as_not_global() {
        let dialect = DatabaseDialect::GlobalAuroraPg(GlobalAuroraPgDialect);
        let mut mock = MockQueryExecutor::new();
        mock.expect_query_bool().returning(|_| {
            Err(crate::errors::DriverError::new(
                std::io::Error::other("syntax error"),
                crate::errors::ErrorInfo {
                    sql_state: Some("42601".to_string()),
                    error_code: None,
                },
            ))
        });
        mock.expect_check_exists().times(0);

        assert!(!dialect.is_dialect(&mut mock).await.unwrap());
    }

    /// A broken connection must not read as "not a global database" on the first probe
    /// either, which would silently downgrade the dialect.
    #[tokio::test]
    async fn test_global_aurora_pg_detection_propagates_a_broken_connection() {
        let dialect = DatabaseDialect::GlobalAuroraPg(GlobalAuroraPgDialect);
        let mut mock = MockQueryExecutor::new();
        mock.expect_query_bool().returning(|_| {
            Err(crate::errors::DriverError::new(
                std::io::Error::other("connection does not exist"),
                crate::errors::ErrorInfo {
                    sql_state: Some("08006".to_string()),
                    error_code: None,
                },
            ))
        });

        assert!(dialect.is_dialect(&mut mock).await.is_err());
    }

    /// A failure outside class 42 is a real fault, not an answer about the deployment.
    #[tokio::test]
    async fn test_global_aurora_detection_propagates_a_connection_failure_sqlstate() {
        let dialect = DatabaseDialect::GlobalAuroraMysql(GlobalAuroraMysqlDialect);
        let mut mock = MockQueryExecutor::new();
        mock.expect_check_exists().returning(|_| Ok(true));
        mock.expect_query_int().returning(|_| {
            Err(crate::errors::DriverError::new(
                std::io::Error::other("connection does not exist"),
                crate::errors::ErrorInfo {
                    sql_state: Some("08006".to_string()),
                    error_code: None,
                },
            ))
        });

        assert!(dialect.is_dialect(&mut mock).await.is_err());
    }

    // ─── Async method tests using mockall's MockQueryExecutor ───────────────────

    #[rstest]
    #[case::pg(DatabaseDialect::Pg(PgDialect))]
    #[case::aurora_pg(DatabaseDialect::AuroraPg(AuroraPgDialect))]
    #[case::rds_pg(DatabaseDialect::RdsPg(RdsPgDialect))]
    #[case::mysql(DatabaseDialect::Mysql(MysqlDialect))]
    #[case::aurora_mysql(DatabaseDialect::AuroraMysql(AuroraMysqlDialect))]
    #[case::rds_mysql(DatabaseDialect::RdsMysql(RdsMysqlDialect))]
    #[case::global_aurora_pg(DatabaseDialect::GlobalAuroraPg(GlobalAuroraPgDialect))]
    #[case::global_aurora_mysql(DatabaseDialect::GlobalAuroraMysql(GlobalAuroraMysqlDialect))]
    #[tokio::test]
    async fn test_host_role_true_is_reader(#[case] dialect: DatabaseDialect) {
        let mut mock = MockQueryExecutor::new();
        mock.expect_query_bool().returning(|_| Ok(Some(true)));
        let role = dialect.host_role(&mut mock).await.unwrap();
        assert_eq!(role, HostRole::Reader);
    }

    #[rstest]
    #[case::pg(DatabaseDialect::Pg(PgDialect))]
    #[case::aurora_pg(DatabaseDialect::AuroraPg(AuroraPgDialect))]
    #[case::rds_pg(DatabaseDialect::RdsPg(RdsPgDialect))]
    #[case::mysql(DatabaseDialect::Mysql(MysqlDialect))]
    #[case::aurora_mysql(DatabaseDialect::AuroraMysql(AuroraMysqlDialect))]
    #[case::rds_mysql(DatabaseDialect::RdsMysql(RdsMysqlDialect))]
    #[case::global_aurora_pg(DatabaseDialect::GlobalAuroraPg(GlobalAuroraPgDialect))]
    #[case::global_aurora_mysql(DatabaseDialect::GlobalAuroraMysql(GlobalAuroraMysqlDialect))]
    #[tokio::test]
    async fn test_host_role_false_is_writer(#[case] dialect: DatabaseDialect) {
        let mut mock = MockQueryExecutor::new();
        mock.expect_query_bool().returning(|_| Ok(Some(false)));
        let role = dialect.host_role(&mut mock).await.unwrap();
        assert_eq!(role, HostRole::Writer);
    }

    #[rstest]
    #[case::pg(DatabaseDialect::Pg(PgDialect))]
    #[case::aurora_pg(DatabaseDialect::AuroraPg(AuroraPgDialect))]
    #[case::rds_pg(DatabaseDialect::RdsPg(RdsPgDialect))]
    #[case::mysql(DatabaseDialect::Mysql(MysqlDialect))]
    #[case::aurora_mysql(DatabaseDialect::AuroraMysql(AuroraMysqlDialect))]
    #[case::rds_mysql(DatabaseDialect::RdsMysql(RdsMysqlDialect))]
    #[case::global_aurora_pg(DatabaseDialect::GlobalAuroraPg(GlobalAuroraPgDialect))]
    #[case::global_aurora_mysql(DatabaseDialect::GlobalAuroraMysql(GlobalAuroraMysqlDialect))]
    #[tokio::test]
    async fn test_host_role_returns_error_on_none(#[case] dialect: DatabaseDialect) {
        let mut mock = MockQueryExecutor::new();
        mock.expect_query_bool().returning(|_| Ok(None));
        let result = dialect.host_role(&mut mock).await;
        assert!(result.is_err());
    }

    #[rstest]
    #[case::pg(DatabaseDialect::Pg(PgDialect))]
    #[case::aurora_pg(DatabaseDialect::AuroraPg(AuroraPgDialect))]
    #[case::rds_pg(DatabaseDialect::RdsPg(RdsPgDialect))]
    #[case::mysql(DatabaseDialect::Mysql(MysqlDialect))]
    #[case::aurora_mysql(DatabaseDialect::AuroraMysql(AuroraMysqlDialect))]
    #[case::rds_mysql(DatabaseDialect::RdsMysql(RdsMysqlDialect))]
    #[case::global_aurora_pg(DatabaseDialect::GlobalAuroraPg(GlobalAuroraPgDialect))]
    #[case::global_aurora_mysql(DatabaseDialect::GlobalAuroraMysql(GlobalAuroraMysqlDialect))]
    #[tokio::test]
    async fn test_host_id_preserves_returned_string_pair(#[case] dialect: DatabaseDialect) {
        let mut mock = MockQueryExecutor::new();
        mock.expect_query_string_pair().returning(|_| {
            Ok(Some((
                "instance-1".to_string(),
                "instance-1.cluster.rds.amazonaws.com".to_string(),
            )))
        });
        let result = dialect.host_id(&mut mock).await.unwrap();
        assert_eq!(
            result,
            Some((
                "instance-1".to_string(),
                "instance-1.cluster.rds.amazonaws.com".to_string()
            ))
        );
    }

    #[rstest]
    #[case::pg(DatabaseDialect::Pg(PgDialect))]
    #[case::aurora_pg(DatabaseDialect::AuroraPg(AuroraPgDialect))]
    #[case::rds_pg(DatabaseDialect::RdsPg(RdsPgDialect))]
    #[case::mysql(DatabaseDialect::Mysql(MysqlDialect))]
    #[case::aurora_mysql(DatabaseDialect::AuroraMysql(AuroraMysqlDialect))]
    #[case::rds_mysql(DatabaseDialect::RdsMysql(RdsMysqlDialect))]
    #[case::global_aurora_pg(DatabaseDialect::GlobalAuroraPg(GlobalAuroraPgDialect))]
    #[case::global_aurora_mysql(DatabaseDialect::GlobalAuroraMysql(GlobalAuroraMysqlDialect))]
    #[tokio::test]
    async fn test_host_id_returns_none_when_executor_returns_none(
        #[case] dialect: DatabaseDialect,
    ) {
        let mut mock = MockQueryExecutor::new();
        mock.expect_query_string_pair().returning(|_| Ok(None));
        let result = dialect.host_id(&mut mock).await.unwrap();
        assert_eq!(result, None);
    }

    #[tokio::test]
    async fn test_aurora_pg_is_dialect_short_circuits_on_first_failure() {
        let dialect = DatabaseDialect::AuroraPg(AuroraPgDialect);
        let mut mock = MockQueryExecutor::new();
        mock.expect_check_exists().times(1).returning(|_| Ok(false));
        let result = dialect.is_dialect(&mut mock).await.unwrap();
        assert!(!result);
    }

    #[tokio::test]
    async fn test_aurora_pg_is_dialect_short_circuits_on_second_failure() {
        let dialect = DatabaseDialect::AuroraPg(AuroraPgDialect);
        let mut mock = MockQueryExecutor::new();
        mock.expect_check_exists().times(1).returning(|_| Ok(true));
        mock.expect_query_bool()
            .times(1)
            .returning(|_| Ok(Some(false)));
        let result = dialect.is_dialect(&mut mock).await.unwrap();
        assert!(!result);
    }

    #[tokio::test]
    async fn test_aurora_pg_is_dialect_succeeds_when_all_checks_pass() {
        let dialect = DatabaseDialect::AuroraPg(AuroraPgDialect);
        let mut mock = MockQueryExecutor::new();
        mock.expect_check_exists().times(2).returning(|_| Ok(true));
        mock.expect_query_bool()
            .times(1)
            .returning(|_| Ok(Some(true)));
        let result = dialect.is_dialect(&mut mock).await.unwrap();
        assert!(result);
    }

    #[tokio::test]
    async fn test_rds_pg_is_dialect_short_circuits_on_first_failure() {
        let dialect = DatabaseDialect::RdsPg(RdsPgDialect);
        let mut mock = MockQueryExecutor::new();
        mock.expect_check_exists().times(1).returning(|_| Ok(false));
        let result = dialect.is_dialect(&mut mock).await.unwrap();
        assert!(!result);
    }

    #[tokio::test]
    async fn test_rds_pg_is_dialect_succeeds_when_rds_tools_present_without_aurora_utils() {
        let dialect = DatabaseDialect::RdsPg(RdsPgDialect);
        let mut mock = MockQueryExecutor::new();
        mock.expect_check_exists().times(1).returning(|_| Ok(true));
        mock.expect_query_rows()
            .times(1)
            .returning(|_| Ok(vec![vec![SqlValue::Bool(true), SqlValue::Bool(false)]]));
        let result = dialect.is_dialect(&mut mock).await.unwrap();
        assert!(result);
    }

    #[tokio::test]
    async fn test_rds_pg_is_dialect_fails_when_aurora_utils_also_present() {
        let dialect = DatabaseDialect::RdsPg(RdsPgDialect);
        let mut mock = MockQueryExecutor::new();
        mock.expect_check_exists().times(1).returning(|_| Ok(true));
        mock.expect_query_rows()
            .times(1)
            .returning(|_| Ok(vec![vec![SqlValue::Bool(true), SqlValue::Bool(true)]]));
        let result = dialect.is_dialect(&mut mock).await.unwrap();
        assert!(!result);
    }

    #[tokio::test]
    async fn test_rds_pg_is_dialect_fails_when_extensions_row_absent() {
        let dialect = DatabaseDialect::RdsPg(RdsPgDialect);
        let mut mock = MockQueryExecutor::new();
        mock.expect_check_exists().times(1).returning(|_| Ok(true));
        mock.expect_query_rows().times(1).returning(|_| Ok(vec![]));
        let result = dialect.is_dialect(&mut mock).await.unwrap();
        assert!(!result);
    }

    /// One `SHOW VARIABLES` row: `(Variable_name, Value)`.
    fn show_variable_row(name: &str, value: SqlValue) -> Vec<SqlValue> {
        vec![SqlValue::Text(name.to_string()), value]
    }

    fn text(value: &str) -> SqlValue {
        SqlValue::Text(value.to_string())
    }

    /// Mock answering the RDS MySQL detection queries. `report_host` of `None` asserts the
    /// query is never sent.
    fn mock_for_rds_mysql(
        version_comment: Vec<Vec<SqlValue>>,
        report_host: Option<Vec<Vec<SqlValue>>>,
    ) -> MockQueryExecutor {
        use crate::database_dialect::constants::{
            RDS_MYSQL_REPORT_HOST_QUERY, RDS_MYSQL_VERSION_CHECK_QUERY,
        };
        let mut mock = MockQueryExecutor::new();
        mock.expect_query_rows()
            .withf(|sql| sql == RDS_MYSQL_VERSION_CHECK_QUERY)
            .times(1)
            .return_once(move |_| Ok(version_comment));
        match report_host {
            Some(rows) => {
                mock.expect_query_rows()
                    .withf(|sql| sql == RDS_MYSQL_REPORT_HOST_QUERY)
                    .times(1)
                    .return_once(move |_| Ok(rows));
            }
            None => {
                mock.expect_query_rows()
                    .withf(|sql| sql == RDS_MYSQL_REPORT_HOST_QUERY)
                    .times(0);
            }
        }
        mock
    }

    #[rstest]
    #[case::rds_mysql(
        vec![show_variable_row("version_comment", text("Source distribution"))],
        Some(vec![show_variable_row("report_host", text(""))]),
        true
    )]
    #[case::report_host_null(
        vec![show_variable_row("version_comment", text("source distribution"))],
        Some(vec![show_variable_row("report_host", SqlValue::Null)]),
        true
    )]
    #[case::report_host_set_on_multi_az_cluster(
        vec![show_variable_row("version_comment", text("Source distribution"))],
        Some(vec![show_variable_row("report_host", text("10.0.0.1"))]),
        false
    )]
    #[case::report_host_row_absent(
        vec![show_variable_row("version_comment", text("Source distribution"))],
        Some(vec![]),
        false
    )]
    #[case::community_mysql(
        vec![show_variable_row("version_comment", text("MySQL Community Server (GPL)"))],
        None,
        false
    )]
    #[case::invalid_version_comment(
        vec![show_variable_row("version_comment", text("Invalid"))],
        None,
        false
    )]
    #[case::version_comment_null(
        vec![show_variable_row("version_comment", SqlValue::Null)],
        None,
        false
    )]
    #[case::version_comment_row_absent(vec![], None, false)]
    #[tokio::test]
    async fn test_rds_mysql_is_dialect_reads_show_variables_values(
        #[case] version_comment: Vec<Vec<SqlValue>>,
        #[case] report_host: Option<Vec<Vec<SqlValue>>>,
        #[case] expected: bool,
    ) {
        let dialect = DatabaseDialect::RdsMysql(RdsMysqlDialect);
        let mut mock = mock_for_rds_mysql(version_comment, report_host);
        let result = dialect.is_dialect(&mut mock).await;
        assert!(matches!(result, Ok(is_dialect) if is_dialect == expected));
    }

    #[tokio::test]
    async fn test_rds_mysql_is_dialect_propagates_a_connection_failure() {
        let dialect = DatabaseDialect::RdsMysql(RdsMysqlDialect);
        let mut mock = MockQueryExecutor::new();
        mock.expect_query_rows().times(1).returning(|_| {
            Err(crate::errors::DriverError::without_info(
                std::io::Error::other("connection reset"),
            ))
        });
        let result = dialect.is_dialect(&mut mock).await;
        assert!(result.is_err());
    }

    /// From a plain MySQL starting point (an IP or custom DNS name), an RDS MySQL instance
    /// resolves to the RDS dialect once the Aurora, global and Multi-AZ checks fail.
    #[tokio::test]
    async fn test_try_upgrade_from_mysql_to_rds_mysql() {
        let dialect = DatabaseDialect::Mysql(MysqlDialect);
        let mut mock = mock_for_rds_mysql(
            vec![show_variable_row(
                "version_comment",
                text("Source distribution"),
            )],
            Some(vec![show_variable_row("report_host", text(""))]),
        );
        mock.expect_check_exists().returning(|_| Ok(false));
        let result = dialect.try_upgrade(&mut mock).await;
        assert!(matches!(
            result,
            Ok(DatabaseDialect::RdsMysql(RdsMysqlDialect))
        ));
    }

    /// A mock whose every probe fails with `sql_state`.
    fn mock_rejecting_every_probe(sql_state: &'static str) -> MockQueryExecutor {
        fn error(sql_state: &str) -> crate::errors::DriverError {
            crate::errors::DriverError::new(
                std::io::Error::other("statement type is not yet supported"),
                crate::errors::ErrorInfo {
                    sql_state: Some(sql_state.to_string()),
                    error_code: None,
                },
            )
        }
        let mut mock = MockQueryExecutor::new();
        mock.expect_check_exists()
            .returning(move |_| Err(error(sql_state)));
        mock.expect_query_bool()
            .returning(move |_| Err(error(sql_state)));
        mock.expect_query_int()
            .returning(move |_| Err(error(sql_state)));
        mock.expect_query_rows()
            .returning(move |_| Err(error(sql_state)));
        mock.expect_query_string()
            .returning(move |_| Err(error(sql_state)));
        mock
    }

    /// A server rejects the probe statements: a routing endpoint reached through a custom
    /// domain, or a role without catalog access. The rejection is an answer about the
    /// deployment, so the connection keeps the guessed dialect instead of failing.
    #[rstest]
    #[case::pg_feature_not_supported(DatabaseDialect::Pg(PgDialect), "0A000")]
    #[case::pg_internal_error(DatabaseDialect::Pg(PgDialect), "XX000")]
    #[case::rds_pg(DatabaseDialect::RdsPg(RdsPgDialect), "0A000")]
    #[case::mysql_not_supported(DatabaseDialect::Mysql(MysqlDialect), "42000")]
    #[case::rds_mysql(DatabaseDialect::RdsMysql(RdsMysqlDialect), "HY000")]
    #[tokio::test]
    async fn test_try_upgrade_keeps_the_dialect_when_every_probe_is_rejected(
        #[case] dialect: DatabaseDialect,
        #[case] sql_state: &'static str,
    ) {
        let mut mock = mock_rejecting_every_probe(sql_state);
        assert_eq!(dialect.try_upgrade(&mut mock).await.unwrap(), dialect);
    }

    /// A broken connection must still fail dialect resolution, so it is never cached as
    /// the endpoint's dialect.
    #[rstest]
    #[case::pg_connection_failure(DatabaseDialect::Pg(PgDialect), "08006")]
    #[case::pg_admin_shutdown(DatabaseDialect::RdsPg(RdsPgDialect), "57P01")]
    #[case::mysql_connection_failure(DatabaseDialect::Mysql(MysqlDialect), "08S01")]
    #[tokio::test]
    async fn test_try_upgrade_propagates_a_network_error(
        #[case] dialect: DatabaseDialect,
        #[case] sql_state: &'static str,
    ) {
        let mut mock = mock_rejecting_every_probe(sql_state);
        assert!(dialect.try_upgrade(&mut mock).await.is_err());
    }

    /// An error without a SQLSTATE never carried the server's answer.
    #[tokio::test]
    async fn test_try_upgrade_propagates_an_error_without_sqlstate() {
        let dialect = DatabaseDialect::Pg(PgDialect);
        let mut mock = MockQueryExecutor::new();
        mock.expect_query_bool().returning(|_| {
            Err(crate::errors::DriverError::without_info(
                std::io::Error::other("connection reset"),
            ))
        });
        assert!(dialect.try_upgrade(&mut mock).await.is_err());
    }

    #[rstest]
    #[case::community_mysql(
        vec![show_variable_row("version_comment", text("MySQL Community Server (GPL)"))],
        true
    )]
    #[case::mixed_case(
        vec![show_variable_row("version_comment", text("mysql community server"))],
        true
    )]
    #[case::mariadb(
        vec![show_variable_row("version_comment", text("MariaDB Server"))],
        false
    )]
    #[case::invalid_version_comment(
        vec![show_variable_row("version_comment", text("Invalid"))],
        false
    )]
    #[case::rds_build(
        vec![show_variable_row("version_comment", text("Source distribution"))],
        false
    )]
    #[case::version_comment_null(
        vec![show_variable_row("version_comment", SqlValue::Null)],
        false
    )]
    #[case::no_rows(vec![], false)]
    #[tokio::test]
    async fn test_mysql_is_dialect_reads_version_comment_value(
        #[case] version_comment: Vec<Vec<SqlValue>>,
        #[case] expected: bool,
    ) {
        use crate::database_dialect::constants::MYSQL_VERSION_QUERY;
        let dialect = DatabaseDialect::Mysql(MysqlDialect);
        let mut mock = MockQueryExecutor::new();
        mock.expect_query_rows()
            .withf(|sql| sql == MYSQL_VERSION_QUERY)
            .times(1)
            .return_once(move |_| Ok(version_comment));
        let result = dialect.is_dialect(&mut mock).await;
        assert!(matches!(result, Ok(is_dialect) if is_dialect == expected));
    }

    #[tokio::test]
    async fn test_mysql_is_dialect_propagates_a_connection_failure() {
        let dialect = DatabaseDialect::Mysql(MysqlDialect);
        let mut mock = MockQueryExecutor::new();
        mock.expect_query_rows().times(1).returning(|_| {
            Err(crate::errors::DriverError::without_info(
                std::io::Error::other("connection reset"),
            ))
        });
        let result = dialect.is_dialect(&mut mock).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_aurora_mysql_is_dialect_delegates_to_check_exists() {
        let dialect = DatabaseDialect::AuroraMysql(AuroraMysqlDialect);
        let mut mock = MockQueryExecutor::new();
        mock.expect_check_exists().times(1).returning(|_| Ok(true));
        let result = dialect.is_dialect(&mut mock).await.unwrap();
        assert!(result);
    }

    // ─── try_upgrade tests ───────────────────────────────────────────────────────

    /// Answer each existence probe by the object it names, so a test states what the
    /// deployment looks like rather than how many probes the candidate chain happens to
    /// make.
    fn mock_for_pg_objects(
        pg_proc: bool,
        aurora_replica_status: bool,
        aurora_global_db: bool,
    ) -> MockQueryExecutor {
        let mut mock = MockQueryExecutor::new();
        mock.expect_check_exists().returning(move |sql| {
            if sql.contains("pg_proc") {
                Ok(pg_proc)
            } else if sql.contains("aurora_replica_status") {
                Ok(aurora_replica_status)
            } else if sql.contains("aurora_global_db") {
                Ok(aurora_global_db)
            } else {
                Ok(false)
            }
        });
        mock
    }

    #[tokio::test]
    async fn test_try_upgrade_from_pg_to_aurora_pg() {
        let dialect = DatabaseDialect::Pg(PgDialect);
        // Aurora, but not a global database: the global status functions are absent.
        let mut mock = mock_for_pg_objects(true, true, false);
        mock.expect_query_bool().returning(|_| Ok(Some(true)));
        // RdsPg reads (rds_tools, aurora_stat_utils); aurora_stat_utils present rules it out.
        mock.expect_query_rows()
            .returning(|_| Ok(vec![vec![SqlValue::Bool(true), SqlValue::Bool(true)]]));
        mock.expect_query_string().returning(|_| Ok(None));
        let result = dialect.try_upgrade(&mut mock).await.unwrap();
        assert_eq!(result, DatabaseDialect::AuroraPg(AuroraPgDialect));
    }

    /// The global dialect is probed ahead of the regional one, so a multi-region cluster
    /// settles on it rather than on Aurora PostgreSQL.
    #[tokio::test]
    async fn test_try_upgrade_from_pg_to_global_aurora_pg() {
        let dialect = DatabaseDialect::Pg(PgDialect);
        let mut mock = mock_for_pg_objects(true, true, true);
        mock.expect_query_bool().returning(|_| Ok(Some(true)));
        mock.expect_query_int().returning(|_| Ok(Some(2)));
        let result = dialect.try_upgrade(&mut mock).await.unwrap();
        assert_eq!(
            result,
            DatabaseDialect::GlobalAuroraPg(GlobalAuroraPgDialect)
        );
    }

    /// A global-capable engine spanning a single region is not a global database.
    #[tokio::test]
    async fn test_try_upgrade_stops_at_aurora_pg_for_a_single_region_cluster() {
        let dialect = DatabaseDialect::Pg(PgDialect);
        let mut mock = mock_for_pg_objects(true, true, true);
        mock.expect_query_bool().returning(|_| Ok(Some(true)));
        mock.expect_query_int().returning(|_| Ok(Some(1)));
        mock.expect_query_rows()
            .returning(|_| Ok(vec![vec![SqlValue::Bool(true), SqlValue::Bool(true)]]));
        mock.expect_query_string().returning(|_| Ok(None));
        let result = dialect.try_upgrade(&mut mock).await.unwrap();
        assert_eq!(result, DatabaseDialect::AuroraPg(AuroraPgDialect));
    }

    #[tokio::test]
    async fn test_try_upgrade_from_pg_to_rds_pg_when_aurora_fails() {
        let dialect = DatabaseDialect::Pg(PgDialect);
        // RDS PostgreSQL: no Aurora objects at all.
        let mut mock = mock_for_pg_objects(true, false, false);
        mock.expect_query_bool().returning(|_| Ok(Some(false)));
        mock.expect_query_rows()
            .returning(|_| Ok(vec![vec![SqlValue::Bool(true), SqlValue::Bool(false)]]));
        mock.expect_query_string().returning(|_| Ok(None));
        let result = dialect.try_upgrade(&mut mock).await.unwrap();
        assert_eq!(result, DatabaseDialect::RdsPg(RdsPgDialect));
    }

    #[tokio::test]
    async fn test_try_upgrade_no_upgrade_available() {
        let dialect = DatabaseDialect::Pg(PgDialect);
        let mut mock = mock_for_pg_objects(false, false, false);
        mock.expect_query_bool().returning(|_| Ok(Some(false)));
        mock.expect_query_string().returning(|_| Ok(None));
        let result = dialect.try_upgrade(&mut mock).await.unwrap();
        assert_eq!(result, DatabaseDialect::Pg(PgDialect));
    }

    /// Aurora MySQL's only candidate is the global dialect, so it stays put when the
    /// cluster is not a global database.
    #[tokio::test]
    async fn test_try_upgrade_aurora_mysql_stays_when_not_global() {
        let dialect = DatabaseDialect::AuroraMysql(AuroraMysqlDialect);
        let mut mock = MockQueryExecutor::new();
        mock.expect_check_exists().returning(|_| Ok(false));
        let result = dialect.try_upgrade(&mut mock).await.unwrap();
        assert_eq!(result, DatabaseDialect::AuroraMysql(AuroraMysqlDialect));
    }

    /// Aurora MySQL used to be terminal, which left a global MySQL cluster unable to reach
    /// its dialect once the endpoint had resolved to the regional one.
    #[tokio::test]
    async fn test_try_upgrade_from_aurora_mysql_to_global_aurora_mysql() {
        let dialect = DatabaseDialect::AuroraMysql(AuroraMysqlDialect);
        let mut mock = MockQueryExecutor::new();
        mock.expect_check_exists().returning(|_| Ok(true));
        mock.expect_query_int().returning(|_| Ok(Some(3)));
        let result = dialect.try_upgrade(&mut mock).await.unwrap();
        assert_eq!(
            result,
            DatabaseDialect::GlobalAuroraMysql(GlobalAuroraMysqlDialect)
        );
    }

    #[tokio::test]
    async fn test_try_upgrade_from_mysql_to_aurora_mysql() {
        let dialect = DatabaseDialect::Mysql(MysqlDialect);
        let mut mock = MockQueryExecutor::new();
        mock.expect_check_exists().returning(|_| Ok(true));
        mock.expect_check_writer_id_exists()
            .returning(|_, _| Ok(true));
        mock.expect_query_rows().returning(|_| Ok(vec![]));
        // The global tables exist but span one region, so the global dialect does not match.
        mock.expect_query_int().returning(|_| Ok(Some(1)));
        mock.expect_query_string().returning(|_| Ok(None));
        // No `report_host` row, so the Multi-AZ cluster dialect does not match.
        mock.expect_query_rows().returning(|_| Ok(vec![]));
        let result = dialect.try_upgrade(&mut mock).await.unwrap();
        assert_eq!(result, DatabaseDialect::AuroraMysql(AuroraMysqlDialect));
    }

    fn report_host_row(value: &str) -> Vec<SqlValue> {
        vec![
            SqlValue::Text("report_host".to_string()),
            SqlValue::Text(value.to_string()),
        ]
    }

    #[rstest]
    #[case::report_host_set(Ok(vec![report_host_row("10.0.0.1")]), true)]
    #[case::report_host_empty(Ok(vec![report_host_row("")]), false)]
    #[case::report_host_null(
        Ok(vec![vec![SqlValue::Text("report_host".to_string()), SqlValue::Null]]),
        false
    )]
    #[case::no_rows(Ok(vec![]), false)]
    #[case::query_fails(
        Err(crate::errors::DriverError::without_info(std::io::Error::other("connection reset"),)),
        false
    )]
    #[tokio::test]
    async fn test_multi_az_cluster_mysql_is_dialect_reads_report_host_value(
        #[case] report_host: Result<Vec<Vec<SqlValue>>, crate::errors::DriverError>,
        #[case] expected: bool,
    ) {
        let dialect = DatabaseDialect::MultiAzClusterMysql(MultiAzClusterMysqlDialect);
        let mut mock = MockQueryExecutor::new();
        mock.expect_check_exists().times(2).returning(|_| Ok(true));
        let mut report_host = Some(report_host);
        mock.expect_query_rows()
            .times(1)
            .returning(move |_| report_host.take().expect("query_rows called once"));
        let result = dialect.is_dialect(&mut mock).await;
        assert!(matches!(result, Ok(is_dialect) if is_dialect == expected));
    }

    #[tokio::test]
    async fn test_multi_az_cluster_mysql_is_dialect_short_circuits_without_topology_table() {
        let dialect = DatabaseDialect::MultiAzClusterMysql(MultiAzClusterMysqlDialect);
        let mut mock = MockQueryExecutor::new();
        mock.expect_check_exists().returning(|_| Ok(false));
        mock.expect_query_rows().times(0);
        let result = dialect.is_dialect(&mut mock).await;
        assert!(matches!(result, Ok(false)));
    }

    #[tokio::test]
    async fn test_try_upgrade_from_mysql_to_global_aurora_mysql() {
        let dialect = DatabaseDialect::Mysql(MysqlDialect);
        let mut mock = MockQueryExecutor::new();
        mock.expect_check_exists().returning(|_| Ok(true));
        mock.expect_query_int().returning(|_| Ok(Some(2)));
        let result = dialect.try_upgrade(&mut mock).await.unwrap();
        assert_eq!(
            result,
            DatabaseDialect::GlobalAuroraMysql(GlobalAuroraMysqlDialect)
        );
    }

    /// The global dialects are terminal, which is what keeps `try_upgrade`'s loop from
    /// cycling between a regional dialect and its global sibling.
    #[rstest]
    #[case::pg(DatabaseDialect::GlobalAuroraPg(GlobalAuroraPgDialect))]
    #[case::mysql(DatabaseDialect::GlobalAuroraMysql(GlobalAuroraMysqlDialect))]
    fn test_global_dialects_are_terminal(#[case] dialect: DatabaseDialect) {
        assert!(dialect.dialect_update_candidates().is_empty());
    }

    // ─── guess_from_host tests ───────────────────────────────────────────────────

    #[rstest]
    #[case::aurora_pg_writer(
        "mydb.cluster-abc123.us-east-1.rds.amazonaws.com",
        true,
        DatabaseDialect::AuroraPg(AuroraPgDialect),
        true
    )]
    #[case::aurora_pg_reader(
        "mydb.cluster-ro-abc123.us-east-1.rds.amazonaws.com",
        true,
        DatabaseDialect::AuroraPg(AuroraPgDialect),
        true
    )]
    #[case::rds_pg_instance(
        "mydb-instance-1.abc123.us-east-1.rds.amazonaws.com",
        true,
        DatabaseDialect::RdsPg(RdsPgDialect),
        true
    )]
    #[case::plain_pg("localhost", true, DatabaseDialect::Pg(PgDialect), true)]
    #[case::ip_pg("192.168.1.1", true, DatabaseDialect::Pg(PgDialect), true)]
    #[case::aurora_mysql_cluster(
        "mydb.cluster-abc123.us-east-1.rds.amazonaws.com",
        false,
        DatabaseDialect::AuroraMysql(AuroraMysqlDialect),
        true
    )]
    #[case::rds_mysql_instance(
        "mydb-instance-1.abc123.us-east-1.rds.amazonaws.com",
        false,
        DatabaseDialect::RdsMysql(RdsMysqlDialect),
        true
    )]
    #[case::plain_mysql("mysql.example.com", false, DatabaseDialect::Mysql(MysqlDialect), true)]
    // A global endpoint names a global database outright, so the global dialect is taken
    // as confirmed without probing.
    #[case::global_pg(
        "my-global-db.global-abc123.global.rds.amazonaws.com",
        true,
        DatabaseDialect::GlobalAuroraPg(GlobalAuroraPgDialect),
        false
    )]
    #[case::global_mysql(
        "my-global-db.global-abc123.global.rds.amazonaws.com",
        false,
        DatabaseDialect::GlobalAuroraMysql(GlobalAuroraMysqlDialect),
        false
    )]
    #[case::china_pg(
        "mydb.cluster-abc123.rds.cn-northwest-1.amazonaws.com.cn",
        true,
        DatabaseDialect::AuroraPg(AuroraPgDialect),
        true
    )]
    #[case::custom_cluster(
        "my-alias.cluster-custom-abc123.us-east-1.rds.amazonaws.com",
        true,
        DatabaseDialect::AuroraPg(AuroraPgDialect),
        true
    )]
    fn test_guess_from_host(
        #[case] host: &str,
        #[case] is_postgres: bool,
        #[case] expected_dialect: DatabaseDialect,
        #[case] expected_can_upgrade: bool,
    ) {
        let (dialect, can_upgrade) = DatabaseDialect::guess_from_host(host, is_postgres);
        assert_eq!(dialect, expected_dialect);
        assert_eq!(can_upgrade, expected_can_upgrade);
    }
}
