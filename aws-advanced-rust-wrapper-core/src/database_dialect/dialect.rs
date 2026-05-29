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

use crate::database_dialect::aurora_mysql_dialect::AuroraMysqlDialect;
use crate::database_dialect::aurora_pg_dialect::AuroraPgDialect;
use crate::database_dialect::dialect_trait::{Dialect, TopologyDialect};
use crate::database_dialect::mysql_dialect::MysqlDialect;
use crate::database_dialect::pg_dialect::PgDialect;
use crate::database_dialect::rds_mysql_dialect::RdsMysqlDialect;
use crate::database_dialect::rds_pg_dialect::RdsPgDialect;
use crate::driver_dialect::query_executor::QueryExecutor;
use crate::host_info::{HostRole, HostSpec};
use crate::plugins::PluginError;
use crate::properties::Properties;
use crate::rds_utils::{RdsUrlType, RdsUtils};

// ─── Delegation macro ────────────────────────────────────────────────────────

/// Delegates a method call to the inner dialect struct for all variants.
macro_rules! delegate {
    ($self:expr, $method:ident $(, $arg:expr)*) => {
        match $self {
            DatabaseDialect::Pg(d) => d.$method($($arg),*),
            DatabaseDialect::AuroraPg(d) => d.$method($($arg),*),
            DatabaseDialect::RdsPg(d) => d.$method($($arg),*),
            DatabaseDialect::Mysql(d) => d.$method($($arg),*),
            DatabaseDialect::AuroraMysql(d) => d.$method($($arg),*),
            DatabaseDialect::RdsMysql(d) => d.$method($($arg),*),
        }
    };
}

/// Same as `delegate!` but for async methods — appends `.await`.
macro_rules! delegate_async {
    ($self:expr, $method:ident $(, $arg:expr)*) => {
        match $self {
            DatabaseDialect::Pg(d) => d.$method($($arg),*).await,
            DatabaseDialect::AuroraPg(d) => d.$method($($arg),*).await,
            DatabaseDialect::RdsPg(d) => d.$method($($arg),*).await,
            DatabaseDialect::Mysql(d) => d.$method($($arg),*).await,
            DatabaseDialect::AuroraMysql(d) => d.$method($($arg),*).await,
            DatabaseDialect::RdsMysql(d) => d.$method($($arg),*).await,
        }
    };
}

// ─── DatabaseDialect Enum ────────────────────────────────────────────────────

/// Database dialect — provides engine-specific queries, probing logic, and configuration.
///
/// Each variant wraps a zero-sized dialect struct that implements the `Dialect` trait.
/// Methods are delegated via macro to the inner struct.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DatabaseDialect {
    Pg(PgDialect),
    AuroraPg(AuroraPgDialect),
    RdsPg(RdsPgDialect),
    Mysql(MysqlDialect),
    AuroraMysql(AuroraMysqlDialect),
    RdsMysql(RdsMysqlDialect),
}

impl DatabaseDialect {
    // ─── Async methods (use QueryExecutor) ───

    /// Probe whether this dialect matches the connection.
    pub async fn is_dialect(&self, executor: &mut impl QueryExecutor) -> Result<bool, PluginError> {
        delegate_async!(self, is_dialect, executor)
    }

    /// Determine the role of the connected host (Writer or Reader).
    pub async fn host_role(&self, executor: &mut impl QueryExecutor) -> Result<HostRole, PluginError> {
        delegate_async!(self, host_role, executor)
    }

    /// Retrieve the instance identifier of the connected host.
    /// Returns `(instance_id, instance_name)` or `None` if not available.
    pub async fn host_id(
        &self,
        executor: &mut impl QueryExecutor,
    ) -> Result<Option<(String, String)>, PluginError> {
        delegate_async!(self, host_id, executor)
    }

    // ─── Pure methods (no I/O) ───

    /// Default port for this database engine.
    pub fn default_port(&self) -> u16 {
        delegate!(self, default_port)
    }

    /// Dialect codes to try upgrading to after initial connection.
    pub fn dialect_update_candidates(&self) -> &'static [DatabaseDialect] {
        delegate!(self, dialect_update_candidates)
    }

    /// SQL query returning the host alias (typically IP:port).
    pub fn host_alias_query(&self) -> &'static str {
        delegate!(self, host_alias_query)
    }

    /// SQL query returning the database server version.
    pub fn server_version_query(&self) -> &'static str {
        delegate!(self, server_version_query)
    }

    /// SQL query for discovering cluster topology (Aurora only).
    /// Returns `None` for non-topology dialects.
    pub fn topology_query(&self) -> Option<&'static str> {
        self.topology_dialect().map(|t| t.topology_query())
    }

    /// SQL query for identifying the current writer instance ID (Aurora only).
    /// Returns `None` for non-topology dialects.
    pub fn writer_id_query(&self) -> Option<&'static str> {
        self.topology_dialect().map(|t| t.writer_id_query())
    }

    /// Whether this dialect supports topology discovery.
    pub fn supports_topology(&self) -> bool {
        delegate!(self, supports_topology)
    }

    /// Get the topology dialect component, if this dialect supports topology.
    /// Returns `None` for non-topology dialects (Pg, Mysql, RdsPg, RdsMysql).
    /// Returns `Some(Box<dyn TopologyDialect>)` for Aurora dialects.
    pub fn topology_dialect(&self) -> Option<Box<dyn TopologyDialect>> {
        delegate!(self, topology_dialect)
    }

    /// Mutate connection properties with dialect-specific settings before connecting.
    pub fn prepare_connect_properties(&self, properties: &mut Properties, host_spec: &HostSpec) {
        delegate!(self, prepare_connect_properties, properties, host_spec)
    }

    // ─── Dialect detection and upgrade ───

    /// Guess the initial dialect from the connection host without probing.
    pub fn guess_from_host(host: &str, is_postgres: bool) -> (Self, bool) {
        let rds_utils = RdsUtils::new();
        let url_type = rds_utils.identify_rds_type(host);

        if is_postgres {
            match url_type {
                RdsUrlType::RdsGlobalWriterCluster => (Self::AuroraPg(AuroraPgDialect), false),
                RdsUrlType::RdsWriterCluster
                | RdsUrlType::RdsReaderCluster
                | RdsUrlType::RdsCustomCluster
                | RdsUrlType::RdsAuroraLimitlessDbShardGroup => (Self::AuroraPg(AuroraPgDialect), true),
                RdsUrlType::RdsInstance => (Self::RdsPg(RdsPgDialect), true),
                _ => (Self::Pg(PgDialect), true),
            }
        } else {
            match url_type {
                RdsUrlType::RdsGlobalWriterCluster => (Self::AuroraMysql(AuroraMysqlDialect), false),
                RdsUrlType::RdsWriterCluster
                | RdsUrlType::RdsReaderCluster
                | RdsUrlType::RdsCustomCluster => (Self::AuroraMysql(AuroraMysqlDialect), true),
                RdsUrlType::RdsInstance => (Self::RdsMysql(RdsMysqlDialect), true),
                _ => (Self::Mysql(MysqlDialect), true),
            }
        }
    }

    /// Try to upgrade to a more specific dialect by probing the connection.
    pub async fn try_upgrade(&self, executor: &mut impl QueryExecutor) -> Result<Self, PluginError> {
        let mut current = *self;
        loop {
            let candidates = current.dialect_update_candidates();
            let mut upgraded = false;
            for &candidate in candidates {
                if candidate.is_dialect(executor).await? {
                    current = candidate;
                    upgraded = true;
                    break;
                }
            }
            if !upgraded {
                break;
            }
        }
        Ok(current)
    }
}
