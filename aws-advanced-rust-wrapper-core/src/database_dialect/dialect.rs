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

//! Dialect trait — database-specific query strings.
//!
//! Each database engine (Aurora PG, Aurora MySQL, etc.) implements this trait
//! to provide engine-specific SQL queries for topology discovery and related operations.

/// Database dialect: provides SQL strings for topology and related operations.
/// Does NOT execute queries or parse results.
pub trait Dialect: Send + Sync + std::fmt::Debug {
    /// Topology query for discovering cluster instances.
    fn topology_query(&self) -> &'static str;

    // TODO: add host_alias_query, server_version_query, host_role_query, etc.
    // TODO: re-add get_host_list_provider_supplier once the supplier can be
    //       constructed without knowing the concrete DriverDialect type
}

/// Aurora PostgreSQL dialect.
#[derive(Debug, Default)]
pub struct AuroraPgDialect;

impl Dialect for AuroraPgDialect {
    fn topology_query(&self) -> &'static str {
        "SELECT SERVER_ID \
         FROM pg_catalog.aurora_replica_status() \
         WHERE EXTRACT(EPOCH FROM (pg_catalog.NOW() - LAST_UPDATE_TIMESTAMP)) <= 300 \
            OR SESSION_ID = 'MASTER_SESSION_ID' \
            OR LAST_UPDATE_TIMESTAMP IS NULL"
    }
}
