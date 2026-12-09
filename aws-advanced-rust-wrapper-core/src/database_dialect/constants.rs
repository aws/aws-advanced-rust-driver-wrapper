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

//! SQL constants shared across dialect implementations.

// ─── PostgreSQL ──────────────────────────────────────────────────────────────

pub(crate) const PG_PROC_EXISTS_QUERY: &str = "SELECT 1 FROM pg_catalog.pg_proc LIMIT 1";
pub(crate) const PG_HOST_ROLE_QUERY: &str = "SELECT pg_catalog.pg_is_in_recovery()";
pub(crate) const PG_HOST_ALIAS_QUERY: &str =
    "SELECT pg_catalog.CONCAT(pg_catalog.inet_server_addr(), ':', pg_catalog.inet_server_port())";
pub(crate) const PG_SERVER_VERSION_QUERY: &str = "SELECT 'version', pg_catalog.VERSION()";
pub(crate) const PG_HOST_ID_QUERY: &str = "SELECT pg_catalog.inet_server_addr() AS host, \
     pg_catalog.CONCAT(pg_catalog.inet_server_addr(), ':', pg_catalog.inet_server_port()) AS host_id";

// ─── Aurora PostgreSQL ───────────────────────────────────────────────────────

pub(crate) const AURORA_UTILS_EXIST_QUERY: &str = "SELECT (setting OPERATOR(pg_catalog.~~) '%aurora_stat_utils%') AS aurora_stat_utils \
     FROM pg_catalog.pg_settings \
     WHERE name OPERATOR(pg_catalog.=) 'rds.extensions'";
pub(crate) const AURORA_TOPOLOGY_EXISTS_QUERY: &str =
    "SELECT 1 FROM pg_catalog.aurora_replica_status() LIMIT 1";
pub(crate) const AURORA_PG_HOST_ID_QUERY: &str = "SELECT pg_catalog.aurora_db_instance_identifier(), \
     pg_catalog.aurora_db_instance_identifier()";
pub(crate) const AURORA_PG_TOPOLOGY_QUERY: &str = "SELECT SERVER_ID, \
     CASE WHEN SESSION_ID OPERATOR(pg_catalog.=) 'MASTER_SESSION_ID' THEN TRUE ELSE FALSE END, \
     CPU, COALESCE(REPLICA_LAG_IN_MSEC, 0), LAST_UPDATE_TIMESTAMP \
     FROM pg_catalog.aurora_replica_status() \
     WHERE EXTRACT(EPOCH FROM (pg_catalog.NOW() OPERATOR(pg_catalog.-) LAST_UPDATE_TIMESTAMP)) OPERATOR(pg_catalog.<=) 300 \
        OR SESSION_ID OPERATOR(pg_catalog.=) 'MASTER_SESSION_ID' \
        OR LAST_UPDATE_TIMESTAMP IS NULL";
pub(crate) const AURORA_PG_WRITER_ID_QUERY: &str = "SELECT SERVER_ID FROM pg_catalog.aurora_replica_status() \
     WHERE SESSION_ID OPERATOR(pg_catalog.=) 'MASTER_SESSION_ID' \
     AND SERVER_ID OPERATOR(pg_catalog.=) pg_catalog.aurora_db_instance_identifier()";

// ─── Global Aurora PostgreSQL ────────────────────────────────────────────────

pub(crate) const GLOBAL_AURORA_PG_STATUS_EXISTS_QUERY: &str =
    "SELECT 'pg_catalog.aurora_global_db_status'::pg_catalog.regproc";
pub(crate) const GLOBAL_AURORA_PG_INSTANCE_STATUS_EXISTS_QUERY: &str =
    "SELECT 'pg_catalog.aurora_global_db_instance_status'::pg_catalog.regproc";
pub(crate) const GLOBAL_AURORA_PG_REGION_COUNT_QUERY: &str =
    "SELECT pg_catalog.count(1) FROM pg_catalog.aurora_global_db_status()";
pub(crate) const GLOBAL_AURORA_PG_TOPOLOGY_QUERY: &str = "SELECT SERVER_ID, \
     CASE WHEN SESSION_ID OPERATOR(pg_catalog.=) 'MASTER_SESSION_ID' THEN TRUE ELSE FALSE END, \
     CAST(pg_catalog.ROUND(COALESCE(VISIBILITY_LAG_IN_MSEC, 0)) AS bigint), \
     AWS_REGION \
     FROM pg_catalog.aurora_global_db_instance_status()";

// ─── RDS PostgreSQL ──────────────────────────────────────────────────────────

pub(crate) const RDS_PG_EXTENSIONS_EXIST_QUERY: &str = "SELECT (setting OPERATOR(pg_catalog.~~) '%rds_tools%') AS rds_tools, \
     (setting OPERATOR(pg_catalog.~~) '%aurora_stat_utils%') AS aurora_stat_utils \
     FROM pg_catalog.pg_settings \
     WHERE name OPERATOR(pg_catalog.=) 'rds.extensions'";
pub(crate) const RDS_PG_HOST_ID_QUERY: &str = "SELECT id, SUBSTRING(endpoint FROM 0 FOR POSITION('.' IN endpoint)) \
     FROM rds_tools.show_topology() \
     WHERE id OPERATOR(pg_catalog.=) rds_tools.dbi_resource_id()";

// ─── MySQL ───────────────────────────────────────────────────────────────────

pub(crate) const MYSQL_VERSION_QUERY: &str = "SHOW VARIABLES LIKE 'version_comment'";
pub(crate) const MYSQL_HOST_ALIAS_QUERY: &str =
    "SELECT CONCAT(@@hostname, ':', @@port) AS host_alias";
pub(crate) const MYSQL_HOST_ID_QUERY: &str =
    "SELECT @@hostname AS host, CONCAT(@@hostname, ':', @@port) AS host_id";
pub(crate) const MYSQL_IS_READER_QUERY: &str = "SELECT @@read_only";

// ─── Aurora MySQL ────────────────────────────────────────────────────────────

pub(crate) const AURORA_MYSQL_VERSION_EXISTS_QUERY: &str = "SHOW VARIABLES LIKE 'aurora_version'";
pub(crate) const AURORA_MYSQL_IS_READER_QUERY: &str = "SELECT @@innodb_read_only";
pub(crate) const AURORA_MYSQL_HOST_ID_QUERY: &str = "SELECT @@aurora_server_id, @@aurora_server_id";
pub(crate) const AURORA_MYSQL_TOPOLOGY_QUERY: &str = "SELECT SERVER_ID, \
     CASE WHEN SESSION_ID = 'MASTER_SESSION_ID' THEN TRUE ELSE FALSE END, \
     CPU, REPLICA_LAG_IN_MILLISECONDS, LAST_UPDATE_TIMESTAMP \
     FROM information_schema.replica_host_status \
     WHERE time_to_sec(timediff(now(), LAST_UPDATE_TIMESTAMP)) <= 300 OR SESSION_ID = 'MASTER_SESSION_ID' ";
pub(crate) const AURORA_MYSQL_WRITER_ID_QUERY: &str = "SELECT SERVER_ID FROM information_schema.replica_host_status \
     WHERE SESSION_ID = 'MASTER_SESSION_ID' AND SERVER_ID = @@aurora_server_id";

// ─── Global Aurora MySQL ─────────────────────────────────────────────────────

pub(crate) const GLOBAL_AURORA_MYSQL_STATUS_EXISTS_QUERY: &str = "SELECT 1 AS tmp FROM information_schema.tables \
     WHERE upper(table_schema) = 'INFORMATION_SCHEMA' \
     AND upper(table_name) = 'AURORA_GLOBAL_DB_STATUS'";
pub(crate) const GLOBAL_AURORA_MYSQL_INSTANCE_STATUS_EXISTS_QUERY: &str = "SELECT 1 AS tmp FROM information_schema.tables \
     WHERE upper(table_schema) = 'INFORMATION_SCHEMA' \
     AND upper(table_name) = 'AURORA_GLOBAL_DB_INSTANCE_STATUS'";
pub(crate) const GLOBAL_AURORA_MYSQL_REGION_COUNT_QUERY: &str =
    "SELECT CAST(count(1) AS SIGNED) FROM information_schema.aurora_global_db_status";
pub(crate) const GLOBAL_AURORA_MYSQL_TOPOLOGY_QUERY: &str = "SELECT SERVER_ID, \
     CASE WHEN SESSION_ID = 'MASTER_SESSION_ID' THEN TRUE ELSE FALSE END, \
     CAST(ROUND(COALESCE(VISIBILITY_LAG_IN_MSEC, 0)) AS SIGNED), \
     AWS_REGION \
     FROM information_schema.aurora_global_db_instance_status";

// ─── RDS MySQL ───────────────────────────────────────────────────────────────

pub(crate) const RDS_MYSQL_VERSION_CHECK_QUERY: &str = "SHOW VARIABLES LIKE 'version_comment'";
pub(crate) const RDS_MYSQL_REPORT_HOST_QUERY: &str = "SHOW VARIABLES LIKE 'report_host'";
pub(crate) const RDS_MYSQL_HOST_ID_QUERY: &str =
    "SELECT id, SUBSTRING_INDEX(endpoint, '.', 1) FROM mysql.rds_topology WHERE id = @@server_id";

// ─── Blue/Green Deployment ───────────────────────────────────────────────────

pub(crate) const BG_AURORA_PG_STATUS_EXISTS_QUERY: &str =
    "SELECT 'pg_catalog.get_blue_green_fast_switchover_metadata'::pg_catalog.regproc";
pub(crate) const BG_RDS_PG_STATUS_EXISTS_QUERY: &str =
    "SELECT 'rds_tools.show_topology'::pg_catalog.regproc";
pub(crate) const BG_MYSQL_STATUS_EXISTS_QUERY: &str = "SELECT 1 AS tmp FROM information_schema.tables WHERE table_schema = 'mysql' AND table_name = 'rds_topology'";
pub(crate) const BG_MYSQL_STATUS_QUERY: &str =
    "SELECT version, endpoint, port, status, role FROM mysql.rds_topology";

// ─── Multi-AZ Cluster PostgreSQL ─────────────────────────────────────────────

pub(crate) const MULTI_AZ_CLUSTER_PG_IS_RDS_CLUSTER_QUERY: &str = "SELECT multi_az_db_cluster_source_dbi_resource_id FROM rds_tools.multi_az_db_cluster_source_dbi_resource_id()";
pub(crate) const MULTI_AZ_CLUSTER_PG_TOPOLOGY_QUERY: &str =
    "SELECT id, endpoint, port FROM rds_tools.show_topology('aws_rust_driver')";
pub(crate) const MULTI_AZ_CLUSTER_PG_WRITER_ID_QUERY: &str = "SELECT multi_az_db_cluster_source_dbi_resource_id FROM rds_tools.multi_az_db_cluster_source_dbi_resource_id() WHERE multi_az_db_cluster_source_dbi_resource_id OPERATOR(pg_catalog.!=) (SELECT dbi_resource_id FROM rds_tools.dbi_resource_id())";
pub(crate) const MULTI_AZ_CLUSTER_PG_INSTANCE_ID_QUERY: &str = "SELECT id, SUBSTRING(endpoint FROM 0 FOR POSITION('.' IN endpoint)) FROM rds_tools.show_topology() WHERE id OPERATOR(pg_catalog.=) rds_tools.dbi_resource_id()";

// ─── Multi-AZ Cluster MySQL ──────────────────────────────────────────────────

pub(crate) const MULTI_AZ_CLUSTER_MYSQL_TOPOLOGY_TABLE_EXISTS_QUERY: &str = "SELECT 1 AS tmp FROM information_schema.tables WHERE table_schema = 'mysql' AND table_name = 'rds_topology'";
pub(crate) const MULTI_AZ_CLUSTER_MYSQL_TOPOLOGY_QUERY: &str =
    "SELECT id, endpoint, port FROM mysql.rds_topology";
pub(crate) const MULTI_AZ_CLUSTER_MYSQL_WRITER_ID_QUERY: &str = "SHOW REPLICA STATUS";
pub(crate) const MULTI_AZ_CLUSTER_MYSQL_INSTANCE_ID_QUERY: &str =
    "SELECT id, SUBSTRING_INDEX(endpoint, '.', 1) FROM mysql.rds_topology WHERE id = @@server_id";
