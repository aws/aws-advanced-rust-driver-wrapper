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

//! Database dialect — database-engine-specific query strings and behavior.
//!
//! Uses enum dispatch via `DatabaseDialect`. Each variant wraps a dialect struct
//! that implements the internal `Dialect` trait in its own file.

pub mod dialect;
pub mod dialect_manager;

pub(crate) mod aurora_db_cluster_group_mysql_dialect;
pub(crate) mod aurora_db_cluster_group_pg_dialect;
pub(crate) mod aurora_mysql_dialect;
pub(crate) mod aurora_pg_dialect;
pub(crate) mod constants;
pub mod dialect_trait;
pub(crate) mod global_aurora_mysql_dialect;
pub(crate) mod global_aurora_pg_dialect;
pub(crate) mod multi_az_cluster_mysql_dialect;
pub(crate) mod multi_az_cluster_pg_dialect;
pub(crate) mod mysql_dialect;
pub(crate) mod pg_dialect;
pub(crate) mod rds_mysql_dialect;
pub(crate) mod rds_pg_dialect;

pub use self::dialect::DatabaseDialect;
pub use self::dialect_trait::BlueGreenInfo;
pub use self::dialect_trait::GlobalTopologyInfo;
pub use self::dialect_trait::HostListProviderType;
pub use self::dialect_trait::TopologyInfo;
