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
//! - **Dialect**: provides SQL strings (e.g. topology query for Aurora PG)
//! - **TopologyDialect**: extends Dialect with topology discovery queries
//! - **QueryExecutor**: object-safe async trait for all query execution
//! - **DialectProvider**: resolves the correct Dialect from connection context

pub mod aurora_mysql_dialect;
pub mod aurora_pg_dialect;
pub mod dialect;
pub mod dialect_provider;
pub mod mysql_dialect;
pub mod pg_dialect;
pub mod query_executor;
pub mod rds_mysql_dialect;
pub mod rds_pg_dialect;

pub use self::aurora_mysql_dialect::AuroraMysqlDialect;
pub use self::aurora_pg_dialect::AuroraPgDialect;
pub use self::dialect::{Dialect, TopologyDialect};
pub use self::dialect_provider::{DefaultDialectProvider, DialectProvider};
pub use self::mysql_dialect::MysqlDialect;
pub use self::pg_dialect::PgDialect;
pub use self::query_executor::{QueryError, QueryExecutor};
pub use self::rds_mysql_dialect::RdsMysqlDialect;
pub use self::rds_pg_dialect::RdsPgDialect;
