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

#![forbid(unsafe_code)]

//! AWS Advanced Rust Driver Wrapper for sqlx-mysql.
//!
//! Provides `AwsMySqlConnection`, a wrapper for `MySqlConnection` that routes all
//! operations through the plugin chain (topology, failover, auth, etc.).

pub mod client_wrapper;
pub mod connection;
pub mod connection_props;
pub mod dialect;
#[cfg(feature = "aws-deadpool")]
pub mod pooled;
#[cfg(feature = "aws-deadpool")]
pub mod pooled_profile;
pub mod query_executor;

pub use aws_advanced_rust_driver_wrapper_core::failover_error::FailoverError;
pub use aws_advanced_rust_driver_wrapper_core::{
    App, ClientWrapper, ConnectionStringParser, FullServiceContainer, HostAvailability,
    HostAvailabilityStrategy, HostRole, HostSpec, HostSpecBuilder, PluginChain, Properties,
    build_plugin_chain, create_standard_service_container, database_dialect::DatabaseDialect,
    driver_dialect::DriverDialect, run_execute, run_open,
};
#[cfg(feature = "iam")]
pub use aws_advanced_rust_driver_wrapper_core::{
    AwsCredentialsProviderHandler, Credentials, DefaultAwsCredentialsHandler, FnCredentialsHandler,
    SharedCredentialsProvider,
};
#[cfg(feature = "aws-deadpool")]
pub use aws_deadpool::PoolSizing;
pub use client_wrapper::SqlxMySqlConnectionWrapper;
pub use connection::{AwsMySqlConnection, as_failover_error};
pub use connection_props::SqlxMySqlConnectionStringParser;
pub use dialect::SqlxMySqlDriverDialect;
#[cfg(feature = "aws-deadpool")]
pub use pooled_profile::pooled_profile;
pub use query_executor::SqlxMySqlQueryExecutor;
