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

//! Core plugin chain and dialect infrastructure for AWS RDS wrappers.
//!
//! Provides a driver-agnostic plugin chain with per-driver ClientWrapper types.
//! The plugin chain operates on owned wrappers via the execute pipeline (ownership-passing).
//! Each driver crate (aws-tokio-postgres, aws-sqlx-postgres) provides its own ClientWrapper
//! and user-facing API.

pub mod client_wrapper;
pub mod connection_props;
pub mod connection_provider;
pub mod database_dialect;
pub mod driver_dialect;
pub mod failover_error;
pub mod host_info;
pub mod host_list_provider;
pub mod node_change_options;
pub mod old_connection_suggested_action;
pub mod plugin_manager;
pub mod plugin_service;
pub mod plugin_service_trait;
pub mod plugins;
pub mod properties;
pub mod property_definition;
pub mod rds_utils;
pub mod service_container;
pub mod service_utility;

#[cfg(test)]
mod tests;

pub use client_wrapper::{ClientWrapper, TransactionState};
pub use connection_props::ConnectionStringParser;
pub use database_dialect::DatabaseDialect;
pub use driver_dialect::{CreateWrapperFuture, DriverDialect, QueryExecutor};
pub use failover_error::FailoverError;
pub use host_info::{
    HostAvailability, HostAvailabilityStrategy, HostRole, HostSpec, HostSpecBuilder,
};
pub use plugin_service_trait::PluginServiceTrait;
pub use plugins::{
    AnyResult, ConnectionPlugin, ConnectionPluginManager, DefaultConnectionPlugin, ExecuteError,
    PluginError, PluginService,
};
pub use properties::{Properties, WrapperProperty};
pub use rds_utils::{
    RdsUrlType, get_rds_cluster_id, get_rds_instance_host_pattern, get_rds_instance_id,
    get_rds_region, identify_rds_type,
};
pub use service_container::FullServiceContainer;
pub use service_utility::create_standard_service_container;
