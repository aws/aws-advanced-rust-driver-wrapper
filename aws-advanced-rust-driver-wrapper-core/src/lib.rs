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

pub mod allowed_blocked_hosts;
pub mod client_wrapper;
pub mod configuration_profile;
pub mod connection_props;
pub mod connection_provider;
pub mod connection_url_parser;
pub mod core_services_container;
pub mod database_dialect;
pub mod db_method;
pub mod driver_dialect;
pub mod errors;
pub mod events;
pub use errors::error_handler;
pub use errors::error_manager;
pub mod failover_error;
pub mod host_availability_cache;
pub mod host_info;
pub mod host_list_provider;
pub mod host_selector;
pub mod monitoring;
pub mod node_change_options;
pub mod node_list_diff;
pub mod old_connection_suggested_action;
pub mod partial_plugin_service;
pub mod pipeline_context;
pub mod plugin_manager;
pub mod plugin_service;
pub mod plugin_service_ref;
pub mod plugin_service_trait;
pub mod plugins;
pub mod properties;
pub mod property_definition;
pub mod rds_utils;
pub mod service_container;
pub mod service_utility;
pub mod sql_method_analyzer;
pub mod storage;

#[cfg(test)]
mod tests;

pub use allowed_blocked_hosts::AllowedAndBlockedHosts;
pub use client_wrapper::{ClientWrapper, TransactionState};
pub use configuration_profile::ConfigurationProfile;
pub use connection_props::ConnectionStringParser;
pub use connection_provider::{ConnectFuture, ConnectionProvider, DriverConnectionProvider};
pub use core_services_container::{CoreServicesContainer, get_core_services};
pub use database_dialect::DatabaseDialect;
pub use driver_dialect::{CreateWrapperFuture, DatabaseFamily, DriverDialect, QueryExecutor};
pub use errors::plugin_error::{DriverError, ErrorInfo, PluginError};
pub use events::{Event, EventPublisher, EventSubscriber};
pub use failover_error::FailoverError;
pub use host_info::{
    HostAvailability, HostAvailabilityStrategy, HostRole, HostSpec, HostSpecBuilder,
};
pub use monitoring::{MonitorService, MonitorServiceError};
pub use partial_plugin_service::PartialPluginService;
pub use pipeline_context::PipelineContext;
pub use plugin_service_ref::{AsPluginServiceRef, PluginServiceRef};
pub use plugin_service_trait::PluginServiceTrait;
pub use plugins::{
    AnyResult, ConnectionPlugin, DefaultConnectionPlugin, PluginChain, PluginService,
    build_plugin_chain, run_execute, run_open,
};
pub use properties::{Properties, WrapperProperty};
pub use rds_utils::{
    RdsUrlType, get_rds_cluster_id, get_rds_instance_host_pattern, get_rds_instance_id,
    get_rds_region, identify_rds_type,
};
pub use service_container::FullServiceContainer;
pub use service_utility::create_monitor_service_container;
pub use service_utility::create_standard_service_container;
pub use sql_method_analyzer::{
    does_close_transaction, does_open_transaction, does_switch_autocommit_false_true,
};
pub use storage::StorageService;

pub use host_selector::{
    HighestWeightSelector, HostSelector, ROUND_ROBIN_DEFAULT_WEIGHT, ROUND_ROBIN_HOST_WEIGHT_PAIRS,
    RandomSelector, RoundRobinSelector, STRATEGY_HIGHEST_WEIGHT, STRATEGY_RANDOM,
    STRATEGY_ROUND_ROBIN, STRATEGY_WEIGHTED_RANDOM, WEIGHTED_RANDOM_HOST_WEIGHT_PAIRS,
    WeightedRandomSelector,
};
