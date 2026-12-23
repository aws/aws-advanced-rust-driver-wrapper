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
//! Each driver crate (aws-advanced-rust-wrapper-tokio-postgres, aws-advanced-rust-wrapper-sqlx-postgres) provides its own ClientWrapper
//! and user-facing API.

pub(crate) mod allowed_blocked_hosts;
pub(crate) mod app;
#[cfg(feature = "iam")]
pub(crate) mod authentication;
#[cfg(feature = "__bench-internals")]
#[doc(hidden)]
pub mod bench_internals;
pub mod client_wrapper;
pub mod connection_lifetime_error;
pub mod connection_props;
pub mod connection_provider;
pub(crate) mod connection_url_parser;
pub mod core_services_container;
pub mod database_dialect;
pub mod db_method;
pub(crate) mod decryption_context;
pub mod driver_dialect;
#[cfg(feature = "kms")]
pub mod encryption;
pub mod encryption_properties;
#[cfg(feature = "kms")]
pub(crate) mod encryption_services;
pub mod errors;
pub mod events;
pub mod profile;
pub use errors::error_handler;
pub use errors::error_manager;
pub mod connection_plugin_service;
pub mod failover_error;
pub(crate) mod gdb;
pub(crate) mod host_availability_cache;
pub mod host_info;
pub mod host_list_provider;
pub mod host_selector;
pub mod monitoring;
pub(crate) mod node_change_options;
pub(crate) mod node_list_diff;
pub(crate) mod old_connection_suggested_action;
pub(crate) mod parameter_substitution;
pub mod parser;
pub(crate) mod pipeline_context;
pub(crate) mod plugin_manager;
pub mod plugins;
pub(crate) mod pooled_conn;
pub mod properties;
pub mod property_definition;
pub mod rds_utils;
pub(crate) mod retry_util;
pub(crate) mod service_container;
pub(crate) mod service_utility;
pub(crate) mod sql_method_analyzer;
pub mod states;
pub mod storage;
pub(crate) mod timeouts;
pub(crate) mod utils;

#[cfg(test)]
mod tests;

pub use allowed_blocked_hosts::AllowedAndBlockedHosts;
pub use app::App;
#[cfg(feature = "iam")]
pub use authentication::{
    AwsCredentialsProviderHandler, Credentials, DefaultAwsCredentialsHandler, FnCredentialsHandler,
    SharedCredentialsProvider,
};
pub use client_wrapper::{AbandonSignal, ClientWrapper, SessionStateMutable, TransactionState};
pub use connection_lifetime_error::ConnectionLifetimeError;
pub use connection_plugin_service::{PartialPluginService, PluginServiceHolder};
pub use connection_props::ConnectionStringParser;
pub use connection_provider::{ConnectFuture, ConnectionProvider, DriverConnectionProvider};
pub use core_services_container::CoreServicesContainer;
pub use database_dialect::DatabaseDialect;
pub use decryption_context::{DecryptionContext, EncryptedColumn};
pub use driver_dialect::{
    CreatePooledFuture, CreateWrapperFuture, DatabaseFamily, DriverDialect, PooledDialect,
    QueryExecutor, RecyclePooledFuture, WrapperInner,
};
#[cfg(feature = "kms")]
pub use encryption::{
    AuditLogger, AuditOp, CacheStats, ColumnEncryptionConfig, DataKeyCache, EncodedParam,
    EncryptionAlgorithm, EncryptionConfig, EncryptionError, GeneratedKey, GeneratedKms,
    InMemoryMetadataSource, KeyManagementError, KeyManager, KeyMetadata, KeyStorage,
    KeyStorageError, KmsCallError, KmsClient, KmsErrorCode, KmsFailure, MetadataConnectionSource,
    MetadataError, MetadataManager, MetadataQueryExecutor, MetadataRow, ParamEncoder,
    RefreshHandle, ResultKeyCache, SchemaName, SchemaValidator, SdkKmsClient, TypeMarker,
    UnsupportedAlgorithm, UnverifiedAction, backoff, build_result_keys, columns_using_key,
    create_master_key, data_key_cache_key, decrypt, encrypt, generate_and_store_data_key,
    generate_key_id, initialize_encryption_for_column, install_column_trigger,
    install_enforcement_function, is_retryable, looks_encrypted, peek_key_id, peek_value_key_id,
    remove_encryption_for_column, rotate_data_key, spawn_refresh, unverified_action,
    validate_master_key,
};
#[cfg(feature = "kms")]
pub use encryption_services::{
    DataKeyFuture, DataKeyPair, DataKeySource, EncryptionServices, InMemoryDataKeySource,
    KeyManagerDataKeySource,
};
pub use errors::{DriverError, Error, ErrorInfo};
pub use events::{Event, EventPublisher, EventSubscriber};
pub use failover_error::FailoverError;
pub use host_availability_cache::reset_host_availability_cache;
pub use host_info::{
    HostAvailability, HostAvailabilityStrategy, HostRole, HostSpec, HostSpecBuilder,
};
pub use monitoring::blue_green::{
    BlueGreenMonitorConfig, BlueGreenMonitorError, BlueGreenStatusMonitor, DnsResolver,
    StatusProvider, TokioDnsResolver,
};
pub use monitoring::{MonitorService, MonitorServiceError};
pub use parameter_substitution::ParameterSubstitution;
pub use parser::{
    AnalysisLimitation, RoutingHint, SqlContext, StatementType, analyze_sql, classify_statements,
    has_lock_clause, parse_routing_hint,
};
pub use pipeline_context::PipelineContext;
pub(crate) use plugins::ConnectionPlugin;
#[cfg(feature = "kms")]
pub use plugins::kms_encryption_plugin::{KMS_ENCRYPTION_PLUGIN_CODE, KmsEncryptionPlugin};
pub use plugins::{
    DefaultConnectionPlugin, ENDPOINT_SUBSTITUTION_ROLE, INITIAL_CONNECTION_HOST_SELECTOR_STRATEGY,
    InitialConnectionPlugin, OPEN_CONNECTION_RETRY_INTERVAL_MS, OPEN_CONNECTION_RETRY_TIMEOUT_MS,
    PluginChain, PluginService, SQL_PARSER_PLUGIN_CODE, SqlParserPlugin,
    VERIFY_OPENED_CONNECTION_ROLE, WAIT_FOR_INITIAL_TOPOLOGY_MS, build_plugin_chain, run_execute,
    run_execute_closing,
};
pub use pooled_conn::PooledConn;
pub use profile::{ConfigurationProfile, DriverConfigurationProfiles};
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
