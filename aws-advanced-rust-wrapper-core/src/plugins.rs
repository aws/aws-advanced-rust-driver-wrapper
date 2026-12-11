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

//! Plugin infrastructure — plugin chain, plugin service, and built-in plugins.

pub mod blue_green_plugin;
pub mod connection_lifetime_plugin;
pub(crate) mod connection_plugin;
pub(crate) mod connection_plugin_chain_builder;
pub(crate) mod connection_plugin_trait;
pub mod default_connection_plugin;
pub mod failover;
pub mod federated_auth;
pub mod gdb;
pub mod iam;
pub mod initial_connection_plugin;
#[cfg(feature = "kms")]
pub mod kms_encryption_plugin;
pub(crate) mod plugin_registry;
pub(crate) mod plugin_weight_map;
pub mod read_write_splitting;
pub mod secrets_manager;
pub mod sql_parser_plugin;
pub mod stale_dns;
pub mod token_info;

pub use crate::connection_plugin_service::PluginService;
pub use crate::plugin_manager::{
    PluginChain, build_plugin_chain, run_execute, run_execute_closing,
};
pub use connection_lifetime_plugin::{CONNECTION_LIFETIME_ACTION, CONNECTION_LIFETIME_MS};
pub(crate) use connection_plugin::{ConnectionPlugin, ExecuteFunc, ExecuteOutput, OpenFunc};
pub use default_connection_plugin::DefaultConnectionPlugin;
pub use initial_connection_plugin::{
    ENDPOINT_SUBSTITUTION_ROLE, INITIAL_CONNECTION_HOST_SELECTOR_STRATEGY, InitialConnectionPlugin,
    OPEN_CONNECTION_RETRY_INTERVAL_MS, OPEN_CONNECTION_RETRY_TIMEOUT_MS,
    VERIFY_OPENED_CONNECTION_ROLE, WAIT_FOR_INITIAL_TOPOLOGY_MS,
};
#[cfg(feature = "kms")]
pub use kms_encryption_plugin::{KMS_ENCRYPTION_PLUGIN_CODE, KmsEncryptionPlugin};
pub use read_write_splitting::auto_rw_plugin::{
    AUTO_READ_WRITE_SPLITTING_CODE, AutoReadWriteSplittingPlugin,
};
pub use sql_parser_plugin::{SQL_PARSER_PLUGIN_CODE, SqlParserPlugin};
