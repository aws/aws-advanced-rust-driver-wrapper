#![forbid(unsafe_code)]

//! Core plugin chain and dialect infrastructure for AWS RDS wrappers.
//!
//! Implements Proposal B: ConnectionPluginManager with Open and Execute pipelines.
//! ClientWrapper holds the inner connection; plugin chain interacts only via
//! lambda (execute_with). unwrap() for customer-facing access to underlying driver.

pub mod client_wrapper;
pub mod connection_props;
pub mod database_dialect;
pub mod driver_dialect;
pub mod failover_error;
pub mod host_info;
pub mod plugins;
pub mod plugin_manager;
pub mod plugin_service;
pub mod plugin_service_trait;
pub mod host_list_provider;
pub mod properties;
pub mod property_definition;
pub mod service_container;
pub mod service_utility;
pub mod connection_provider;

pub use client_wrapper::{ClientWrapper, TransactionState};
pub use connection_props::ConnectionStringParser;
pub use database_dialect::{AuroraPgDialect, DefaultDialectProvider, Dialect, DialectProvider};
pub use driver_dialect::{CreateWrapperFuture, DriverDialect};
pub use failover_error::FailoverError;
pub use host_info::{HostRole, HostSpec};
pub use plugins::{
    AnyResult, ConnectionPlugin, ConnectionPluginManager, DefaultConnectionPlugin, ExecuteError,
    PluginError, PluginService,
};
pub use plugin_service_trait::PluginServiceTrait;
pub use properties::{Properties, WrapperProperty};
pub use service_container::FullServiceContainer;
pub use service_utility::ServiceUtility;
