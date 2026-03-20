//! Core plugin chain and dialect infrastructure for AWS RDS wrappers.
//!
//! Implements Proposal B: ConnectionPluginManager with Open and Execute pipelines.
//! ClientWrapper holds the inner connection; plugin chain interacts only via
//! lambda (execute_with). unwrap() for customer-facing access to underlying driver.

pub mod client_wrapper;
pub mod connection_props;
pub mod dialect;
pub mod host_info;
pub mod plugin_manager;

pub use client_wrapper::{ClientWrapper, TransactionState};
pub use connection_props::ConnectionProps;
pub use dialect::{CreateWrapperFuture, DatabaseDialect, DriverDialect};
pub use host_info::{HostRole, HostSpec};
pub use plugin_manager::{ConnectionPluginManager, ExecuteError};
