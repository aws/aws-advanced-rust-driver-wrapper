#![forbid(unsafe_code)]

//! AWS RDS IAM authentication wrapper for sqlx-postgres.
//!
//! This crate provides `AwsPgConnection`, a drop-in replacement for `PgConnection`
//! that supports AWS RDS IAM authentication and integrates with ConnectionPluginManager
//! for topology discovery and instance switching (Proposal B).

pub mod client_wrapper;
pub mod connection;
pub mod connection_props;
pub mod dialect;

pub use client_wrapper::SqlxPgConnectionWrapper;
pub use connection::AwsPgConnection;
pub use connection_props::SqlxPgConnectionStringParser;
pub use dialect::SqlxDriverDialect;
pub use aws_advanced_rust_wrapper_core::{
    ClientWrapper, ConnectionPluginManager, ConnectionStringParser, FullServiceContainer,
    HostRole, HostSpec, Properties, ServiceUtility,
    database_dialect::Dialect,
    driver_dialect::DriverDialect,
};
