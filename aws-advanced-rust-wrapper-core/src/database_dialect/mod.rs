//! Database dialect — database-engine-specific query strings and behavior.
//!
//! - **Dialect**: provides SQL strings (e.g. topology query for Aurora PG)
//! - **DialectProvider**: resolves the correct Dialect from connection context

pub mod dialect;
pub mod dialect_provider;

pub use self::dialect::{AuroraPgDialect, Dialect};
pub use self::dialect_provider::{DefaultDialectProvider, DialectProvider};
