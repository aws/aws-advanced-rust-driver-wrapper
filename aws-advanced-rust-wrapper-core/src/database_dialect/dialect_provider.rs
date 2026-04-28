//! DialectProvider — resolves the correct Dialect for a connection.
//!
//! Mirrors Java's DialectProvider. Currently a stub that always returns
//! AuroraPgDialect; will be extended to guess/probe the dialect
//! from connection URL, properties, or a live connection.

use super::dialect::{AuroraPgDialect, Dialect};
use std::sync::Arc;

/// Resolves the Dialect from connection context.
pub trait DialectProvider: Send + Sync + std::fmt::Debug {
    /// Return the dialect for the given connection properties.
    fn get_dialect(&self) -> Arc<dyn Dialect>;
}

/// Default provider — always returns AuroraPgDialect.
#[derive(Debug, Default)]
pub struct DefaultDialectProvider;

impl DialectProvider for DefaultDialectProvider {
    fn get_dialect(&self) -> Arc<dyn Dialect> {
        Arc::new(AuroraPgDialect)
    }
}
