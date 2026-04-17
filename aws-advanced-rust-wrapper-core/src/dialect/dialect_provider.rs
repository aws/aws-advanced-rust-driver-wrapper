//! DialectProvider — resolves the correct database dialect for a connection.
//!
//! Mirrors Java's DialectProvider / C#'s DialectProvider.
//! Guesses the dialect from the connection URL/properties, and can update it
//! after connecting by probing the database.

use super::dialect::Dialect;
use std::collections::HashMap;

pub trait DialectProvider: Send + Sync {
    /// Guess the dialect from connection properties and URL before connecting.
    fn get_dialect(
        &self,
        url: &str,
        props: &HashMap<String, String>,
    ) -> Box<dyn Dialect>;

    /// Update/confirm the dialect after a connection is established.
    /// Probes the database to determine the exact dialect (e.g. Aurora PG vs plain PG).
    fn update_dialect(
        &self,
        current_dialect: &dyn Dialect,
    ) -> Option<Box<dyn Dialect>>;
}
