//! TopologyDialect — extends Dialect with topology query support.
//!
//! Mirrors Java's TopologyDialect.
//! Aurora-aware dialects implement this to provide the SQL queries
//! needed to discover cluster topology and identify the writer.

use super::dialect::Dialect;

pub trait TopologyDialect: Dialect {
    /// SQL query to retrieve the full cluster topology.
    fn topology_query(&self) -> &str;

    /// SQL query to retrieve the writer instance ID.
    fn writer_id_query(&self) -> &str;
}
