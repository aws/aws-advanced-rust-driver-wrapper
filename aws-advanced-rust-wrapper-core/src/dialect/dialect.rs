//! Dialect trait — database-specific behavior.
//!
//! Mirrors Java's Dialect / C#'s IDialect.
//! Each database engine (Aurora PG, Aurora MySQL, etc.) implements this trait
//! to provide engine-specific SQL queries, host resolution, and exception handling.


/// Failover restrictions that a dialect may impose.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FailoverRestriction {
    /// Failover is not restricted.
    None,
    /// Disable host availability tracking during failover.
    DisableHostAvailabilityTracking,
}

/// Database dialect — defines database-engine-specific behavior.
pub trait Dialect: Send + Sync + std::fmt::Debug {
    /// Default port for this database engine.
    fn default_port(&self) -> u16;

    /// SQL query to retrieve host aliases (e.g. IP address of the connected instance).
    fn host_alias_query(&self) -> &str;

    /// SQL query to retrieve the server version.
    fn server_version_query(&self) -> &str;

    /// List of dialect types to try when updating/confirming the dialect after connection.
    fn dialect_update_candidates(&self) -> &[&str];

    /// Failover restrictions imposed by this dialect.
    fn failover_restrictions(&self) -> Vec<FailoverRestriction>;

    /// Determine the role (writer/reader) of the host for a given connection.
    /// This is engine-specific (e.g. Aurora PG uses `pg_is_in_recovery()`).
    fn host_role_query(&self) -> &str;

    /// Check if an error indicates a network/communication failure.
    fn is_network_error(&self, error: &(dyn std::error::Error + 'static)) -> bool;

    /// Check if an error indicates a login/authentication failure.
    fn is_login_error(&self, error: &(dyn std::error::Error + 'static)) -> bool;
}
