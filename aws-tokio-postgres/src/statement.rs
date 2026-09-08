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

//! Wrapper-owned prepared statement and the [`ToAwsStatement`] input trait.
//!
//! A native `tokio_postgres::Statement` is opaque: it exposes neither its origin
//! SQL nor a stable public identifier. [`AwsStatement`] pairs the native handle
//! with the SQL text it was prepared from, so the SQL is visible to the plugin
//! pipeline when the statement is later executed (via `current_sql()`).
//!
//! [`ToAwsStatement`] is the wrapper's parallel to tokio's sealed `ToStatement`.
//! Because `ToStatement` cannot be implemented outside tokio-postgres, the
//! execute-family methods take `ToAwsStatement` instead: it both yields the SQL
//! (when available) and produces a [`ToAwsStatementType`] the wrapper runs
//! through tokio's own API.
//!
//! Scope: SQL visibility only. [`AwsStatement`] stores no connection identity and
//! performs no re-preparation. Moving execution to a different physical
//! connection (failover / read-write splitting) invalidates the native handle;
//! recovering from that (generation tracking + re-prepare from `sql`) is owned by
//! that later work, which builds on the `sql` field this type retains.

use tokio_postgres::Statement;

/// A prepared statement plus the SQL text it was prepared from.
#[derive(Debug, Clone)]
pub struct AwsStatement {
    statement: Statement,
    sql: String,
}

impl AwsStatement {
    /// Pair a native prepared statement with its origin SQL.
    pub(crate) fn new(statement: Statement, sql: impl Into<String>) -> Self {
        Self {
            statement,
            sql: sql.into(),
        }
    }

    /// The SQL text this statement was prepared from.
    pub fn sql(&self) -> &str {
        &self.sql
    }

    /// The underlying native prepared statement.
    pub fn statement(&self) -> &Statement {
        &self.statement
    }
}

/// The tokio-executable form of a [`ToAwsStatement`]: a prepared handle or raw SQL.
///
/// Mirrors tokio's private `ToStatementType`. The wrapper matches on this to call
/// the corresponding `tokio_postgres::Client` method, which accepts both a
/// `&Statement` and a `&str` via its sealed `ToStatement`.
pub enum ToAwsStatementType<'a> {
    /// A previously-prepared native statement.
    Statement(&'a Statement),
    /// A raw SQL query string.
    Query(&'a str),
}

/// The wrapper's parallel to tokio's sealed `ToStatement`.
///
/// Anything executable through the wrapper's execute-family methods. In addition
/// to producing a runnable [`ToAwsStatementType`], it can reveal its SQL text so
/// the plugin pipeline sees it (`current_sql()`).
pub trait ToAwsStatement: Sync + Send {
    /// The SQL text, when the wrapper can see it. `None` for a bare native
    /// `Statement`, whose SQL the driver does not retain.
    fn sql(&self) -> Option<&str>;

    /// The tokio-executable form used to actually run the statement.
    fn to_aws_statement(&self) -> ToAwsStatementType<'_>;
}

impl ToAwsStatement for str {
    fn sql(&self) -> Option<&str> {
        Some(self)
    }
    fn to_aws_statement(&self) -> ToAwsStatementType<'_> {
        ToAwsStatementType::Query(self)
    }
}

impl ToAwsStatement for String {
    fn sql(&self) -> Option<&str> {
        Some(self)
    }
    fn to_aws_statement(&self) -> ToAwsStatementType<'_> {
        ToAwsStatementType::Query(self)
    }
}

impl ToAwsStatement for Statement {
    fn sql(&self) -> Option<&str> {
        None
    }
    fn to_aws_statement(&self) -> ToAwsStatementType<'_> {
        ToAwsStatementType::Statement(self)
    }
}

impl ToAwsStatement for AwsStatement {
    fn sql(&self) -> Option<&str> {
        Some(&self.sql)
    }
    fn to_aws_statement(&self) -> ToAwsStatementType<'_> {
        ToAwsStatementType::Statement(&self.statement)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn str_exposes_its_sql() {
        let s: &str = "SELECT 1";
        assert_eq!(ToAwsStatement::sql(s), Some("SELECT 1"));
        assert!(matches!(
            s.to_aws_statement(),
            ToAwsStatementType::Query("SELECT 1")
        ));
    }

    #[test]
    fn string_exposes_its_sql() {
        let s: String = "SELECT 2".to_owned();
        assert_eq!(ToAwsStatement::sql(&s), Some("SELECT 2"));
        assert!(matches!(
            s.to_aws_statement(),
            ToAwsStatementType::Query("SELECT 2")
        ));
    }
}
