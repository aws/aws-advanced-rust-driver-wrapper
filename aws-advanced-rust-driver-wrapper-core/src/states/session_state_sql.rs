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

//! SQL that applies a session setting to a connection, for the driver wrappers'
//! [`SessionStateMutable`](crate::client_wrapper::SessionStateMutable) setters.
//!
//! The statements only change the session (`SET SESSION ...`), never the server, and
//! every value interpolated into them is validated or quoted here, so a setter can run
//! the result directly.

use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::tokenizer::{Token, Tokenizer, Whitespace};

use crate::PluginError;
use crate::states::session_state::IsolationLevel;

/// The SQL name of an isolation level, the same in Postgres and MySQL.
fn isolation_level_name(level: IsolationLevel) -> &'static str {
    match level {
        IsolationLevel::ReadUncommitted => "READ UNCOMMITTED",
        IsolationLevel::ReadCommitted => "READ COMMITTED",
        IsolationLevel::RepeatableRead => "REPEATABLE READ",
        IsolationLevel::Serializable => "SERIALIZABLE",
    }
}

/// Session-setting SQL for PostgreSQL.
pub mod postgres {
    use super::*;

    /// Set the default read-only mode of the session's transactions.
    pub fn set_read_only_sql(read_only: bool) -> &'static str {
        if read_only {
            "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY"
        } else {
            "SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE"
        }
    }

    /// Set the default isolation level of the session's transactions.
    pub fn set_transaction_isolation_sql(level: IsolationLevel) -> String {
        format!(
            "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL {}",
            isolation_level_name(level)
        )
    }

    /// Set the session's `search_path`.
    ///
    /// `search_path` is a list as it would be written after `SET search_path TO`, for
    /// example `"Tenant A", public`, which is how the session-change detector records it.
    /// It is applied as written so quoting and case folding behave as they did on the
    /// original connection. It must be a comma-separated list of identifiers, quoted
    /// identifiers or string literals; anything else is rejected, so no other SQL can be
    /// carried in.
    pub fn set_schema_sql(search_path: &str) -> Result<String, PluginError> {
        validate_search_path(search_path)?;
        Ok(format!("SET SESSION search_path TO {}", search_path.trim()))
    }

    fn validate_search_path(search_path: &str) -> Result<(), PluginError> {
        let invalid =
            || PluginError::configuration(format!("not a valid search_path list: {search_path:?}"));

        let tokens = Tokenizer::new(&PostgreSqlDialect {}, search_path)
            .tokenize()
            .map_err(|_| invalid())?;

        // Expect `name (, name)*`, ignoring plain whitespace.
        let mut expect_name = true;
        let mut names = 0;
        for token in &tokens {
            match token {
                Token::Whitespace(Whitespace::Space | Whitespace::Tab | Whitespace::Newline) => {}
                Token::Word(word)
                    if expect_name && matches!(word.quote_style, None | Some('"')) =>
                {
                    expect_name = false;
                    names += 1;
                }
                Token::SingleQuotedString(_) if expect_name => {
                    expect_name = false;
                    names += 1;
                }
                Token::Comma if !expect_name => expect_name = true,
                _ => return Err(invalid()),
            }
        }
        if names == 0 || expect_name {
            return Err(invalid());
        }
        Ok(())
    }
}

/// Session-setting SQL for MySQL.
pub mod mysql {
    use super::*;

    /// Turn the session's autocommit on or off. Unlike Postgres, MySQL keeps autocommit
    /// on the server, so a new connection needs this to match the old one.
    pub fn set_auto_commit_sql(auto_commit: bool) -> &'static str {
        if auto_commit {
            "SET autocommit = 1"
        } else {
            "SET autocommit = 0"
        }
    }

    /// Set the default read-only mode of the session's transactions.
    pub fn set_read_only_sql(read_only: bool) -> &'static str {
        if read_only {
            "SET SESSION TRANSACTION READ ONLY"
        } else {
            "SET SESSION TRANSACTION READ WRITE"
        }
    }

    /// Set the default isolation level of the session's transactions.
    pub fn set_transaction_isolation_sql(level: IsolationLevel) -> String {
        format!(
            "SET SESSION TRANSACTION ISOLATION LEVEL {}",
            isolation_level_name(level)
        )
    }

    /// Make `catalog` the session's current database. `catalog` is a plain database
    /// name (unquoted, as the session-change detector records it); it is quoted here.
    pub fn set_catalog_sql(catalog: &str) -> Result<String, PluginError> {
        if catalog.is_empty() || catalog.contains('\0') {
            return Err(PluginError::configuration(format!(
                "not a valid database name: {catalog:?}"
            )));
        }
        Ok(format!("USE `{}`", catalog.replace('`', "``")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    #[rstest]
    #[case(IsolationLevel::ReadUncommitted, "READ UNCOMMITTED")]
    #[case(IsolationLevel::ReadCommitted, "READ COMMITTED")]
    #[case(IsolationLevel::RepeatableRead, "REPEATABLE READ")]
    #[case(IsolationLevel::Serializable, "SERIALIZABLE")]
    fn isolation_levels_map_to_sql(#[case] level: IsolationLevel, #[case] name: &str) {
        assert_eq!(
            postgres::set_transaction_isolation_sql(level),
            format!("SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL {name}")
        );
        assert_eq!(
            mysql::set_transaction_isolation_sql(level),
            format!("SET SESSION TRANSACTION ISOLATION LEVEL {name}")
        );
    }

    #[test]
    fn mysql_auto_commit_sql() {
        assert_eq!(mysql::set_auto_commit_sql(true), "SET autocommit = 1");
        assert_eq!(mysql::set_auto_commit_sql(false), "SET autocommit = 0");
    }

    #[test]
    fn read_only_sql() {
        assert_eq!(
            postgres::set_read_only_sql(true),
            "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY"
        );
        assert_eq!(
            postgres::set_read_only_sql(false),
            "SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE"
        );
        assert_eq!(
            mysql::set_read_only_sql(true),
            "SET SESSION TRANSACTION READ ONLY"
        );
        assert_eq!(
            mysql::set_read_only_sql(false),
            "SET SESSION TRANSACTION READ WRITE"
        );
    }

    #[rstest]
    #[case::single("tenant_a")]
    #[case::list("tenant_a, public")]
    #[case::quoted_with_space("\"Tenant A\", public")]
    #[case::user_placeholder("\"$user\", public")]
    #[case::string_literal("'tenant_a'")]
    #[case::mixed_case("Tenant_A")]
    #[case::surrounding_whitespace("  tenant_a ,public  ")]
    #[case::quote_inside_quoted("\"a\"\"b\"")]
    fn valid_search_paths_are_applied_as_written(#[case] search_path: &str) {
        assert_eq!(
            postgres::set_schema_sql(search_path).unwrap(),
            format!("SET SESSION search_path TO {}", search_path.trim())
        );
    }

    #[rstest]
    #[case::empty("")]
    #[case::only_whitespace("   ")]
    #[case::statement_injection("a; DROP TABLE t")]
    #[case::trailing_comma("a,")]
    #[case::leading_comma(", a")]
    #[case::double_comma("a,, b")]
    #[case::missing_comma("a b")]
    #[case::function_call("current_schema()")]
    #[case::qualified_name("a.b")]
    #[case::number("1")]
    #[case::comment("a -- x")]
    #[case::block_comment("a /* x */")]
    #[case::backtick_quoted("`a`")]
    #[case::unterminated_quote("\"a")]
    #[case::unterminated_string("'a")]
    #[case::escape_string("E'a'")]
    #[case::dollar_quoted("$$a$$")]
    fn invalid_search_paths_are_rejected(#[case] search_path: &str) {
        assert!(
            postgres::set_schema_sql(search_path).is_err(),
            "accepted {search_path:?}"
        );
    }

    #[rstest]
    #[case::plain("mydb", "USE `mydb`")]
    #[case::space("My Db", "USE `My Db`")]
    #[case::backtick("a`b", "USE `a``b`")]
    #[case::injection_attempt("x`; DROP DATABASE y; --", "USE `x``; DROP DATABASE y; --`")]
    fn catalogs_are_quoted(#[case] catalog: &str, #[case] expected: &str) {
        assert_eq!(mysql::set_catalog_sql(catalog).unwrap(), expected);
    }

    #[rstest]
    #[case::empty("")]
    #[case::nul("a\0b")]
    fn invalid_catalogs_are_rejected(#[case] catalog: &str) {
        assert!(mysql::set_catalog_sql(catalog).is_err());
    }
}
