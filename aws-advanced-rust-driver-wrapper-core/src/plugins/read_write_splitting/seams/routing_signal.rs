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

//! Routing signal seam — decides which role a call should run against.
//!
//! The `auto` variant uses [`SqlRoutingSignal`] (reads the shared `SqlContext` the SQL
//! parser plugin produced) composed with [`ReadOnlyFlagSignal`] via [`CompositeSignal`].
//! `ReadOnlyFlagSignal` is a no-op stub until `setReadOnly` is routed through the
//! pipeline (see the module-level deferral notes).

use crate::db_method::{self, DBMethod};
use crate::parser::routing_hint::RoutingHint;
use crate::parser::sql_context::SqlContext;
use crate::parser::statement_type::StatementType;

/// The role a routing signal wants a call to run against.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TargetRole {
    /// Route to a reader.
    Reader,
    /// Route to the writer.
    Writer,
    /// Keep the current connection; the call is pinned (e.g. inside a transaction).
    Keep,
    /// This signal has no opinion; try the next signal. If no signal decides, the call
    /// stays on the current connection.
    NoDecision,
}

/// Internal contract every routing-signal variant implements. Not part of the public
/// API: the enum [`RoutingSignalSeam`] is the dispatch surface (mirrors the private
/// `Strategy` trait behind `HostSelector`). Signals are pure decisions: they do not
/// perform the switch, they only report the desired role.
pub(crate) trait RoutingSignal {
    /// The target role for the current call, given the method being run and the parsed
    /// SQL analysis.
    ///
    /// Takes the method the plugin was called for and the per-call [`SqlContext`]
    /// (produced upstream by the `sqlParser` plugin). Each signal decides only on the
    /// methods it routes on and returns [`TargetRole::NoDecision`] for any other, so the
    /// next signal can decide. It is infallible: a signal that cannot decide returns
    /// [`TargetRole::NoDecision`] too.
    fn resolve(&self, method: &DBMethod, sql: &SqlContext) -> TargetRole;
}

/// Enum-dispatched routing signal.
///
/// Enum dispatch (rather than `Box<dyn RoutingSignal>`) matches the house pattern used
/// by `HostSelector` and `ConnectionPlugin`. Dispatch is via inherent methods; the trait
/// is only an internal contract the variants satisfy. The [`Composite`](Self::Composite)
/// variant holds its inner signals in a `Vec`, whose heap indirection breaks the
/// otherwise self-referential type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RoutingSignalSeam {
    Sql(SqlRoutingSignal),
    ReadOnlyFlag(ReadOnlyFlagSignal),
    Composite(CompositeSignal),
}

impl RoutingSignalSeam {
    /// The target role this signal resolves for the current call.
    pub fn resolve(&self, method: &DBMethod, sql: &SqlContext) -> TargetRole {
        match self {
            Self::Sql(s) => s.resolve(method, sql),
            Self::ReadOnlyFlag(s) => s.resolve(method, sql),
            Self::Composite(s) => s.resolve(method, sql),
        }
    }
}

/// The methods [`SqlRoutingSignal`] routes on: the ones that carry SQL which can still be
/// sent to another connection.
///
/// - Statement preparation (`prepare`, `prepare_typed`): the statement is prepared on the
///   connection the plugin switches to.
/// - Running a SQL string (the driver wrappers' execute and query methods): the SQL runs
///   on the connection the plugin switches to. `batch_execute` and `simple_query` take a
///   single string that may hold several `;`-separated statements; the parser analyzes
///   each one.
///
/// `describe` is left out: it only reads statement metadata, which is the same on every
/// instance, so switching for it gains nothing, and the switch would carry over to the
/// statements that follow.
const SQL_ROUTED_METHODS: &[&str] = &[
    db_method::PREPARE,
    db_method::PREPARE_TYPED,
    db_method::EXECUTE,
    db_method::EXECUTE_WITH,
    db_method::QUERY,
    db_method::QUERY_ONE,
    db_method::QUERY_OPT,
    db_method::BATCH_EXECUTE,
    db_method::SIMPLE_QUERY,
    db_method::FETCH_MANY,
    db_method::FETCH_OPTIONAL,
];

/// SQL-driven routing: reads the parsed `SqlContext` (routing hint, statement types,
/// `FOR UPDATE`) to decide the role. Requires the `sqlParser` plugin ordered ahead of
/// the read/write splitting plugin.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SqlRoutingSignal {
    /// When true, a transaction with no explicit read-only declaration is treated as
    /// read-write (routed to the writer). Opt-in; deferred until session state exists.
    pub assume_write_transaction: bool,
}

impl SqlRoutingSignal {
    pub fn new(assume_write_transaction: bool) -> Self {
        Self {
            assume_write_transaction,
        }
    }
}

impl RoutingSignal for SqlRoutingSignal {
    /// Resolve the role from the parsed SQL analysis, mirroring the JDBC
    /// `SqlRoutingSignal.roleFromSqlContext` precedence:
    ///
    /// 1. An explicit routing hint wins (`/*@reader*/` → Reader, `/*@writer*/` → Writer,
    ///    `/*@keep*/` → Keep).
    /// 2. Otherwise, a locking read (`FOR UPDATE`/`FOR SHARE`) routes to the Writer.
    /// 3. By statement classification: a set that is entirely non-locking reads routes
    ///    to the Reader; any write or non-read kind routes to the Writer.
    /// 4. When there is no usable classification (no parse result or empty), route to
    ///    the Writer as the safe fallback.
    ///
    /// Only the methods in [`SQL_ROUTED_METHODS`] are routed. Any other method returns
    /// [`TargetRole::NoDecision`], so the next signal can decide.
    fn resolve(&self, method: &DBMethod, sql: &SqlContext) -> TargetRole {
        if !SQL_ROUTED_METHODS.contains(&method.name()) {
            return TargetRole::NoDecision;
        }

        // 1. Explicit hint wins.
        if let Some(hint) = sql.routing_hint {
            return match hint {
                RoutingHint::Reader => TargetRole::Reader,
                RoutingHint::Writer => TargetRole::Writer,
                RoutingHint::Keep => TargetRole::Keep,
            };
        }

        // 2. A locking read (FOR UPDATE / FOR SHARE) must run on the writer.
        if sql.for_update == Some(true) {
            return TargetRole::Writer;
        }

        // 3-4. Decide from the statement classification.
        match sql.statement_types.as_deref() {
            // No parse result at all: safe fallback to the writer.
            None => TargetRole::Writer,
            Some(types) => {
                if types.is_empty() {
                    // Parsed but nothing classified: safe fallback to the writer.
                    return TargetRole::Writer;
                }
                // Only an all-`Read` statement set is eligible for the reader. This is
                // deliberately conservative: a write, or any TransactionControl /
                // SessionControl / Unknown statement, pins to the writer.
                if types.iter().all(|t| *t == StatementType::Read) {
                    // TODO(deferred): when `assume_write_transaction` is honored (needs
                    // session-state read-only/autocommit tracking), a plain read that
                    // opens an undeclared transaction routes to the writer instead.
                    TargetRole::Reader
                } else {
                    TargetRole::Writer
                }
            }
        }
    }
}

/// `setReadOnly`-driven routing. A no-op stub today: no `setReadOnly` method is routed
/// through the Rust pipeline yet, so it never produces a decision.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReadOnlyFlagSignal;

impl RoutingSignal for ReadOnlyFlagSignal {
    fn resolve(&self, _method: &DBMethod, _sql: &SqlContext) -> TargetRole {
        // TODO(deferred): implement once `setReadOnly` is routed through the pipeline
        // and `ClientWrapper::set_read_only` is wired per driver. Until then this
        // signal always abstains, making the `auto` composite effectively SQL-only.
        // Once implemented, it decides only on the `setReadOnly` method, which
        // `SqlRoutingSignal` does not route on, so the composite reaches it.
        TargetRole::NoDecision
    }
}

/// Tries each inner signal in order, returning the first non-[`TargetRole::NoDecision`]
/// result. Used by the `auto` variant to combine SQL routing with `setReadOnly`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CompositeSignal {
    signals: Vec<RoutingSignalSeam>,
}

impl CompositeSignal {
    pub fn new(signals: Vec<RoutingSignalSeam>) -> Self {
        Self { signals }
    }
}

impl RoutingSignal for CompositeSignal {
    fn resolve(&self, method: &DBMethod, sql: &SqlContext) -> TargetRole {
        for signal in &self.signals {
            let decision = signal.resolve(method, sql);
            if decision != TargetRole::NoDecision {
                return decision;
            }
        }
        TargetRole::NoDecision
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sql_with(
        routing_hint: Option<RoutingHint>,
        statement_types: Option<Vec<StatementType>>,
        for_update: Option<bool>,
    ) -> SqlContext {
        SqlContext {
            statement_types,
            for_update,
            routing_hint,
            ..SqlContext::default()
        }
    }

    fn method(name: &str) -> DBMethod {
        DBMethod::new(name, false, false, false, false)
    }

    /// A method the SQL signal routes on.
    fn execute() -> DBMethod {
        method(db_method::EXECUTE)
    }

    // ─── Which methods the SQL signal routes on ───────────────────────────────

    /// Every prepare and SQL-string method is routed: a plain read goes to a reader.
    #[test]
    fn sql_signal_routes_on_prepare_and_sql_execute_methods() {
        let sql = sql_with(None, Some(vec![StatementType::Read]), Some(false));
        for name in SQL_ROUTED_METHODS {
            assert_eq!(
                SqlRoutingSignal::default().resolve(&method(name), &sql),
                TargetRole::Reader,
                "{name} should be routed"
            );
        }
    }

    /// Any other method gets no decision from the SQL signal, even with SQL analysis
    /// present that would otherwise decide (here, an explicit writer hint).
    #[test]
    fn sql_signal_abstains_on_other_methods() {
        let sql = sql_with(
            Some(RoutingHint::Writer),
            Some(vec![StatementType::Write]),
            None,
        );
        for name in [
            db_method::DESCRIBE,
            db_method::BEGIN,
            db_method::COMMIT,
            db_method::ROLLBACK,
            db_method::CLEAR_CACHED_STATEMENTS,
            db_method::OPEN,
            db_method::NOTIFY_CONNECTION_CHANGED,
        ] {
            assert_eq!(
                SqlRoutingSignal::default().resolve(&method(name), &sql),
                TargetRole::NoDecision,
                "{name} should not be routed"
            );
        }
    }

    /// On a method the SQL signal does not route on, the composite falls through to the
    /// next signal (here, an abstaining one, so the whole composite abstains).
    #[test]
    fn composite_falls_through_when_the_sql_signal_abstains_on_the_method() {
        let composite = CompositeSignal::new(vec![
            RoutingSignalSeam::Sql(SqlRoutingSignal::default()),
            RoutingSignalSeam::ReadOnlyFlag(ReadOnlyFlagSignal),
        ]);
        let sql = sql_with(None, Some(vec![StatementType::Write]), None);
        assert_eq!(
            composite.resolve(&method(db_method::DESCRIBE), &sql),
            TargetRole::NoDecision
        );
    }

    // ─── Explicit hint wins ───────────────────────────────────────────────────

    #[test]
    fn hint_reader_wins_over_a_write_statement() {
        let sql = sql_with(
            Some(RoutingHint::Reader),
            Some(vec![StatementType::Write]),
            None,
        );
        assert_eq!(
            SqlRoutingSignal::default().resolve(&execute(), &sql),
            TargetRole::Reader
        );
    }

    #[test]
    fn hint_writer_wins_over_a_read_statement() {
        let sql = sql_with(
            Some(RoutingHint::Writer),
            Some(vec![StatementType::Read]),
            None,
        );
        assert_eq!(
            SqlRoutingSignal::default().resolve(&execute(), &sql),
            TargetRole::Writer
        );
    }

    #[test]
    fn hint_keep_is_reported() {
        let sql = sql_with(
            Some(RoutingHint::Keep),
            Some(vec![StatementType::Read]),
            None,
        );
        assert_eq!(
            SqlRoutingSignal::default().resolve(&execute(), &sql),
            TargetRole::Keep
        );
    }

    // ─── Classification-based routing ─────────────────────────────────────────

    #[test]
    fn plain_read_routes_to_reader() {
        let sql = sql_with(None, Some(vec![StatementType::Read]), Some(false));
        assert_eq!(
            SqlRoutingSignal::default().resolve(&execute(), &sql),
            TargetRole::Reader
        );
    }

    #[test]
    fn locking_read_routes_to_writer() {
        // FOR UPDATE on an otherwise-read statement must go to the writer.
        let sql = sql_with(None, Some(vec![StatementType::Read]), Some(true));
        assert_eq!(
            SqlRoutingSignal::default().resolve(&execute(), &sql),
            TargetRole::Writer
        );
    }

    #[test]
    fn write_statement_routes_to_writer() {
        let sql = sql_with(None, Some(vec![StatementType::Write]), Some(false));
        assert_eq!(
            SqlRoutingSignal::default().resolve(&execute(), &sql),
            TargetRole::Writer
        );
    }

    #[test]
    fn mixed_read_and_write_routes_to_writer() {
        let sql = sql_with(
            None,
            Some(vec![StatementType::Read, StatementType::Write]),
            Some(false),
        );
        assert_eq!(
            SqlRoutingSignal::default().resolve(&execute(), &sql),
            TargetRole::Writer
        );
    }

    #[test]
    fn non_read_statement_kinds_route_to_writer() {
        for kind in [
            StatementType::TransactionControl,
            StatementType::SessionControl,
            StatementType::Unknown,
        ] {
            let sql = sql_with(None, Some(vec![kind]), None);
            assert_eq!(
                SqlRoutingSignal::default().resolve(&execute(), &sql),
                TargetRole::Writer,
                "{kind:?} should route to the writer"
            );
        }
    }

    // ─── Safe fallback when there is no usable classification ─────────────────

    #[test]
    fn no_parse_result_falls_back_to_writer() {
        let sql = sql_with(None, None, None);
        assert_eq!(
            SqlRoutingSignal::default().resolve(&execute(), &sql),
            TargetRole::Writer
        );
    }

    #[test]
    fn empty_classification_falls_back_to_writer() {
        let sql = sql_with(None, Some(vec![]), None);
        assert_eq!(
            SqlRoutingSignal::default().resolve(&execute(), &sql),
            TargetRole::Writer
        );
    }

    // ─── ReadOnlyFlagSignal is a no-op stub ───────────────────────────────────

    #[test]
    fn read_only_flag_signal_abstains() {
        let sql = sql_with(Some(RoutingHint::Reader), None, None);
        assert_eq!(
            ReadOnlyFlagSignal.resolve(&execute(), &sql),
            TargetRole::NoDecision
        );
    }

    // ─── CompositeSignal fall-through ─────────────────────────────────────────

    #[test]
    fn composite_returns_first_decisive_signal() {
        // ReadOnlyFlag abstains, so the SQL signal's decision is used.
        let composite = CompositeSignal::new(vec![
            RoutingSignalSeam::ReadOnlyFlag(ReadOnlyFlagSignal),
            RoutingSignalSeam::Sql(SqlRoutingSignal::default()),
        ]);
        let sql = sql_with(None, Some(vec![StatementType::Read]), Some(false));
        assert_eq!(composite.resolve(&execute(), &sql), TargetRole::Reader);
    }

    #[test]
    fn composite_with_only_abstaining_signals_abstains() {
        let composite =
            CompositeSignal::new(vec![RoutingSignalSeam::ReadOnlyFlag(ReadOnlyFlagSignal)]);
        let sql = sql_with(Some(RoutingHint::Writer), None, None);
        assert_eq!(composite.resolve(&execute(), &sql), TargetRole::NoDecision);
    }
}
