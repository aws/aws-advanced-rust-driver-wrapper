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
//! The `auto` variant uses [`SqlRoutingSignal`], which reads the shared `SqlContext` the
//! SQL parser plugin produced, plus the transaction state and session values of the
//! connection the call runs on.

use crate::db_method::{self, DBMethod};
use crate::parser::routing_hint::RoutingHint;
use crate::parser::sql_context::SqlContext;
use crate::parser::statement_type::StatementType;
use crate::states::session_state::SessionValues;

/// The role a routing signal wants a call to run against.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TargetRole {
    /// Route to a reader.
    Reader,
    /// Route to the writer.
    Writer,
    /// Keep the current connection; the call is pinned (e.g. inside a transaction).
    Keep,
    /// The signal has no opinion: the call stays on the current connection.
    NoDecision,
}

/// Internal contract every routing-signal variant implements. Not part of the public
/// API: the enum [`RoutingSignalSeam`] is the dispatch surface (mirrors the private
/// `Strategy` trait behind `HostSelector`). Signals are pure decisions: they do not
/// perform the switch, they only report the desired role.
pub(crate) trait RoutingSignal {
    /// The target role for the current call, given the method being run, the parsed SQL
    /// analysis, and the session the call runs on.
    ///
    /// Takes the method the plugin was called for, the per-call [`SqlContext`] (produced
    /// upstream by the `sqlParser` plugin), whether the connection is inside an active
    /// transaction, and the connection's locally tracked [`SessionValues`]. The engine
    /// reads the last two from the wrapper the pipeline is carrying, the same source the
    /// switch gate uses. A signal decides only on the methods it routes on and returns
    /// [`TargetRole::NoDecision`] for any other. It is infallible: a signal that cannot
    /// decide returns [`TargetRole::NoDecision`] too.
    fn resolve(
        &self,
        method: &DBMethod,
        sql: &SqlContext,
        in_transaction: bool,
        session: &SessionValues,
    ) -> TargetRole;
}

/// Enum-dispatched routing signal.
///
/// Enum dispatch (rather than `Box<dyn RoutingSignal>`) matches the house pattern used
/// by `HostSelector` and `ConnectionPlugin`. Dispatch is via inherent methods; the trait
/// is only an internal contract the variants satisfy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RoutingSignalSeam {
    Sql(SqlRoutingSignal),
}

impl RoutingSignalSeam {
    /// The target role this signal resolves for the current call.
    pub fn resolve(
        &self,
        method: &DBMethod,
        sql: &SqlContext,
        in_transaction: bool,
        session: &SessionValues,
    ) -> TargetRole {
        match self {
            Self::Sql(s) => s.resolve(method, sql, in_transaction, session),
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
    /// read-write, so a plain read that belongs to it is routed to the writer (see
    /// [`is_write_transaction_assumed`](Self::is_write_transaction_assumed)). Opt-in,
    /// from the `assumeWriteTransaction` property.
    pub assume_write_transaction: bool,
}

impl SqlRoutingSignal {
    pub fn new(assume_write_transaction: bool) -> Self {
        Self {
            assume_write_transaction,
        }
    }

    /// Whether the current (or imminent) transaction has to be treated as read-write, so
    /// a read that would otherwise go to a reader goes to the writer instead.
    ///
    /// Applications announce read-only transactions but not read-write ones, so write
    /// intent is inferred from the absence of a read-only declaration. That is a guess,
    /// which is why it is opt-in: it gives up read offloading for transactional reads in
    /// exchange for never starting a read-write transaction on a reader it cannot finish
    /// on. In order:
    ///
    /// 1. The setting is off: no.
    /// 2. The session is explicitly read-only: no (the application stated read intent).
    /// 3. A transaction is open: yes.
    /// 4. Autocommit is off: yes. This counts as a transaction before its first
    ///    statement runs, because the statement being routed is the one that opens it,
    ///    and once it has run on a reader the transaction cannot move.
    /// 5. Otherwise (autocommit on, or never set so the default applies): no.
    fn is_write_transaction_assumed(&self, in_transaction: bool, session: &SessionValues) -> bool {
        if !self.assume_write_transaction {
            return false;
        }
        if session.read_only == Some(true) {
            return false;
        }
        in_transaction || session.auto_commit == Some(false)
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
    ///    to the Reader, unless a write transaction is assumed (see
    ///    [`is_write_transaction_assumed`](SqlRoutingSignal::is_write_transaction_assumed)),
    ///    in which case it routes to the Writer; any write or non-read kind routes to the
    ///    Writer.
    /// 4. When there is no usable classification (no parse result or empty), route to
    ///    the Writer as the safe fallback.
    ///
    /// Only the methods in [`SQL_ROUTED_METHODS`] are routed. Any other method returns
    /// [`TargetRole::NoDecision`].
    fn resolve(
        &self,
        method: &DBMethod,
        sql: &SqlContext,
        in_transaction: bool,
        session: &SessionValues,
    ) -> TargetRole {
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
                    // A plain read goes to a reader, unless it belongs to a transaction
                    // that has to be assumed read-write: then the whole transaction must
                    // start on the writer.
                    if self.is_write_transaction_assumed(in_transaction, session) {
                        TargetRole::Writer
                    } else {
                        TargetRole::Reader
                    }
                } else {
                    TargetRole::Writer
                }
            }
        }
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
                SqlRoutingSignal::default().resolve(
                    &method(name),
                    &sql,
                    false,
                    &SessionValues::default()
                ),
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
                SqlRoutingSignal::default().resolve(
                    &method(name),
                    &sql,
                    false,
                    &SessionValues::default()
                ),
                TargetRole::NoDecision,
                "{name} should not be routed"
            );
        }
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
            SqlRoutingSignal::default().resolve(&execute(), &sql, false, &SessionValues::default()),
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
            SqlRoutingSignal::default().resolve(&execute(), &sql, false, &SessionValues::default()),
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
            SqlRoutingSignal::default().resolve(&execute(), &sql, false, &SessionValues::default()),
            TargetRole::Keep
        );
    }

    // ─── Classification-based routing ─────────────────────────────────────────

    #[test]
    fn plain_read_routes_to_reader() {
        let sql = sql_with(None, Some(vec![StatementType::Read]), Some(false));
        assert_eq!(
            SqlRoutingSignal::default().resolve(&execute(), &sql, false, &SessionValues::default()),
            TargetRole::Reader
        );
    }

    #[test]
    fn locking_read_routes_to_writer() {
        // FOR UPDATE on an otherwise-read statement must go to the writer.
        let sql = sql_with(None, Some(vec![StatementType::Read]), Some(true));
        assert_eq!(
            SqlRoutingSignal::default().resolve(&execute(), &sql, false, &SessionValues::default()),
            TargetRole::Writer
        );
    }

    #[test]
    fn write_statement_routes_to_writer() {
        let sql = sql_with(None, Some(vec![StatementType::Write]), Some(false));
        assert_eq!(
            SqlRoutingSignal::default().resolve(&execute(), &sql, false, &SessionValues::default()),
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
            SqlRoutingSignal::default().resolve(&execute(), &sql, false, &SessionValues::default()),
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
                SqlRoutingSignal::default().resolve(
                    &execute(),
                    &sql,
                    false,
                    &SessionValues::default()
                ),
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
            SqlRoutingSignal::default().resolve(&execute(), &sql, false, &SessionValues::default()),
            TargetRole::Writer
        );
    }

    #[test]
    fn empty_classification_falls_back_to_writer() {
        let sql = sql_with(None, Some(vec![]), None);
        assert_eq!(
            SqlRoutingSignal::default().resolve(&execute(), &sql, false, &SessionValues::default()),
            TargetRole::Writer
        );
    }

    // ─── assumeWriteTransaction ───────────────────────────────────────────────

    fn plain_read() -> SqlContext {
        sql_with(None, Some(vec![StatementType::Read]), Some(false))
    }

    fn assume_write() -> SqlRoutingSignal {
        SqlRoutingSignal::new(true)
    }

    /// Session values with autocommit and read-only set as given.
    fn values(auto_commit: Option<bool>, read_only: Option<bool>) -> SessionValues {
        SessionValues {
            auto_commit,
            read_only,
            ..SessionValues::default()
        }
    }

    /// With the setting off, a plain read goes to a reader even inside a transaction or
    /// with autocommit off.
    #[test]
    fn setting_off_routes_transactional_reads_to_a_reader() {
        for (in_transaction, session) in [
            (true, SessionValues::default()),
            (false, values(Some(false), None)),
        ] {
            assert_eq!(
                SqlRoutingSignal::new(false).resolve(
                    &execute(),
                    &plain_read(),
                    in_transaction,
                    &session
                ),
                TargetRole::Reader,
                "in_transaction = {in_transaction}, {session:?}"
            );
        }
    }

    /// A plain read inside an open transaction goes to the writer.
    #[test]
    fn read_in_a_transaction_routes_to_the_writer() {
        assert_eq!(
            assume_write().resolve(&execute(), &plain_read(), true, &SessionValues::default()),
            TargetRole::Writer
        );
    }

    /// With autocommit off, the read about to open the transaction goes to the writer.
    #[test]
    fn read_with_autocommit_off_routes_to_the_writer() {
        assert_eq!(
            assume_write().resolve(&execute(), &plain_read(), false, &values(Some(false), None)),
            TargetRole::Writer
        );
    }

    /// An explicit read-only declaration wins: the read goes to a reader.
    #[test]
    fn read_only_session_routes_to_a_reader() {
        assert_eq!(
            assume_write().resolve(
                &execute(),
                &plain_read(),
                true,
                &values(Some(false), Some(true))
            ),
            TargetRole::Reader
        );
    }

    /// Outside a transaction with autocommit on, or never set, a read is not part of a
    /// transaction and goes to a reader.
    #[test]
    fn read_outside_a_transaction_routes_to_a_reader() {
        for auto_commit in [None, Some(true)] {
            assert_eq!(
                assume_write().resolve(
                    &execute(),
                    &plain_read(),
                    false,
                    &values(auto_commit, None)
                ),
                TargetRole::Reader,
                "auto_commit = {auto_commit:?}"
            );
        }
    }

    /// The setting only changes plain reads: an explicit reader hint still wins.
    #[test]
    fn reader_hint_wins_over_an_assumed_write_transaction() {
        let sql = sql_with(
            Some(RoutingHint::Reader),
            Some(vec![StatementType::Read]),
            None,
        );
        assert_eq!(
            assume_write().resolve(&execute(), &sql, true, &SessionValues::default()),
            TargetRole::Reader
        );
    }
}
