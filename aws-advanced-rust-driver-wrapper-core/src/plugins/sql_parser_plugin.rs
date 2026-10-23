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

//! SQL parser plugin — producer of shared SQL analysis.
//!
//! Ordered before consumers (read/write routing, encryption). Before delegating
//! downstream, it classifies the current SQL once and records the result in the
//! pipeline's [`SqlContext`](crate::parser::SqlContext), so consumers read
//! `ctx.sql_context()` instead of re-parsing.
//!
//! The plugin is stateless and side-effect free with respect to the connection:
//! it only reads `ctx.sql` and writes analysis into the per-call
//! context. Consumers layer their own policy (routing, encryption) and any
//! session/transaction state on top of the classification.
//!
//! Besides classification, the analysis records what the SQL writes: the
//! written tables, the `$N` parameter → column mapping, what could not be
//! established, and the annotation-free SQL to send. Each statement is parsed
//! once and that parse feeds both classification and the write analysis.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use async_trait::async_trait;

use crate::connection_props::ConnectionStringParser;
use crate::db_method;
use crate::db_method::DBMethod;
use crate::driver_dialect::{DatabaseFamily, DriverDialect};
use crate::errors::plugin_error::PluginError;
use crate::parser::sql_analysis::{analyze_parsed, parse_routing_hint, parse_statements};
use crate::parser::sql_context::SqlContext;
use crate::parser::statement_split::split_statements;
use crate::parser::statement_type::StatementType;
use crate::parser::write_mapping::{WriteMappingMode, analyze_write_parsed, clean_sql};
use crate::pipeline_context::PipelineContext;
use crate::plugins::connection_plugin::{
    AnyResult, ConnectionPlugin as ConnectionPluginEnum, ExecuteFunc,
};
use crate::plugins::connection_plugin_trait::ConnectionPlugin;
use crate::storage::CacheMap;

/// Plugin code used in `wrapperPlugins` to enable the SQL parser.
pub const SQL_PARSER_PLUGIN_CODE: &str = "sqlParser";

/// How long a parsed result stays cached. SQL text is part of the cache key, so
/// a TTL bounds growth under high query-text cardinality (`CacheMap` also evicts
/// expired entries on a periodic sweep). Tunable if profiling motivates it.
const PARSE_CACHE_TTL: Duration = Duration::from_secs(10 * 60);

/// How a SQL string is analyzed, decided by the method that runs it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum AnalysisScope {
    /// The SQL is one statement and may carry `$N` parameters.
    Single,
    /// The SQL may hold several `;`-separated statements and carries no
    /// parameters; each statement is analyzed on its own.
    PerStatement,
}

impl AnalysisScope {
    fn for_method(method: &DBMethod) -> Self {
        match method.name() {
            db_method::BATCH_EXECUTE | db_method::SIMPLE_QUERY => Self::PerStatement,
            _ => Self::Single,
        }
    }
}

/// Everything a cached analysis depends on besides the dialect family, which is
/// fixed for the connection that owns the cache.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ParseCacheKey {
    sql: String,
    mode: WriteMappingMode,
    scope: AnalysisScope,
}

/// Producer plugin that analyzes the current SQL and shares the result via the
/// pipeline `SqlContext`.
///
/// Results are cached by SQL text, mapping mode, and analysis scope, so a
/// repeatedly-executed statement is parsed once. The cache lives on the plugin
/// instance, which is per-connection because the plugin chain is built per
/// connection.
pub struct SqlParserPlugin {
    subscribed_methods: HashSet<&'static str>,
    write_mapping: WriteMappingMode,
    parse_cache: CacheMap<ParseCacheKey, SqlContext>,
}

impl Default for SqlParserPlugin {
    fn default() -> Self {
        Self::new()
    }
}

impl SqlParserPlugin {
    /// A plugin using the default [`WriteMappingMode`].
    pub fn new() -> Self {
        Self::with_write_mapping(WriteMappingMode::default())
    }

    /// A plugin that maps `$N` parameters to columns according to `mode`.
    pub fn with_write_mapping(mode: WriteMappingMode) -> Self {
        Self {
            subscribed_methods: HashSet::from([db_method::ALL]),
            write_mapping: mode,
            parse_cache: CacheMap::new(),
        }
    }

    /// Analyze `sql` under the plugin's configured default mode.
    #[cfg(test)]
    fn analyze(&self, sql: &str, family: DatabaseFamily, scope: AnalysisScope) -> SqlContext {
        self.analyze_with_mode(sql, family, scope, self.write_mapping)
    }

    /// Analyze `sql` into a `SqlContext` under `mode`, reusing a cached result
    /// when present. The mode is part of the cache key, so a connection that
    /// changes `encryption_write_mapping` is served a fresh analysis.
    fn analyze_with_mode(
        &self,
        sql: &str,
        family: DatabaseFamily,
        scope: AnalysisScope,
        mode: WriteMappingMode,
    ) -> SqlContext {
        let key = ParseCacheKey {
            sql: sql.to_string(),
            mode,
            scope,
        };
        if let Some(cached) = self.parse_cache.get(&key) {
            return cached;
        }
        let ctx = match scope {
            AnalysisScope::Single => analyze_single(sql, family, mode),
            AnalysisScope::PerStatement => analyze_each(sql, family, mode),
        };
        self.parse_cache.put(key, ctx.clone(), PARSE_CACHE_TTL);
        ctx
    }
}

/// Analyze `sql` as one unit, parsing its annotation-free text once for both
/// classification and the write analysis.
fn analyze_single(sql: &str, family: DatabaseFamily, mode: WriteMappingMode) -> SqlContext {
    let clean = clean_sql(sql);
    let parsed = parse_statements(clean.as_deref().unwrap_or(sql), family);
    let (statement_types, for_update) = analyze_parsed(sql, family, parsed.as_deref());
    let write = analyze_write_parsed(sql, clean, parsed.as_deref(), mode);
    SqlContext {
        statement_types: Some(statement_types),
        for_update: Some(for_update),
        // Hints are comments, so read them from the text the application wrote.
        routing_hint: parse_routing_hint(sql),
        tables: Some(write.tables),
        param_mapping: Some(write.param_mapping),
        clean_sql: write.clean_sql,
        limitations: Some(write.limitations),
    }
}

/// Analyze each `;`-separated statement of `sql` on its own and fold the results
/// into one context: statement types in order, written tables and limitations
/// merged in order without duplicates, and an empty mapping because such SQL
/// carries no parameters. An unreadable statement contributes its own
/// limitation without hiding its neighbours.
fn analyze_each(sql: &str, family: DatabaseFamily, mode: WriteMappingMode) -> SqlContext {
    let segments = split_statements(sql);
    if segments.is_empty() {
        return analyze_single(sql, family, mode);
    }
    // Like classification of a whole string, a row lock is reported only for a
    // lone statement.
    let lone = segments.len() == 1;
    let mut statement_types: Vec<StatementType> = Vec::new();
    let mut for_update = false;
    let mut tables: Vec<String> = Vec::new();
    let mut limitations = Vec::new();
    for segment in segments {
        let clean = clean_sql(segment);
        let parsed = parse_statements(clean.as_deref().unwrap_or(segment), family);
        let (types, locks) = analyze_parsed(segment, family, parsed.as_deref());
        statement_types.extend(types);
        for_update |= lone && locks;
        let write = analyze_write_parsed(segment, clean, parsed.as_deref(), mode);
        for table in write.tables {
            if !tables.contains(&table) {
                tables.push(table);
            }
        }
        for limitation in write.limitations {
            if !limitations.contains(&limitation) {
                limitations.push(limitation);
            }
        }
    }
    SqlContext {
        statement_types: Some(statement_types),
        for_update: Some(for_update),
        routing_hint: parse_routing_hint(sql),
        tables: Some(tables),
        param_mapping: Some(HashMap::new()),
        // Stripping the whole string keeps every byte between annotations.
        clean_sql: clean_sql(sql),
        limitations: Some(limitations),
    }
}

/// Install `analysis` as the context's SQL analysis. A mapping already on the
/// context came from a statement prepared through the wrapper, whose parameters
/// were fixed when it was prepared, so it stays authoritative; every other field
/// is taken from `analysis`.
fn install_analysis(current: &mut SqlContext, analysis: SqlContext) {
    let seeded = current.param_mapping.take();
    *current = analysis;
    if seeded.is_some() {
        current.param_mapping = seeded;
    }
}

/// The parse cache is runtime state, not part of the plugin's identity — compare
/// the subscribed methods and the mapping mode.
impl PartialEq for SqlParserPlugin {
    fn eq(&self, other: &Self) -> bool {
        self.subscribed_methods == other.subscribed_methods
            && self.write_mapping == other.write_mapping
    }
}

impl Eq for SqlParserPlugin {}

impl std::fmt::Debug for SqlParserPlugin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqlParserPlugin")
            .field("subscribed_methods", &self.subscribed_methods)
            .field("write_mapping", &self.write_mapping)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl ConnectionPlugin for SqlParserPlugin {
    fn subscribed_methods(&self) -> &HashSet<&'static str> {
        &self.subscribed_methods
    }

    /// Analyze the current SQL (if any) into the shared `SqlContext`, then
    /// delegate downstream. Runs before consumers so they can read the result.
    async fn execute<'a, D, P>(
        &'a self,
        _plugins: &[ConnectionPluginEnum],
        wrapper: D::Wrapper,
        method: &DBMethod,
        ctx: &PipelineContext<'_, D, P>,
        execute_func: ExecuteFunc<'a, D>,
    ) -> (D::Wrapper, Result<AnyResult, PluginError>)
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
        D::Wrapper: 'a,
    {
        if let Some(sql) = ctx.sql {
            // Resolve the write-mapping mode from this connection's properties,
            // falling back to the plugin's configured default. The property
            // (encryption_write_mapping) is owned by the encryption config but
            // consumed here, where the analysis is produced.
            let mode = if ctx.props().get("encryption_write_mapping").is_some() {
                WriteMappingMode::from_props(&ctx.props())
            } else {
                self.write_mapping
            };
            let analysis = self.analyze_with_mode(
                sql,
                ctx.driver_dialect.database_family(),
                AnalysisScope::for_method(method),
                mode,
            );
            ctx.update_sql_context(|c| install_analysis(c, analysis));
        }
        execute_func(wrapper).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::driver_dialect::DatabaseFamily::Postgres;
    use crate::parser::sql_context::AnalysisLimitation::{
        NonParameterValueWritten, ParameterComparedToColumn, UnreadableStatement,
    };
    use AnalysisScope::{PerStatement, Single};
    use WriteMappingMode::AstOnly;
    use rstest::rstest;

    #[test]
    fn subscribes_to_all_methods() {
        let plugin = SqlParserPlugin::new();
        assert!(plugin.subscribed_methods().contains(db_method::ALL));
    }

    #[test]
    fn plugin_code_is_sql_parser() {
        assert_eq!(SQL_PARSER_PLUGIN_CODE, "sqlParser");
    }

    #[test]
    fn analyze_populates_context_fields() {
        let plugin = SqlParserPlugin::new();
        let ctx = plugin.analyze("SELECT * FROM t FOR UPDATE", Postgres, Single);
        assert_eq!(
            ctx.statement_types.as_deref(),
            Some(&[StatementType::Write][..])
        );
        assert_eq!(ctx.for_update, Some(true));
        assert_eq!(ctx.routing_hint, None);
    }

    #[test]
    fn analyze_parses_routing_hint() {
        let plugin = SqlParserPlugin::new();
        let ctx = plugin.analyze("/*@reader*/ SELECT 1", Postgres, Single);
        assert_eq!(ctx.routing_hint, Some(crate::RoutingHint::Reader));
        assert_eq!(
            ctx.statement_types.as_deref(),
            Some(&[StatementType::Read][..])
        );
    }

    #[test]
    fn analyze_caches_by_sql_text() {
        let plugin = SqlParserPlugin::new();
        let sql = "SELECT 1";
        assert_eq!(plugin.parse_cache.size(), 0);
        let first = plugin.analyze(sql, Postgres, Single);
        assert_eq!(
            plugin.parse_cache.size(),
            1,
            "first call populates the cache"
        );
        // Second call returns the cached value and does not grow the cache.
        let second = plugin.analyze(sql, Postgres, Single);
        assert_eq!(plugin.parse_cache.size(), 1, "second call reuses the cache");
        assert_eq!(first.statement_types, second.statement_types);
    }

    #[test]
    fn plugins_are_equal_ignoring_cache() {
        let a = SqlParserPlugin::new();
        let b = SqlParserPlugin::new();
        // Populating one plugin's cache must not affect identity comparison.
        let _ = a.analyze("SELECT 1", Postgres, Single);
        assert_eq!(a, b);
    }

    #[test]
    fn plugins_with_different_mapping_modes_differ() {
        assert_ne!(
            SqlParserPlugin::new(),
            SqlParserPlugin::with_write_mapping(AstOnly)
        );
    }

    fn mapping(pairs: &[(u32, &str)]) -> HashMap<u32, String> {
        pairs.iter().map(|(n, c)| (*n, c.to_string())).collect()
    }

    fn names(names: &[&str]) -> Vec<String> {
        names.iter().map(|n| n.to_string()).collect()
    }

    const PLAIN_INSERT: &str = "INSERT INTO users (name, ssn) VALUES ($1, $2)";
    const ANNOTATED_INSERT: &str =
        "INSERT INTO users (name, ssn) VALUES ($1, /*@encrypt:vault.secret*/ $2)";

    #[rstest]
    #[case::plain(PLAIN_INSERT, &[(1, "users.name"), (2, "users.ssn")], None)]
    #[case::annotated(
        ANNOTATED_INSERT,
        &[(1, "users.name"), (2, "users.secret")],
        Some(PLAIN_INSERT)
    )]
    fn single_statement_write_fields_are_populated(
        #[case] sql: &str,
        #[case] expected_mapping: &[(u32, &str)],
        #[case] expected_clean: Option<&str>,
    ) {
        let ctx = SqlParserPlugin::new().analyze(sql, Postgres, Single);
        assert_eq!(
            ctx.statement_types.as_deref(),
            Some(&[StatementType::Write][..])
        );
        assert_eq!(ctx.tables, Some(names(&["users"])));
        assert_eq!(ctx.param_mapping, Some(mapping(expected_mapping)));
        assert_eq!(ctx.limitations, Some(vec![]));
        assert_eq!(ctx.clean_sql.as_deref(), expected_clean);
    }

    #[rstest]
    #[case::read("SELECT * FROM users WHERE id = $1")]
    #[case::write(PLAIN_INSERT)]
    #[case::routing_hint("/*@reader*/ SELECT 1")]
    #[case::unreadable("not sql at all")]
    fn sql_without_annotations_is_sent_unchanged(
        #[case] sql: &str,
        #[values(Single, PerStatement)] scope: AnalysisScope,
    ) {
        let ctx = SqlParserPlugin::new().analyze(sql, Postgres, scope);
        assert_eq!(ctx.clean_sql, None);
    }

    #[test]
    fn routing_hint_is_read_from_the_original_sql_when_annotations_are_stripped() {
        let sql = "/*@writer*/ UPDATE users SET ssn = /*@encrypt:users.ssn*/ $1";
        let ctx = SqlParserPlugin::new().analyze(sql, Postgres, Single);
        assert_eq!(ctx.routing_hint, Some(crate::RoutingHint::Writer));
        assert_eq!(
            ctx.clean_sql.as_deref(),
            Some("/*@writer*/ UPDATE users SET ssn = $1")
        );
    }

    #[test]
    fn parse_failure_is_recorded_as_unreadable() {
        let ctx = SqlParserPlugin::new().analyze("not sql at all", Postgres, Single);
        assert_eq!(
            ctx.statement_types.as_deref(),
            Some(&[StatementType::Unknown][..])
        );
        assert_eq!(ctx.limitations, Some(vec![UnreadableStatement]));
        assert_eq!(ctx.tables, Some(vec![]));
        assert_eq!(ctx.param_mapping, Some(HashMap::new()));
    }

    #[test]
    fn statement_writing_nothing_is_complete_with_no_limitations() {
        let ctx = SqlParserPlugin::new().analyze("SELECT 1", Postgres, Single);
        assert_eq!(ctx.tables, Some(vec![]));
        assert_eq!(ctx.param_mapping, Some(HashMap::new()));
        assert_eq!(ctx.limitations, Some(vec![]));
    }

    #[test]
    fn multi_statement_string_folds_each_statement() {
        let sql = "INSERT INTO users (ssn) VALUES ('1;2'); \
                   UPDATE orders SET note = /*@encrypt:orders.note*/ 'x'; \
                   INSERT INTO users (ssn) VALUES ('3'); \
                   not sql at all";
        let ctx = SqlParserPlugin::new().analyze(sql, Postgres, PerStatement);
        assert_eq!(
            ctx.statement_types.as_deref(),
            Some(
                &[
                    StatementType::Write,
                    StatementType::Write,
                    StatementType::Write,
                    StatementType::Unknown
                ][..]
            )
        );
        assert_eq!(ctx.for_update, Some(false));
        assert_eq!(ctx.tables, Some(names(&["users", "orders"])));
        assert_eq!(ctx.param_mapping, Some(HashMap::new()));
        assert_eq!(
            ctx.limitations,
            Some(vec![
                NonParameterValueWritten {
                    column: "users.ssn".to_string()
                },
                NonParameterValueWritten {
                    column: "orders.note".to_string()
                },
                UnreadableStatement,
            ])
        );
        assert_eq!(
            ctx.clean_sql.as_deref(),
            Some(
                "INSERT INTO users (ssn) VALUES ('1;2'); \
                 UPDATE orders SET note = 'x'; \
                 INSERT INTO users (ssn) VALUES ('3'); \
                 not sql at all"
            )
        );
    }

    #[test]
    fn lone_statement_through_a_multi_statement_method_keeps_its_lock() {
        let ctx =
            SqlParserPlugin::new().analyze("SELECT * FROM t FOR UPDATE;", Postgres, PerStatement);
        assert_eq!(ctx.for_update, Some(true));
    }

    #[rstest]
    #[case::batch_execute(db_method::BATCH_EXECUTE, PerStatement)]
    #[case::simple_query(db_method::SIMPLE_QUERY, PerStatement)]
    #[case::execute(db_method::EXECUTE, Single)]
    #[case::query(db_method::QUERY, Single)]
    #[case::prepare(db_method::PREPARE, Single)]
    fn scope_follows_the_method(#[case] name: &str, #[case] expected: AnalysisScope) {
        let method = DBMethod::new(name, false, false, false, false);
        assert_eq!(AnalysisScope::for_method(&method), expected);
    }

    #[test]
    fn cache_is_keyed_by_scope() {
        let plugin = SqlParserPlugin::new();
        let sql = "INSERT INTO users (ssn) VALUES ($1)";
        let single = plugin.analyze(sql, Postgres, Single);
        assert_eq!(plugin.parse_cache.size(), 1);
        let batch = plugin.analyze(sql, Postgres, PerStatement);
        assert_eq!(
            plugin.parse_cache.size(),
            2,
            "batch analysis is cached apart"
        );
        assert_eq!(single.param_mapping, Some(mapping(&[(1, "users.ssn")])));
        assert_eq!(batch.param_mapping, Some(HashMap::new()));

        let _ = plugin.analyze(sql, Postgres, Single);
        let _ = plugin.analyze(sql, Postgres, PerStatement);
        assert_eq!(plugin.parse_cache.size(), 2, "same inputs reuse the cache");
    }

    #[test]
    fn cache_is_keyed_by_mapping_mode() {
        let mut plugin = SqlParserPlugin::new();
        let first = plugin.analyze(ANNOTATED_INSERT, Postgres, Single);
        assert_eq!(plugin.parse_cache.size(), 1);

        plugin.write_mapping = AstOnly;
        let second = plugin.analyze(ANNOTATED_INSERT, Postgres, Single);
        assert_eq!(plugin.parse_cache.size(), 2, "another mode is cached apart");
        assert_eq!(
            first.param_mapping,
            Some(mapping(&[(1, "users.name"), (2, "users.secret")]))
        );
        assert_eq!(
            second.param_mapping,
            Some(mapping(&[(1, "users.name"), (2, "users.ssn")]))
        );

        let _ = plugin.analyze(ANNOTATED_INSERT, Postgres, Single);
        assert_eq!(plugin.parse_cache.size(), 2, "same mode reuses the cache");
    }

    #[test]
    fn seeded_mapping_survives_installing_an_analysis() {
        let seeded = mapping(&[(1, "users.ssn")]);
        let mut current = SqlContext {
            param_mapping: Some(seeded.clone()),
            ..SqlContext::default()
        };
        // The prepared SQL has already been stripped, so the walk alone would
        // map a different column.
        let analysis = SqlParserPlugin::new().analyze(
            "UPDATE users SET note = $1 WHERE id = $2",
            Postgres,
            Single,
        );

        install_analysis(&mut current, analysis);

        assert_eq!(current.param_mapping, Some(seeded));
        assert_eq!(
            current.statement_types.as_deref(),
            Some(&[StatementType::Write][..])
        );
        assert_eq!(current.tables, Some(names(&["users"])));
        assert_eq!(
            current.limitations,
            Some(vec![ParameterComparedToColumn {
                ordinal: 2,
                column: "users.id".to_string()
            }])
        );
    }

    #[test]
    fn unseeded_context_takes_the_whole_analysis() {
        let mut current = SqlContext::default();
        let analysis = SqlParserPlugin::new().analyze(PLAIN_INSERT, Postgres, Single);

        install_analysis(&mut current, analysis);

        assert_eq!(
            current.param_mapping,
            Some(mapping(&[(1, "users.name"), (2, "users.ssn")]))
        );
    }
}
