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

use std::collections::HashSet;
use std::time::Duration;

use async_trait::async_trait;

use crate::connection_props::ConnectionStringParser;
use crate::db_method;
use crate::db_method::DBMethod;
use crate::driver_dialect::DriverDialect;
use crate::errors::plugin_error::PluginError;
use crate::parser::sql_analysis::{analyze_sql, parse_routing_hint};
use crate::parser::sql_context::SqlContext;
use crate::pipeline_context::PipelineContext;
use crate::plugins::connection_plugin::{AnyResult, ExecuteFunc};
use crate::plugins::connection_plugin_trait::ConnectionPlugin;
use crate::storage::CacheMap;

/// Plugin code used in `wrapperPlugins` to enable the SQL parser.
pub const SQL_PARSER_PLUGIN_CODE: &str = "sqlParser";

/// How long a parsed result stays cached. SQL text is the cache key, so a TTL
/// bounds growth under high query-text cardinality (`CacheMap` also evicts
/// expired entries on a periodic sweep). Tunable if profiling motivates it.
const PARSE_CACHE_TTL: Duration = Duration::from_secs(10 * 60);

/// Producer plugin that classifies the current SQL and shares the result via the
/// pipeline `SqlContext`.
///
/// Parse results are cached by SQL text so a repeatedly-executed statement is
/// parsed once. The cache lives on the plugin instance, which is per-connection
/// (the chain is built per connection), mirroring the JDBC parser plugin's
/// per-connection cache.
pub struct SqlParserPlugin {
    subscribed_methods: HashSet<&'static str>,
    parse_cache: CacheMap<String, SqlContext>,
}

impl Default for SqlParserPlugin {
    fn default() -> Self {
        Self::new()
    }
}

impl SqlParserPlugin {
    pub fn new() -> Self {
        Self {
            subscribed_methods: HashSet::from([db_method::ALL]),
            parse_cache: CacheMap::new(),
        }
    }

    /// Parse `sql` into a `SqlContext`, reusing a cached result when present.
    fn analyze(&self, sql: &str, family: crate::driver_dialect::DatabaseFamily) -> SqlContext {
        if let Some(cached) = self.parse_cache.get(&sql.to_string()) {
            return cached;
        }
        let (statement_types, for_update) = analyze_sql(sql, family);
        let ctx = SqlContext {
            statement_types: Some(statement_types),
            for_update: Some(for_update),
            routing_hint: parse_routing_hint(sql),
            // TODO(KMS): populate `tables`, `param_mapping`, and `clean_sql`.
            // JDBC extracts affected tables, parameter->column mappings, and
            // strips `/*@encrypt:table.column*/` annotations here. Those require
            // AST table/column walking and annotation parsing, and are only
            // consumed by the KMS plugin; implement with that feature.
            ..SqlContext::default()
        };
        self.parse_cache
            .put(sql.to_string(), ctx.clone(), PARSE_CACHE_TTL);
        ctx
    }
}

/// The parse cache is runtime state, not part of the plugin's identity — compare
/// only the subscribed methods.
impl PartialEq for SqlParserPlugin {
    fn eq(&self, other: &Self) -> bool {
        self.subscribed_methods == other.subscribed_methods
    }
}

impl Eq for SqlParserPlugin {}

impl std::fmt::Debug for SqlParserPlugin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqlParserPlugin")
            .field("subscribed_methods", &self.subscribed_methods)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl ConnectionPlugin for SqlParserPlugin {
    fn subscribed_methods(&self) -> &HashSet<&'static str> {
        &self.subscribed_methods
    }

    /// Classify the current SQL (if any) into the shared `SqlContext`, then
    /// delegate downstream. Runs before consumers so they can read the result.
    async fn execute<'a, D, P>(
        &'a self,
        wrapper: D::Wrapper,
        _method: &DBMethod,
        ctx: &PipelineContext<'_, D, P>,
        execute_func: ExecuteFunc<'a, D>,
    ) -> (D::Wrapper, Result<AnyResult, PluginError>)
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
        D::Wrapper: 'a,
    {
        if let Some(sql) = ctx.sql {
            let analysis = self.analyze(sql, ctx.driver_dialect.database_family());
            ctx.update_sql_context(|c| *c = analysis);
        }
        execute_func(wrapper).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::StatementType;
    use crate::driver_dialect::DatabaseFamily::Postgres;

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
        let ctx = plugin.analyze("SELECT * FROM t FOR UPDATE", Postgres);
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
        let ctx = plugin.analyze("/*@reader*/ SELECT 1", Postgres);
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
        let first = plugin.analyze(sql, Postgres);
        assert_eq!(
            plugin.parse_cache.size(),
            1,
            "first call populates the cache"
        );
        // Second call returns the cached value and does not grow the cache.
        let second = plugin.analyze(sql, Postgres);
        assert_eq!(plugin.parse_cache.size(), 1, "second call reuses the cache");
        assert_eq!(first.statement_types, second.statement_types);
    }

    #[test]
    fn plugins_are_equal_ignoring_cache() {
        let a = SqlParserPlugin::new();
        let b = SqlParserPlugin::new();
        // Populating one plugin's cache must not affect identity comparison.
        let _ = a.analyze("SELECT 1", Postgres);
        assert_eq!(a, b);
    }
}
