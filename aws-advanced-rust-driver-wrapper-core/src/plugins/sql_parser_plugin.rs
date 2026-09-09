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
//! pipeline's [`SqlContext`](crate::sql_context::SqlContext), so consumers read
//! `ctx.sql_context()` instead of re-parsing.
//!
//! The plugin is stateless and side-effect free with respect to the connection:
//! it only reads `ctx.sql` and writes analysis into the per-call
//! context. Consumers layer their own policy (routing, encryption) and any
//! session/transaction state on top of the classification.

use std::collections::HashSet;

use async_trait::async_trait;

use crate::connection_props::ConnectionStringParser;
use crate::db_method;
use crate::db_method::DBMethod;
use crate::driver_dialect::DriverDialect;
use crate::errors::plugin_error::PluginError;
use crate::pipeline_context::PipelineContext;
use crate::plugins::connection_plugin::{AnyResult, ExecuteFunc};
use crate::plugins::connection_plugin_trait::ConnectionPlugin;
use crate::sql_classifier::{classify_statements, has_lock_clause, parse_routing_hint};

/// Plugin code used in `wrapperPlugins` to enable the SQL parser.
pub const SQL_PARSER_PLUGIN_CODE: &str = "sqlParser";

/// Producer plugin that classifies the current SQL and shares the result via the
/// pipeline `SqlContext`.
#[derive(Debug, PartialEq, Eq)]
pub struct SqlParserPlugin {
    subscribed_methods: HashSet<&'static str>,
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
        }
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
            let family = ctx.driver_dialect.database_family();
            let query_types = classify_statements(sql, family);
            let for_update = has_lock_clause(sql, family);
            let routing_hint = parse_routing_hint(sql);
            ctx.update_sql_context(|c| {
                c.query_types = Some(query_types);
                c.for_update = Some(for_update);
                c.routing_hint = routing_hint;
                // TODO(KMS): populate `tables`, `param_mapping`, and `clean_sql`.
                // JDBC extracts affected tables, parameter->column mappings, and
                // strips `/*@encrypt:table.column*/` annotations here. Those
                // require AST table/column walking and annotation parsing, and are
                // only consumed by the KMS plugin; implement with that feature.
            });
        }
        execute_func(wrapper).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subscribes_to_all_methods() {
        let plugin = SqlParserPlugin::new();
        assert!(plugin.subscribed_methods().contains(db_method::ALL));
    }

    #[test]
    fn plugin_code_is_sql_parser() {
        assert_eq!(SQL_PARSER_PLUGIN_CODE, "sqlParser");
    }
}
