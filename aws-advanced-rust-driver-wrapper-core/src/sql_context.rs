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

//! Per-operation SQL analysis results shared between plugins.
//!
//! An upstream producer (the SQL parser plugin) analyzes the current SQL once and
//! records the results here; downstream plugins (read/write routing, encryption)
//! read them instead of re-parsing. This is the wrapper's analog of the JDBC
//! per-call attribute context, but strongly typed rather than an untyped map.
//!
//! One [`SqlContext`] belongs to a single pipeline call, owned by the
//! `PipelineContext`. It is read through a shared `&PipelineContext`, so the
//! field is wrapped in a `Mutex` to allow plugins to fill in individual values.

use crate::sql_classifier::StatementType;
use std::collections::HashMap;

/// Where a statement should be routed, parsed from a SQL comment hint.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoutingHint {
    /// Route to a reader.
    Reader,
    /// Route to the writer.
    Writer,
    /// Keep the current connection.
    Keep,
}

/// SQL analysis results for the current operation.
///
/// Every field is optional: a producer fills in what it computed, and a value is
/// absent until some plugin sets it. New fields are added as consumers need them
/// (e.g. encryption metadata for KMS); this type is marked `#[non_exhaustive]`
/// and constructed via [`SqlContext::default`] so adding fields is not a breaking
/// change.
#[non_exhaustive]
#[derive(Debug, Clone, Default)]
pub struct SqlContext {
    /// Per-statement classification from `classify_statements`.
    pub query_types: Option<Vec<StatementType>>,
    /// Whether the statement takes a row lock (`FOR UPDATE` / `FOR SHARE`).
    pub for_update: Option<bool>,
    /// Routing hint parsed from a SQL comment.
    pub routing_hint: Option<RoutingHint>,
    /// Affected table names.
    pub tables: Option<Vec<String>>,
    /// Parameter index to column name mapping.
    pub param_mapping: Option<HashMap<u32, String>>,
    /// SQL with wrapper annotations stripped.
    pub clean_sql: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_is_all_absent() {
        let ctx = SqlContext::default();
        assert!(ctx.query_types.is_none());
        assert!(ctx.for_update.is_none());
        assert!(ctx.routing_hint.is_none());
        assert!(ctx.tables.is_none());
        assert!(ctx.param_mapping.is_none());
        assert!(ctx.clean_sql.is_none());
    }

    #[test]
    fn fields_are_independently_settable() {
        let mut ctx = SqlContext::default();
        ctx.query_types = Some(vec![StatementType::Read]);
        ctx.for_update = Some(false);
        assert_eq!(ctx.query_types.as_deref(), Some(&[StatementType::Read][..]));
        assert_eq!(ctx.for_update, Some(false));
        // Unset fields remain absent.
        assert!(ctx.routing_hint.is_none());
    }
}
