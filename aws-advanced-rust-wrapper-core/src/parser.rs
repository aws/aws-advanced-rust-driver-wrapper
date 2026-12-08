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

//! SQL parsing infrastructure.
//!
//! Utilities that answer "what kind of statement is this, and how should it be
//! handled?" — consumed by plugins (the SQL parser plugin, read/write routing,
//! encryption). Nothing here is a `ConnectionPlugin`; the plugin lives under
//! [`crate::plugins::sql_parser_plugin`].
//!
//! - [`statement_type`] — the [`StatementType`] classification enum.
//! - [`routing_hint`] — the [`RoutingHint`] parsed from SQL comments.
//! - [`sql_context`] — the [`SqlContext`] shared analysis result.
//! - [`sql_analysis`] — classification and lock/hint extraction over the SQL AST.
//! - [`annotation_parser`] — `/*@encrypt:table.column*/` placeholder annotations.
//! - [`write_analysis`] — `$N` parameter → written column, over the SQL AST.
//! - [`write_mapping`] — the AST walk and annotations combined per [`WriteMappingMode`].
//! - [`statement_split`] — splitting a multi-statement string on top-level `;`.

pub mod annotation_parser;
mod lexer;
pub mod routing_hint;
pub mod session_change;
pub mod sql_analysis;
pub mod sql_context;
pub mod statement_split;
pub mod statement_type;
pub mod write_analysis;
pub mod write_mapping;

pub use annotation_parser::{has_annotations, parse_annotations, strip_annotations};
pub use routing_hint::RoutingHint;
pub use sql_analysis::{
    analyze_parsed, analyze_sql, classify_statements, has_lock_clause, identifier_words,
    parse_routing_hint, parse_statements,
};
pub use sql_context::{AnalysisLimitation, SqlContext};
pub use statement_split::split_statements;
pub use statement_type::StatementType;
pub use write_analysis::{
    WriteAnalysis, analyze_write_ast, analyze_write_sql, analyze_write_statement,
};
pub use write_mapping::{
    WriteMappingMode, analyze_write, analyze_write_each, analyze_write_parsed, clean_sql,
};
