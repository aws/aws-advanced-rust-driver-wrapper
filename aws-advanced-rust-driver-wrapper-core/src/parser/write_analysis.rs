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

//! Which `$N` parameter is written to which column, read from the SQL AST.
//!
//! The walk records a `$N` ordinal -> `"table.column"` mapping only where a bare
//! placeholder is the whole value written to a column. Every shape it cannot
//! prove is recorded as an [`AnalysisLimitation`] instead of guessed at, so a
//! consumer can tell "writes nothing" apart from "could not tell".
//!
//! ## Names
//! Identifiers follow PostgreSQL folding: unquoted names are lower-cased
//! (ASCII only, as the server does), quoted names keep their case. A table is
//! keyed by its last name part, so `app.users` and `users` both key as `users`.
//!
//! ## Comparisons
//! A `$N` compared against a column (`WHERE ssn = $1`, `ssn IN ($1, $2)`,
//! `ssn BETWEEN $1 AND $2`, `ssn LIKE $1`, `ssn = ANY($1)`) is recorded with the
//! column it is compared to. A qualified column is resolved through the table
//! names and aliases in scope; an unqualified one only when exactly one table
//! is in scope. Comparisons that cannot be attributed are skipped.

use crate::driver_dialect::DatabaseFamily;
use crate::parser::sql_analysis::{identifier_words, parse_statements};
use crate::parser::sql_context::AnalysisLimitation;
use sqlparser::ast::{
    Assignment, AssignmentTarget, BinaryOperator, CopySource, Delete, Expr, FromTable, Ident,
    InTarget, Insert, JoinConstraint, JoinOperator, Merge, MergeAction, MergeInsertKind,
    MergeUpdateKind, ObjectName, OnConflictAction, OnInsert, Query, Select, SelectItem, SetExpr,
    Statement, TableFactor, TableObject, TableWithJoins, Update, UpdateTableFromKind, Value,
    Values,
};
use std::collections::HashMap;

/// What a set of statements writes, and what could not be established.
#[non_exhaustive]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WriteAnalysis {
    /// 1-based `$N` ordinal → `"table.column"` it is written to. Only bare
    /// placeholders written to an established column appear.
    pub param_mapping: HashMap<u32, String>,
    /// Tables written to, in statement order without duplicates.
    pub tables: Vec<String>,
    /// What the walk could not establish, without duplicates.
    pub limitations: Vec<AnalysisLimitation>,
    /// The SQL to send with annotations removed, or `None` to send the
    /// original text. The AST-only entry points leave it `None`.
    pub clean_sql: Option<String>,
    /// Alias to table name for each write target that had an alias, so an
    /// annotation written against an alias (`/*@encrypt:u.ssn*/` on
    /// `UPDATE users u`) can be resolved to the real table.
    pub aliases: HashMap<String, String>,
}

/// Parse `sql` and analyze its writes.
///
/// Text that does not parse yields a single
/// [`AnalysisLimitation::UnreadableStatement`] and nothing else.
pub fn analyze_write_sql(sql: &str, family: DatabaseFamily) -> WriteAnalysis {
    match parse_statements(sql, family) {
        Some(statements) => analyze_write_ast(&statements),
        None => WriteAnalysis {
            limitations: vec![AnalysisLimitation::UnreadableStatement],
            ..Default::default()
        },
    }
}

/// Analyze the writes of already-parsed statements, combined into one result.
pub fn analyze_write_ast(statements: &[Statement]) -> WriteAnalysis {
    let mut walker = Walker::default();
    for statement in statements {
        walker.statement(statement);
    }
    walker.finish()
}

/// Analyze the writes of a single parsed statement.
pub fn analyze_write_statement(statement: &Statement) -> WriteAnalysis {
    analyze_write_ast(std::slice::from_ref(statement))
}

/// A table visible to column references, with its alias when it has one.
/// `table` is `None` for derived tables and table functions.
struct Relation {
    table: Option<String>,
    alias: Option<String>,
}

/// The tables a predicate's column references can resolve to.
#[derive(Default)]
struct Scope<'p> {
    relations: Vec<Relation>,
    parent: Option<&'p Scope<'p>>,
}

impl<'p> Scope<'p> {
    fn new(parent: Option<&'p Scope<'p>>) -> Self {
        Self {
            relations: Vec::new(),
            parent,
        }
    }

    fn with_target(table: &str, alias: Option<String>) -> Self {
        let mut scope = Self::default();
        scope.relations.push(Relation {
            table: Some(table.to_string()),
            alias,
        });
        scope
    }

    fn push_from(&mut self, from: &TableWithJoins) {
        self.push_factor(&from.relation);
        for join in &from.joins {
            self.push_factor(&join.relation);
        }
    }

    fn push_factor(&mut self, factor: &TableFactor) {
        let relation = match factor {
            TableFactor::Table { name, alias, .. } => Relation {
                table: object_last(name),
                alias: alias.as_ref().map(|a| ident_key(&a.name)),
            },
            TableFactor::Derived { alias, .. } => Relation {
                table: None,
                alias: alias.as_ref().map(|a| ident_key(&a.name)),
            },
            TableFactor::NestedJoin {
                table_with_joins, ..
            } => {
                self.push_from(table_with_joins);
                return;
            }
            _ => Relation {
                table: None,
                alias: None,
            },
        };
        self.relations.push(relation);
    }

    /// The table a column reference with this qualifier belongs to.
    fn resolve(&self, qualifier: Option<&str>) -> Option<&str> {
        let Some(qualifier) = qualifier else {
            return match self.relations.as_slice() {
                [only] => only.table.as_deref(),
                _ => None,
            };
        };
        let found = self.relations.iter().find(|r| {
            r.alias.as_deref() == Some(qualifier) || r.table.as_deref() == Some(qualifier)
        });
        match found {
            Some(relation) => relation.table.as_deref(),
            None => self.parent.and_then(|p| p.resolve(Some(qualifier))),
        }
    }
}

#[derive(Default)]
struct Walker {
    writes: Vec<(u32, String)>,
    tables: Vec<String>,
    limitations: Vec<AnalysisLimitation>,
    aliases: HashMap<String, String>,
}

impl Walker {
    fn finish(self) -> WriteAnalysis {
        // Group by ordinal in first-seen order so the result is deterministic.
        let mut order = Vec::new();
        let mut by_ordinal: HashMap<u32, Vec<String>> = HashMap::new();
        for (ordinal, column) in self.writes {
            let columns = by_ordinal.entry(ordinal).or_insert_with(|| {
                order.push(ordinal);
                Vec::new()
            });
            if !columns.contains(&column) {
                columns.push(column);
            }
        }

        let mut limitations = self.limitations;
        let mut param_mapping = HashMap::new();
        for ordinal in order {
            let mut columns = by_ordinal.remove(&ordinal).unwrap_or_default();
            if columns.len() == 1 {
                param_mapping.insert(ordinal, columns.remove(0));
            } else {
                // One bound value cannot be both encrypted and plaintext.
                push_unique(
                    &mut limitations,
                    AnalysisLimitation::ParameterWrittenToSeveralColumns { ordinal, columns },
                );
            }
        }

        WriteAnalysis {
            param_mapping,
            tables: self.tables,
            limitations,
            clean_sql: None,
            aliases: self.aliases,
        }
    }

    fn limit(&mut self, limitation: AnalysisLimitation) {
        push_unique(&mut self.limitations, limitation);
    }

    fn columns_not_established(&mut self, table: Option<&str>) {
        self.limit(AnalysisLimitation::WriteColumnsNotEstablished {
            table: table.map(str::to_string),
        });
    }

    fn written_table(&mut self, table: &str) {
        if !self.tables.iter().any(|t| t == table) {
            self.tables.push(table.to_string());
        }
    }

    /// Records a write target's alias so an annotation written against the
    /// alias can be resolved to the real table. A later write target that
    /// reuses an alias for a different table drops the mapping, so an ambiguous
    /// alias resolves to nothing rather than the wrong table.
    fn written_alias(&mut self, table: &str, alias: Option<&str>) {
        let Some(alias) = alias else { return };
        match self.aliases.get(alias) {
            Some(existing) if existing != table => {
                self.aliases.remove(alias);
            }
            _ => {
                self.aliases.insert(alias.to_string(), table.to_string());
            }
        }
    }

    fn statement(&mut self, statement: &Statement) {
        match statement {
            Statement::Query(query) => self.query(query, None),
            Statement::Insert(insert) => self.insert(insert),
            Statement::Update(update) => self.update(update),
            Statement::Delete(delete) => self.delete(delete),
            Statement::Merge(merge) => self.merge(merge),
            Statement::Copy { source, to, .. } => self.copy(source, *to),
            // `EXPLAIN ANALYZE` executes the statement it explains.
            Statement::Explain {
                analyze, statement, ..
            } => {
                if *analyze {
                    self.statement(statement);
                }
            }
            other if binds_no_column_value(other) => {}
            // CALL, EXECUTE, PREPARE, DECLARE and every other kind not modelled
            // here can carry a column value the walk cannot see.
            _ => self.limit(AnalysisLimitation::UnreadableStatement),
        }
    }

    fn query(&mut self, query: &Query, parent: Option<&Scope<'_>>) {
        self.query_in(query, parent, false);
    }

    /// Walks a query; `in_set_operation` marks a query that is one side of a
    /// set operation, whose select-list items are all computed by the server.
    fn query_in(&mut self, query: &Query, parent: Option<&Scope<'_>>, in_set_operation: bool) {
        if let Some(with) = &query.with {
            for cte in &with.cte_tables {
                self.query(&cte.query, parent);
            }
        }
        self.set_expr(&query.body, parent, in_set_operation);
    }

    fn set_expr(&mut self, body: &SetExpr, parent: Option<&Scope<'_>>, in_set_operation: bool) {
        match body {
            SetExpr::Select(select) => self.select(select, parent, in_set_operation),
            SetExpr::Query(query) => self.query_in(query, parent, in_set_operation),
            SetExpr::SetOperation { left, right, .. } => {
                self.set_expr(left, parent, true);
                self.set_expr(right, parent, true);
            }
            SetExpr::Insert(statement)
            | SetExpr::Update(statement)
            | SetExpr::Delete(statement)
            | SetExpr::Merge(statement) => self.statement(statement),
            SetExpr::Values(_) | SetExpr::Table(_) => {}
        }
    }

    fn select(&mut self, select: &Select, parent: Option<&Scope<'_>>, in_set_operation: bool) {
        let mut scope = Scope::new(parent);
        for from in &select.from {
            scope.push_from(from);
        }
        self.projection(select, &scope, in_set_operation);
        for from in &select.from {
            self.walk_from_item(from, &scope);
        }
        if let Some(selection) = &select.selection {
            self.compare(selection, &scope);
        }
        if let Some(having) = &select.having {
            self.compare(having, &scope);
        }
    }

    /// Record the columns a select list may read through a computed item. A
    /// bare column reference is returned as the column itself, except as part
    /// of a set operation, where the server builds a new result column.
    fn projection(&mut self, select: &Select, scope: &Scope<'_>, in_set_operation: bool) {
        let tables: Vec<&str> = scope
            .relations
            .iter()
            .filter_map(|r| r.table.as_deref())
            .collect();
        if tables.is_empty() {
            return;
        }
        for item in &select.projection {
            let expr = match item {
                SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => expr,
                _ => continue,
            };
            let computed = match column_ref(expr) {
                Some(_) => in_set_operation,
                None => !reads_no_column_value(expr),
            };
            if !computed {
                continue;
            }
            // The rendered expression is re-tokenized so every identifier in
            // it is found without walking each expression kind.
            let Some(words) = identifier_words(&expr.to_string()) else {
                continue;
            };
            for word in words {
                for table in &tables {
                    self.limit(AnalysisLimitation::ColumnReadThroughExpression {
                        column: format!("{table}.{word}"),
                    });
                }
            }
        }
    }

    /// Walk derived tables and join conditions of a `FROM` item.
    fn walk_from_item(&mut self, from: &TableWithJoins, scope: &Scope<'_>) {
        self.walk_from_factor(&from.relation, scope);
        for join in &from.joins {
            self.walk_from_factor(&join.relation, scope);
            if let Some(condition) = join_condition(&join.join_operator) {
                self.compare(condition, scope);
            }
        }
    }

    fn walk_from_factor(&mut self, factor: &TableFactor, scope: &Scope<'_>) {
        match factor {
            TableFactor::Derived { subquery, .. } => self.query(subquery, Some(scope)),
            TableFactor::NestedJoin {
                table_with_joins, ..
            } => self.walk_from_item(table_with_joins, scope),
            _ => {}
        }
    }

    fn insert(&mut self, insert: &Insert) {
        let TableObject::TableName(name) = &insert.table else {
            self.columns_not_established(None);
            return;
        };
        let Some(table) = object_last(name) else {
            self.columns_not_established(None);
            return;
        };
        self.written_table(&table);
        let alias = insert.table_alias.as_ref().map(|a| ident_key(&a.alias));
        self.written_alias(&table, alias.as_deref());
        let scope = Scope::with_target(&table, alias.clone());

        let columns: Option<Vec<String>> = insert.columns.iter().map(object_last).collect();
        match (insert.source.as_deref(), columns) {
            (Some(source), Some(columns)) if !columns.is_empty() && source.with.is_none() => {
                if let SetExpr::Values(values) = &*source.body {
                    self.insert_rows(&table, &columns, values, &scope);
                } else {
                    self.columns_not_established(Some(&table));
                    self.query(source, None);
                }
            }
            (Some(source), _) => {
                self.columns_not_established(Some(&table));
                self.query(source, None);
            }
            // `INSERT ... SET col = value` names its columns directly.
            (None, _) if !insert.assignments.is_empty() => {
                self.assignments(&table, alias.as_deref(), &insert.assignments, &scope);
            }
            // `DEFAULT VALUES` and similar.
            (None, _) => self.columns_not_established(Some(&table)),
        }

        match &insert.on {
            Some(OnInsert::OnConflict(conflict)) => {
                if let OnConflictAction::DoUpdate(update) = &conflict.action {
                    self.assignments(&table, alias.as_deref(), &update.assignments, &scope);
                    if let Some(selection) = &update.selection {
                        self.compare(selection, &scope);
                    }
                }
            }
            Some(OnInsert::DuplicateKeyUpdate(assignments)) => {
                self.assignments(&table, alias.as_deref(), assignments, &scope);
            }
            _ => {}
        }
    }

    /// Pair every `VALUES` row positionally with the column list.
    fn insert_rows(&mut self, table: &str, columns: &[String], values: &Values, scope: &Scope<'_>) {
        if values
            .rows
            .iter()
            .any(|row| row.content.len() != columns.len())
        {
            self.columns_not_established(Some(table));
            return;
        }
        for row in &values.rows {
            for (column, value) in columns.iter().zip(&row.content) {
                self.write(table, column, value, scope);
            }
        }
    }

    fn assignments(
        &mut self,
        table: &str,
        alias: Option<&str>,
        assignments: &[Assignment],
        scope: &Scope<'_>,
    ) {
        for assignment in assignments {
            match &assignment.target {
                AssignmentTarget::ColumnName(name) => match assignment_column(name, table, alias) {
                    Some(column) => self.write(table, &column, &assignment.value, scope),
                    None => self.columns_not_established(Some(table)),
                },
                AssignmentTarget::Tuple(_) => {
                    self.columns_not_established(Some(table));
                    self.compare(&assignment.value, scope);
                }
            }
        }
    }

    fn write(&mut self, table: &str, column: &str, value: &Expr, scope: &Scope<'_>) {
        let key = format!("{table}.{column}");
        if let Some(ordinal) = placeholder_ordinal(value) {
            self.writes.push((ordinal, key));
        } else if !is_null(value) {
            // NULL needs no encryption; anything else stores a value that is
            // not what was bound.
            self.compare(value, scope);
            self.limit(AnalysisLimitation::NonParameterValueWritten { column: key });
        }
    }

    fn update(&mut self, update: &Update) {
        let TableFactor::Table { name, alias, .. } = &update.table.relation else {
            self.columns_not_established(None);
            return;
        };
        let Some(table) = object_last(name) else {
            self.columns_not_established(None);
            return;
        };
        self.written_table(&table);
        let alias = alias.as_ref().map(|a| ident_key(&a.name));
        self.written_alias(&table, alias.as_deref());

        let mut scope = Scope::with_target(&table, alias.clone());
        for join in &update.table.joins {
            scope.push_factor(&join.relation);
        }
        let from = match &update.from {
            Some(UpdateTableFromKind::BeforeSet(from) | UpdateTableFromKind::AfterSet(from)) => {
                from.as_slice()
            }
            None => &[],
        };
        for item in from {
            scope.push_from(item);
        }

        if update.table.joins.is_empty() {
            // A SET target is always a column of the updated table, even with
            // other tables joined in through FROM.
            self.assignments(&table, alias.as_deref(), &update.assignments, &scope);
        } else {
            // A joined target list can assign to several tables.
            self.columns_not_established(Some(&table));
        }

        for item in from {
            self.walk_from_item(item, &scope);
        }
        if let Some(selection) = &update.selection {
            self.compare(selection, &scope);
        }
    }

    fn delete(&mut self, delete: &Delete) {
        let (FromTable::WithFromKeyword(from) | FromTable::WithoutKeyword(from)) = &delete.from;
        let mut scope = Scope::default();
        for item in from.iter().chain(delete.using.iter().flatten()) {
            scope.push_from(item);
        }

        if delete.tables.is_empty() {
            if let Some(first) = from.first()
                && let TableFactor::Table { name, .. } = &first.relation
                && let Some(table) = object_last(name)
            {
                self.written_table(&table);
            }
        } else {
            for table in delete.tables.iter().filter_map(object_last) {
                self.written_table(&table);
            }
        }

        for item in from.iter().chain(delete.using.iter().flatten()) {
            self.walk_from_item(item, &scope);
        }
        if let Some(selection) = &delete.selection {
            self.compare(selection, &scope);
        }
    }

    fn merge(&mut self, merge: &Merge) {
        let TableFactor::Table { name, alias, .. } = &merge.table else {
            self.columns_not_established(None);
            return;
        };
        let Some(table) = object_last(name) else {
            self.columns_not_established(None);
            return;
        };
        self.written_table(&table);
        let alias = alias.as_ref().map(|a| ident_key(&a.name));
        self.written_alias(&table, alias.as_deref());

        let mut scope = Scope::with_target(&table, alias.clone());
        scope.push_factor(&merge.source);
        self.walk_from_factor(&merge.source, &scope);
        self.compare(&merge.on, &scope);

        for clause in &merge.clauses {
            if let Some(predicate) = &clause.predicate {
                self.compare(predicate, &scope);
            }
            match &clause.action {
                MergeAction::Update(update) => {
                    match &update.kind {
                        MergeUpdateKind::Set(assignments) => {
                            self.assignments(&table, alias.as_deref(), assignments, &scope);
                        }
                        // `UPDATE SET *` writes every source column without naming any.
                        MergeUpdateKind::Wildcard => self.columns_not_established(Some(&table)),
                    }
                    for predicate in [&update.update_predicate, &update.delete_predicate]
                        .into_iter()
                        .flatten()
                    {
                        self.compare(predicate, &scope);
                    }
                }
                MergeAction::Insert(insert) => {
                    let columns: Option<Vec<String>> =
                        insert.columns.iter().map(object_last).collect();
                    match (&insert.kind, columns) {
                        (MergeInsertKind::Values(values), Some(columns)) if !columns.is_empty() => {
                            self.insert_rows(&table, &columns, values, &scope);
                        }
                        _ => self.columns_not_established(Some(&table)),
                    }
                }
                MergeAction::Delete { .. } | MergeAction::DoNothing { .. } => {}
            }
        }
    }

    fn copy(&mut self, source: &CopySource, to: bool) {
        match source {
            CopySource::Query(query) => self.query(query, None),
            CopySource::Table {
                table_name,
                columns,
            } if !to => {
                let Some(table) = object_last(table_name) else {
                    self.columns_not_established(None);
                    return;
                };
                self.written_table(&table);
                // Rows arrive as a stream rather than as bound parameters.
                if columns.is_empty() {
                    self.columns_not_established(Some(&table));
                }
                for column in columns {
                    self.limit(AnalysisLimitation::NonParameterValueWritten {
                        column: format!("{table}.{}", ident_key(column)),
                    });
                }
            }
            CopySource::Table { .. } => {}
        }
    }

    /// Record every `$N` compared against a column inside a predicate.
    fn compare(&mut self, expr: &Expr, scope: &Scope<'_>) {
        match expr {
            Expr::BinaryOp { left, op, right } if is_comparison(op) => {
                self.comparison(left, right, scope);
            }
            Expr::BinaryOp { left, right, .. } => {
                self.compare(left, scope);
                self.compare(right, scope);
            }
            Expr::IsDistinctFrom(left, right)
            | Expr::IsNotDistinctFrom(left, right)
            | Expr::AnyOp { left, right, .. }
            | Expr::AllOp { left, right, .. } => self.comparison(left, right, scope),
            Expr::In { expr, target, .. } => match target {
                InTarget::List(list) => {
                    for item in list {
                        self.comparison(expr, item, scope);
                    }
                }
                InTarget::Subquery(subquery) => {
                    self.compare(expr, scope);
                    self.query(subquery, Some(scope));
                }
                InTarget::Unnest(_) | InTarget::Table { .. } => {}
            },
            Expr::Between {
                expr, low, high, ..
            } => {
                self.comparison(expr, low, scope);
                self.comparison(expr, high, scope);
            }
            Expr::Like { expr, pattern, .. }
            | Expr::ILike { expr, pattern, .. }
            | Expr::SimilarTo { expr, pattern, .. } => self.comparison(expr, pattern, scope),
            Expr::Nested(inner) | Expr::UnaryOp { expr: inner, .. } => self.compare(inner, scope),
            Expr::Exists { subquery, .. } | Expr::Subquery(subquery) => {
                self.query(subquery, Some(scope));
            }
            _ => {}
        }
    }

    fn comparison(&mut self, a: &Expr, b: &Expr, scope: &Scope<'_>) {
        let pair = match (column_ref(a), compared_ordinal(b)) {
            (Some(column), Some(ordinal)) => Some((column, ordinal)),
            _ => column_ref(b).zip(compared_ordinal(a)),
        };
        match pair {
            Some(((qualifier, column), ordinal)) => {
                if let Some(table) = scope.resolve(qualifier.as_deref()) {
                    let column = format!("{table}.{column}");
                    self.limit(AnalysisLimitation::ParameterComparedToColumn { ordinal, column });
                }
            }
            None => {
                self.compare(a, scope);
                self.compare(b, scope);
            }
        }
    }
}

fn push_unique(limitations: &mut Vec<AnalysisLimitation>, limitation: AnalysisLimitation) {
    if !limitations.contains(&limitation) {
        limitations.push(limitation);
    }
}

/// PostgreSQL identifier folding: unquoted names lower-case, quoted names keep
/// their case.
fn ident_key(ident: &Ident) -> String {
    match ident.quote_style {
        Some(_) => ident.value.clone(),
        None => ident.value.to_ascii_lowercase(),
    }
}

/// The last part of a possibly qualified name.
fn object_last(name: &ObjectName) -> Option<String> {
    name.0.last()?.as_ident().map(ident_key)
}

/// The column an assignment target names, or `None` when it is qualified with
/// something other than the target table or its alias.
fn assignment_column(name: &ObjectName, table: &str, alias: Option<&str>) -> Option<String> {
    let parts: Option<Vec<String>> = name
        .0
        .iter()
        .map(|part| part.as_ident().map(ident_key))
        .collect();
    match parts?.as_slice() {
        [column] => Some(column.clone()),
        [.., qualifier, column] if qualifier == table || Some(qualifier.as_str()) == alias => {
            Some(column.clone())
        }
        _ => None,
    }
}

/// The ordinal of a bare `$N` placeholder.
fn placeholder_ordinal(expr: &Expr) -> Option<u32> {
    let Expr::Value(value) = expr else {
        return None;
    };
    let Value::Placeholder(text) = &value.value else {
        return None;
    };
    text.strip_prefix('$')?
        .parse::<u32>()
        .ok()
        .filter(|ordinal| *ordinal > 0)
}

/// The ordinal of a placeholder on the parameter side of a comparison, looking
/// through parentheses and casts, which do not change what is compared.
fn compared_ordinal(expr: &Expr) -> Option<u32> {
    match expr {
        Expr::Nested(inner) | Expr::Cast { expr: inner, .. } => compared_ordinal(inner),
        other => placeholder_ordinal(other),
    }
}

/// A column reference as `(qualifier, column)`.
fn column_ref(expr: &Expr) -> Option<(Option<String>, String)> {
    match expr {
        Expr::Identifier(ident) => Some((None, ident_key(ident))),
        Expr::CompoundIdentifier(parts) => match parts.as_slice() {
            [.., qualifier, column] => Some((Some(ident_key(qualifier)), ident_key(column))),
            [column] => Some((None, ident_key(column))),
            [] => None,
        },
        Expr::Nested(inner) => column_ref(inner),
        _ => None,
    }
}

/// Whether a select-list item reads no column value, only whether one exists:
/// `count(..)`, `x IS NULL` and `x IS NOT NULL` give the same answer on
/// ciphertext as on plaintext.
fn reads_no_column_value(expr: &Expr) -> bool {
    match expr {
        Expr::IsNull(_) | Expr::IsNotNull(_) => true,
        Expr::Function(function) => object_last(&function.name).as_deref() == Some("count"),
        Expr::Nested(inner) => reads_no_column_value(inner),
        _ => false,
    }
}

fn is_null(expr: &Expr) -> bool {
    matches!(expr, Expr::Value(value) if matches!(value.value, Value::Null))
}

fn is_comparison(op: &BinaryOperator) -> bool {
    matches!(
        op,
        BinaryOperator::Eq
            | BinaryOperator::NotEq
            | BinaryOperator::Lt
            | BinaryOperator::Gt
            | BinaryOperator::LtEq
            | BinaryOperator::GtEq
            | BinaryOperator::Spaceship
    )
}

fn join_condition(operator: &JoinOperator) -> Option<&Expr> {
    let constraint = match operator {
        JoinOperator::Join(c)
        | JoinOperator::Inner(c)
        | JoinOperator::Left(c)
        | JoinOperator::LeftOuter(c)
        | JoinOperator::Right(c)
        | JoinOperator::RightOuter(c)
        | JoinOperator::FullOuter(c)
        | JoinOperator::CrossJoin(c)
        | JoinOperator::Semi(c)
        | JoinOperator::LeftSemi(c)
        | JoinOperator::RightSemi(c)
        | JoinOperator::Anti(c)
        | JoinOperator::LeftAnti(c)
        | JoinOperator::RightAnti(c)
        | JoinOperator::StraightJoin(c)
        | JoinOperator::AsOf { constraint: c, .. } => c,
        _ => return None,
    };
    match constraint {
        JoinConstraint::On(condition) => Some(condition),
        _ => None,
    }
}

/// Statement kinds that cannot store an application value in a table column:
/// transaction control, session settings, cursor and prepared-statement
/// cleanup, schema definition, access control, and introspection.
fn binds_no_column_value(statement: &Statement) -> bool {
    matches!(
        statement,
        Statement::StartTransaction { .. }
            | Statement::Commit { .. }
            | Statement::Rollback { .. }
            | Statement::Savepoint { .. }
            | Statement::ReleaseSavepoint { .. }
            | Statement::Set(_)
            | Statement::Use(_)
            | Statement::Discard { .. }
            | Statement::Pragma { .. }
            | Statement::Fetch { .. }
            | Statement::Close { .. }
            | Statement::Deallocate { .. }
            | Statement::CreateTable(_)
            | Statement::CreateIndex(_)
            | Statement::CreateView(_)
            | Statement::CreateSchema { .. }
            | Statement::CreateDatabase { .. }
            | Statement::CreateSequence { .. }
            | Statement::CreateType { .. }
            | Statement::CreateRole(_)
            | Statement::CreateExtension(_)
            | Statement::CreateFunction(_)
            | Statement::CreateProcedure { .. }
            | Statement::CreateTrigger(_)
            | Statement::CreateVirtualTable { .. }
            | Statement::CreatePolicy(_)
            | Statement::AlterTable(_)
            | Statement::AlterIndex { .. }
            | Statement::AlterView { .. }
            | Statement::AlterRole { .. }
            | Statement::AlterPolicy(_)
            | Statement::Drop { .. }
            | Statement::DropFunction(_)
            | Statement::DropProcedure { .. }
            | Statement::DropTrigger(_)
            | Statement::DropPolicy(_)
            | Statement::Truncate(_)
            | Statement::Comment { .. }
            | Statement::Grant(_)
            | Statement::Revoke(_)
            | Statement::Explain { .. }
            | Statement::ExplainTable { .. }
            | Statement::Analyze(_)
            | Statement::ShowTables { .. }
            | Statement::ShowColumns { .. }
            | Statement::ShowVariable { .. }
            | Statement::ShowVariables { .. }
            | Statement::ShowCreate { .. }
            | Statement::ShowDatabases { .. }
            | Statement::ShowSchemas { .. }
            | Statement::ShowFunctions { .. }
            | Statement::ShowViews { .. }
            | Statement::ShowCollation { .. }
            | Statement::ShowStatus { .. }
            | Statement::Lock(_)
            | Statement::LockTables { .. }
            | Statement::UnlockTables
            | Statement::Flush { .. }
            | Statement::Kill { .. }
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use AnalysisLimitation::{
        NonParameterValueWritten, ParameterComparedToColumn, ParameterWrittenToSeveralColumns,
        UnreadableStatement, WriteColumnsNotEstablished,
    };
    use rstest::rstest;

    fn pg(sql: &str) -> WriteAnalysis {
        analyze_write_sql(sql, DatabaseFamily::Postgres)
    }

    fn mapping(pairs: &[(u32, &str)]) -> HashMap<u32, String> {
        pairs.iter().map(|(n, c)| (*n, c.to_string())).collect()
    }

    fn not_established(table: &str) -> AnalysisLimitation {
        WriteColumnsNotEstablished {
            table: Some(table.to_string()),
        }
    }

    fn non_param(column: &str) -> AnalysisLimitation {
        NonParameterValueWritten {
            column: column.to_string(),
        }
    }

    fn compared(ordinal: u32, column: &str) -> AnalysisLimitation {
        ParameterComparedToColumn {
            ordinal,
            column: column.to_string(),
        }
    }

    #[rstest]
    #[case::plain_insert(
        "INSERT INTO users (id, ssn) VALUES ($1, $2)",
        &[(1, "users.id"), (2, "users.ssn")]
    )]
    #[case::ordinals_out_of_text_order(
        "INSERT INTO users (id, ssn) VALUES ($2, $1)",
        &[(2, "users.id"), (1, "users.ssn")]
    )]
    #[case::multi_row(
        "INSERT INTO users (ssn) VALUES ($1), ($2), ($3)",
        &[(1, "users.ssn"), (2, "users.ssn"), (3, "users.ssn")]
    )]
    #[case::upsert(
        "INSERT INTO users (id, ssn) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET ssn = $3",
        &[(1, "users.id"), (2, "users.ssn"), (3, "users.ssn")]
    )]
    #[case::upsert_do_nothing(
        "INSERT INTO users (ssn) VALUES ($1) ON CONFLICT DO NOTHING",
        &[(1, "users.ssn")]
    )]
    #[case::quoted_and_returning(
        "INSERT INTO \"users\" (\"ssn\", \"city\") VALUES ($1, $2) RETURNING \"id\"",
        &[(1, "users.ssn"), (2, "users.city")]
    )]
    #[case::unquoted_folds_to_lowercase(
        "INSERT INTO Users (SSN) VALUES ($1)",
        &[(1, "users.ssn")]
    )]
    #[case::schema_qualified(
        "INSERT INTO app.users (ssn) VALUES ($1)",
        &[(1, "users.ssn")]
    )]
    #[case::same_ordinal_same_column(
        "INSERT INTO users (ssn) VALUES ($1) ON CONFLICT DO UPDATE SET ssn = $1",
        &[(1, "users.ssn")]
    )]
    #[case::update_set(
        "UPDATE users SET ssn = $1",
        &[(1, "users.ssn")]
    )]
    #[case::update_qualified_target(
        "UPDATE users u SET u.ssn = $1",
        &[(1, "users.ssn")]
    )]
    #[case::update_from_still_pairs(
        "UPDATE users u SET ssn = $1, city = $2 FROM orders o WHERE o.id = u.id",
        &[(1, "users.ssn"), (2, "users.city")]
    )]
    #[case::cte_prefixed_insert(
        "WITH x AS (SELECT 1) INSERT INTO users (id, ssn) VALUES ($1, $2)",
        &[(1, "users.id"), (2, "users.ssn")]
    )]
    #[case::cte_prefixed_update(
        "WITH x AS (SELECT 1) UPDATE users SET ssn = $1",
        &[(1, "users.ssn")]
    )]
    #[case::insert_inside_cte(
        "WITH x AS (INSERT INTO users (ssn) VALUES ($1) RETURNING id) SELECT * FROM x",
        &[(1, "users.ssn")]
    )]
    #[case::update_inside_cte(
        "WITH x AS (UPDATE users SET ssn = $1 RETURNING id) SELECT * FROM x",
        &[(1, "users.ssn")]
    )]
    #[case::merge(
        "MERGE INTO users u USING staging s ON u.id = s.id \
         WHEN MATCHED THEN UPDATE SET ssn = $1 \
         WHEN NOT MATCHED THEN INSERT (id, ssn) VALUES ($2, $3)",
        &[(1, "users.ssn"), (2, "users.id"), (3, "users.ssn")]
    )]
    #[case::merge_do_nothing(
        "MERGE INTO users u USING staging s ON u.id = s.id \
         WHEN MATCHED THEN DO NOTHING \
         WHEN NOT MATCHED THEN INSERT (id, ssn) VALUES ($1, $2)",
        &[(1, "users.id"), (2, "users.ssn")]
    )]
    fn maps_bare_placeholders(#[case] sql: &str, #[case] expected: &[(u32, &str)]) {
        let analysis = pg(sql);
        assert_eq!(analysis.param_mapping, mapping(expected), "sql = {sql:?}");
        assert!(
            analysis.limitations.is_empty(),
            "sql = {sql:?}: {analysis:?}"
        );
        assert_eq!(analysis.tables, vec!["users".to_string()], "sql = {sql:?}");
    }

    #[rstest]
    #[case::function_call(
        "INSERT INTO users (created_at, ssn) VALUES (now(), $1)",
        "users.created_at"
    )]
    #[case::default_keyword("INSERT INTO users (id, ssn) VALUES (DEFAULT, $1)", "users.id")]
    #[case::literal("INSERT INTO users (id, ssn) VALUES (1, $1)", "users.id")]
    #[case::nextval("INSERT INTO users (id, ssn) VALUES (nextval('s'), $1)", "users.id")]
    #[case::update_expression_first(
        "UPDATE users SET updated_at = now(), ssn = $1",
        "users.updated_at"
    )]
    #[case::update_expression_last(
        "UPDATE users SET ssn = $1, updated_at = now()",
        "users.updated_at"
    )]
    fn non_parameter_value_does_not_shift_the_pairing(#[case] sql: &str, #[case] skipped: &str) {
        let analysis = pg(sql);
        assert_eq!(analysis.param_mapping, mapping(&[(1, "users.ssn")]));
        assert_eq!(
            analysis.limitations,
            vec![non_param(skipped)],
            "sql = {sql:?}"
        );
    }

    #[test]
    fn quoted_identifiers_keep_their_case() {
        let analysis = pg("INSERT INTO \"Users\" (\"SSN\") VALUES ($1)");
        assert_eq!(analysis.param_mapping, mapping(&[(1, "Users.SSN")]));
        assert_eq!(analysis.tables, vec!["Users".to_string()]);
    }

    #[test]
    fn wrapped_placeholder_is_not_a_mapping() {
        let analysis = pg("INSERT INTO users (id, ssn) VALUES ($1, upper($2))");
        assert_eq!(analysis.param_mapping, mapping(&[(1, "users.id")]));
        assert_eq!(analysis.limitations, vec![non_param("users.ssn")]);
    }

    #[test]
    fn null_needs_no_mapping_and_is_not_a_limitation() {
        let analysis = pg("INSERT INTO users (id, ssn) VALUES ($1, NULL)");
        assert_eq!(analysis.param_mapping, mapping(&[(1, "users.id")]));
        assert!(analysis.limitations.is_empty());
    }

    #[test]
    fn subquery_value_is_a_non_parameter_and_its_predicate_is_compared() {
        let analysis = pg("UPDATE users SET ssn = (SELECT s.ssn FROM staging s WHERE s.id = $1)");
        assert!(analysis.param_mapping.is_empty());
        assert_eq!(
            analysis.limitations,
            vec![compared(1, "staging.id"), non_param("users.ssn")]
        );
    }

    #[rstest]
    #[case::no_column_list("INSERT INTO users VALUES ($1, $2)")]
    #[case::insert_select("INSERT INTO users (ssn) SELECT ssn FROM staging")]
    #[case::default_values("INSERT INTO users DEFAULT VALUES")]
    #[case::column_count_mismatch("INSERT INTO users (id, ssn) VALUES ($1)")]
    #[case::tuple_assignment("UPDATE users SET (id, ssn) = ($1, $2)")]
    #[case::merge_insert_without_columns(
        "MERGE INTO users USING staging s ON users.id = s.id \
         WHEN NOT MATCHED THEN INSERT VALUES ($1, $2)"
    )]
    #[case::merge_update_wildcard(
        "MERGE INTO users USING staging s ON users.id = s.id \
         WHEN MATCHED THEN UPDATE SET *"
    )]
    #[case::copy_from_without_columns("COPY users FROM STDIN")]
    fn unestablished_columns_are_recorded_without_a_mapping(#[case] sql: &str) {
        let analysis = pg(sql);
        assert!(analysis.param_mapping.is_empty(), "sql = {sql:?}");
        assert!(
            analysis.limitations.contains(&not_established("users")),
            "sql = {sql:?}: {analysis:?}"
        );
        assert_eq!(analysis.tables, vec!["users".to_string()]);
    }

    #[test]
    fn multi_table_update_target_list_is_not_established() {
        let analysis = analyze_write_sql(
            "UPDATE users u JOIN orders o ON o.uid = u.id SET u.ssn = $1",
            DatabaseFamily::Mysql,
        );
        assert!(analysis.param_mapping.is_empty());
        assert!(analysis.limitations.contains(&not_established("users")));
    }

    #[test]
    fn update_predicate_is_separated_from_the_write() {
        let analysis = pg("UPDATE users SET ssn = $1 WHERE id = $2");
        assert_eq!(analysis.param_mapping, mapping(&[(1, "users.ssn")]));
        assert_eq!(analysis.limitations, vec![compared(2, "users.id")]);
    }

    #[rstest]
    #[case::equals("DELETE FROM users WHERE ssn = $1", vec![compared(1, "users.ssn")])]
    #[case::reversed("DELETE FROM users WHERE $1 = ssn", vec![compared(1, "users.ssn")])]
    #[case::qualified("DELETE FROM users WHERE users.ssn = $1", vec![compared(1, "users.ssn")])]
    #[case::in_list(
        "DELETE FROM users WHERE ssn IN ($1, $2)",
        vec![compared(1, "users.ssn"), compared(2, "users.ssn")]
    )]
    #[case::between(
        "DELETE FROM users WHERE ssn BETWEEN $1 AND $2",
        vec![compared(1, "users.ssn"), compared(2, "users.ssn")]
    )]
    #[case::like("DELETE FROM users WHERE ssn LIKE $1", vec![compared(1, "users.ssn")])]
    #[case::any("DELETE FROM users WHERE id = ANY($1)", vec![compared(1, "users.id")])]
    #[case::cast("DELETE FROM users WHERE ssn = $1::text", vec![compared(1, "users.ssn")])]
    #[case::and_or(
        "DELETE FROM users WHERE (ssn = $1 OR city = $2) AND NOT id = $3",
        vec![compared(1, "users.ssn"), compared(2, "users.city"), compared(3, "users.id")]
    )]
    #[case::wrapped_parameter_is_not_attributed("DELETE FROM users WHERE ssn = upper($1)", vec![])]
    #[case::no_predicate("DELETE FROM users", vec![])]
    fn delete_records_table_and_comparisons(
        #[case] sql: &str,
        #[case] expected: Vec<AnalysisLimitation>,
    ) {
        let analysis = pg(sql);
        assert!(analysis.param_mapping.is_empty());
        assert_eq!(analysis.tables, vec!["users".to_string()]);
        assert_eq!(analysis.limitations, expected, "sql = {sql:?}");
    }

    #[rstest]
    // A joined table's column is attributed to that table, not the target.
    #[case::joined_column(
        "UPDATE users u SET city = $1 FROM orders o WHERE o.ssn = $2",
        "orders.ssn"
    )]
    #[case::target_alias(
        "UPDATE users u SET city = $1 FROM orders o WHERE u.ssn = $2",
        "users.ssn"
    )]
    #[case::target_name(
        "UPDATE users SET city = $1 FROM orders WHERE users.ssn = $2",
        "users.ssn"
    )]
    fn joined_update_predicate_is_attributed_by_qualifier(#[case] sql: &str, #[case] column: &str) {
        let analysis = pg(sql);
        assert_eq!(analysis.param_mapping, mapping(&[(1, "users.city")]));
        assert_eq!(analysis.limitations, vec![compared(2, column)]);
    }

    #[test]
    fn unqualified_column_with_several_tables_in_scope_is_skipped() {
        let analysis = pg("UPDATE users SET city = $1 FROM orders WHERE ssn = $2");
        assert_eq!(analysis.param_mapping, mapping(&[(1, "users.city")]));
        assert!(analysis.limitations.is_empty());
    }

    #[rstest]
    #[case::select_where("SELECT ssn FROM users WHERE ssn = $1", vec![compared(1, "users.ssn")])]
    #[case::join_on(
        "SELECT * FROM users u JOIN orders o ON o.uid = u.id AND u.ssn = $1",
        vec![compared(1, "users.ssn")]
    )]
    #[case::subquery(
        "SELECT * FROM orders WHERE uid IN (SELECT id FROM users WHERE ssn = $1)",
        vec![compared(1, "users.ssn")]
    )]
    #[case::plain_select("SELECT 1", vec![])]
    fn reads_write_nothing_but_record_comparisons(
        #[case] sql: &str,
        #[case] expected: Vec<AnalysisLimitation>,
    ) {
        let analysis = pg(sql);
        assert!(analysis.param_mapping.is_empty());
        assert!(analysis.tables.is_empty());
        assert_eq!(analysis.limitations, expected, "sql = {sql:?}");
    }

    fn through_expression(column: &str) -> AnalysisLimitation {
        AnalysisLimitation::ColumnReadThroughExpression {
            column: column.to_string(),
        }
    }

    #[rstest]
    #[case::function("SELECT length(ssn) FROM users")]
    #[case::coalesce("SELECT COALESCE(ssn, 'none') FROM users")]
    #[case::case_expr("SELECT CASE WHEN ssn IS NULL THEN 'x' ELSE ssn END FROM users")]
    #[case::concat("SELECT ssn || '-x' FROM users")]
    #[case::aggregate("SELECT max(ssn) FROM users")]
    #[case::aliased("SELECT upper(ssn) AS s FROM users")]
    #[case::qualified("SELECT length(u.ssn) FROM users u")]
    #[case::union_bare("SELECT ssn FROM users UNION SELECT ssn FROM users")]
    #[case::intersect_bare("SELECT ssn FROM users INTERSECT SELECT ssn FROM users")]
    fn computed_select_item_records_the_column(#[case] sql: &str) {
        let analysis = pg(sql);
        assert!(
            analysis
                .limitations
                .contains(&through_expression("users.ssn")),
            "sql = {sql:?}, limitations = {:?}",
            analysis.limitations
        );
    }

    #[rstest]
    #[case::bare("SELECT ssn FROM users")]
    #[case::bare_qualified("SELECT u.ssn FROM users u")]
    #[case::aliased_bare("SELECT ssn AS s FROM users")]
    #[case::count("SELECT count(ssn) FROM users")]
    #[case::is_null("SELECT ssn IS NULL FROM users")]
    #[case::is_not_null("SELECT ssn IS NOT NULL FROM users")]
    #[case::other_column("SELECT length(name) FROM users")]
    fn select_item_returning_the_column_records_nothing_for_it(#[case] sql: &str) {
        let analysis = pg(sql);
        assert!(
            !analysis
                .limitations
                .contains(&through_expression("users.ssn")),
            "sql = {sql:?}, limitations = {:?}",
            analysis.limitations
        );
    }

    #[rstest]
    fn computed_item_over_a_join_records_each_table_in_scope() {
        let analysis = pg("SELECT length(ssn) FROM users JOIN orders ON orders.uid = users.id");
        assert!(
            analysis
                .limitations
                .contains(&through_expression("users.ssn"))
        );
        assert!(
            analysis
                .limitations
                .contains(&through_expression("orders.ssn"))
        );
    }

    #[rstest]
    #[case::delete_inside_cte(
        "WITH x AS (DELETE FROM users WHERE ssn = $1 RETURNING id) SELECT * FROM x"
    )]
    #[case::cte_prefixed_delete("WITH x AS (SELECT 1) DELETE FROM users WHERE ssn = $1")]
    fn delete_in_a_cte_records_table_and_comparison(#[case] sql: &str) {
        let analysis = pg(sql);
        assert!(analysis.param_mapping.is_empty());
        assert_eq!(analysis.tables, vec!["users".to_string()]);
        assert_eq!(analysis.limitations, vec![compared(1, "users.ssn")]);
    }

    #[test]
    fn merge_expression_write_is_not_substitutable() {
        let analysis = pg("MERGE INTO accounts USING txns ON accounts.id = txns.acct \
             WHEN MATCHED THEN UPDATE SET ssn = upper($1)");
        assert!(analysis.param_mapping.is_empty());
        assert!(analysis.limitations.contains(&non_param("accounts.ssn")));
    }

    #[test]
    fn merge_records_source_comparisons_and_non_parameter_writes() {
        let analysis = pg("MERGE INTO users u USING staging s ON u.id = $1 \
             WHEN MATCHED AND u.city = $2 THEN UPDATE SET ssn = s.ssn \
             WHEN MATCHED THEN DELETE");
        assert!(analysis.param_mapping.is_empty());
        assert_eq!(
            analysis.limitations,
            vec![
                compared(1, "users.id"),
                compared(2, "users.city"),
                non_param("users.ssn")
            ]
        );
    }

    #[test]
    fn ordinal_written_to_several_columns_is_not_mapped() {
        let analysis = pg("INSERT INTO users (ssn, city) VALUES ($1, $2), ($2, $1)");
        assert!(analysis.param_mapping.is_empty());
        assert_eq!(
            analysis.limitations,
            vec![
                ParameterWrittenToSeveralColumns {
                    ordinal: 1,
                    columns: vec!["users.ssn".to_string(), "users.city".to_string()],
                },
                ParameterWrittenToSeveralColumns {
                    ordinal: 2,
                    columns: vec!["users.city".to_string(), "users.ssn".to_string()],
                },
            ]
        );
    }

    #[rstest]
    #[case::call("CALL record_user($1)")]
    #[case::execute("EXECUTE insert_user ($1)")]
    #[case::prepare("PREPARE insert_user AS INSERT INTO users (ssn) VALUES ($1)")]
    #[case::declare("DECLARE c CURSOR FOR SELECT ssn FROM users")]
    #[case::garbage("!!! not sql")]
    #[case::malformed_literal("INSERT INTO users (ssn) VALUES ('111-22-3333' '444-55-6666')")]
    fn unmodelled_or_unparsable_is_unreadable(#[case] sql: &str) {
        let analysis = pg(sql);
        assert!(analysis.param_mapping.is_empty());
        assert!(analysis.tables.is_empty());
        assert_eq!(
            analysis.limitations,
            vec![UnreadableStatement],
            "sql = {sql:?}"
        );
    }

    #[test]
    fn copy_from_stdin_writes_without_parameters() {
        let analysis = pg("COPY users (ssn) FROM STDIN");
        assert_eq!(analysis.tables, vec!["users".to_string()]);
        assert_eq!(analysis.limitations, vec![non_param("users.ssn")]);
    }

    #[rstest]
    #[case::commit("COMMIT")]
    #[case::begin("BEGIN")]
    #[case::savepoint("SAVEPOINT s1")]
    #[case::set("SET search_path = 'public'")]
    #[case::create_table("CREATE TABLE t (a int)")]
    #[case::alter_table("ALTER TABLE users ADD COLUMN note text")]
    #[case::drop_table("DROP TABLE users")]
    #[case::truncate("TRUNCATE TABLE users")]
    #[case::grant("GRANT SELECT ON users TO reader")]
    #[case::copy_to_reads_not_writes("COPY users TO STDOUT")]
    #[case::empty("")]
    fn statements_binding_no_column_value_are_silent(#[case] sql: &str) {
        assert_eq!(pg(sql), WriteAnalysis::default(), "sql = {sql:?}");
    }

    #[test]
    fn tables_are_in_statement_order_without_duplicates() {
        let analysis = pg("INSERT INTO users (ssn) VALUES ($1); \
             UPDATE orders SET note = $2; DELETE FROM users WHERE id = $3");
        assert_eq!(
            analysis.tables,
            vec!["users".to_string(), "orders".to_string()]
        );
        assert_eq!(
            analysis.param_mapping,
            mapping(&[(1, "users.ssn"), (2, "orders.note")])
        );
    }

    #[test]
    fn ast_and_sql_entry_points_agree() {
        let sql =
            "INSERT INTO users (id, ssn) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET ssn = $3";
        let statements = parse_statements(sql, DatabaseFamily::Postgres).expect("parses");
        assert_eq!(analyze_write_ast(&statements), pg(sql));
        assert_eq!(analyze_write_statement(&statements[0]), pg(sql));
    }
}
