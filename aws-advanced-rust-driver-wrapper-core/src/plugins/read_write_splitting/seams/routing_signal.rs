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

/// The role a routing signal wants a call to run against.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TargetRole {
    /// Route to a reader.
    Reader,
    /// Route to the writer.
    Writer,
    /// Keep the current connection; the call is pinned (e.g. inside a transaction).
    Keep,
    /// This signal has no opinion; try the next signal (or default to the writer).
    NoDecision,
}

/// Internal contract every routing-signal variant implements. Not part of the public
/// API: the enum [`RoutingSignalSeam`] is the dispatch surface (mirrors the private
/// `Strategy` trait behind `HostSelector`). Signals are pure decisions: they do not
/// perform the switch, they only report the desired role.
pub(crate) trait RoutingSignal {
    /// The target role for the given method and SQL analysis.
    ///
    // TODO(Stage 3): widen this toward the JDBC `RoutingSignal.resolve` surface —
    // take the invoked method name and the per-call inputs from `PipelineContext`
    // (SQL text / shared `SqlContext`) and return a fallible result. Also add the
    // JDBC `extra_subscribed_methods` and `resolve_for_bound_statement` members
    // (the latter only matters once bound-statement rebinding is supported).
    fn resolve(&self) -> TargetRole;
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
    pub fn resolve(&self) -> TargetRole {
        match self {
            Self::Sql(s) => s.resolve(),
            Self::ReadOnlyFlag(s) => s.resolve(),
            Self::Composite(s) => s.resolve(),
        }
    }
}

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
    fn resolve(&self) -> TargetRole {
        // TODO(Stage 3): implement SQL-context-driven routing with the JDBC
        // precedence — explicit routing hint wins, then non-SELECT / FOR UPDATE =>
        // Writer, plain read => Reader, no parse result => Writer (safe fallback).
        // Also honor `assume_write_transaction` once session state is available.
        TargetRole::NoDecision
    }
}

/// `setReadOnly`-driven routing. A no-op stub today: no `setReadOnly` method is routed
/// through the Rust pipeline yet, so it never produces a decision.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReadOnlyFlagSignal;

impl RoutingSignal for ReadOnlyFlagSignal {
    fn resolve(&self) -> TargetRole {
        // TODO(deferred): implement once `setReadOnly` is routed through the pipeline
        // and `ClientWrapper::set_read_only` is wired per driver. Until then this
        // signal always abstains, making the `auto` composite effectively SQL-only.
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
    fn resolve(&self) -> TargetRole {
        for signal in &self.signals {
            let decision = signal.resolve();
            if decision != TargetRole::NoDecision {
                return decision;
            }
        }
        TargetRole::NoDecision
    }
}
