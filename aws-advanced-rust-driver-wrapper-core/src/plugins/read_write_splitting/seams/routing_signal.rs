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

/// Decides the [`TargetRole`] for a call. Signals are pure decisions: they do not
/// perform the switch, they only report the desired role.
pub trait RoutingSignal: Send + Sync {
    /// The target role for the given method and SQL analysis.
    ///
    /// Stage 1 is a stub; Stage 3 implements the real logic.
    fn resolve(&self) -> TargetRole;
}

/// SQL-driven routing: reads the parsed `SqlContext` (routing hint, statement types,
/// `FOR UPDATE`) to decide the role. Requires the `sqlParser` plugin ordered ahead of
/// the read/write splitting plugin.
#[derive(Debug, Default)]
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
        // Stage 3 implements SQL-context-driven routing.
        TargetRole::NoDecision
    }
}

/// `setReadOnly`-driven routing. A no-op stub today: no `setReadOnly` method is routed
/// through the Rust pipeline yet, so it never produces a decision.
#[derive(Debug, Default)]
pub struct ReadOnlyFlagSignal;

impl RoutingSignal for ReadOnlyFlagSignal {
    fn resolve(&self) -> TargetRole {
        TargetRole::NoDecision
    }
}

/// Tries each inner signal in order, returning the first non-[`TargetRole::NoDecision`]
/// result. Used by the `auto` variant to combine SQL routing with `setReadOnly`.
pub struct CompositeSignal {
    signals: Vec<Box<dyn RoutingSignal>>,
}

impl CompositeSignal {
    pub fn new(signals: Vec<Box<dyn RoutingSignal>>) -> Self {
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
