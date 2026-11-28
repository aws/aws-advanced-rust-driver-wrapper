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

//! Read/write splitting plugins — route reads to readers and writes to the writer.
//!
//! This module ports the AWS Advanced JDBC Wrapper's read/write splitting family.
//! It is built around one shared orchestration engine
//! ([`RwSplitEngine`](engine::RwSplitEngine)) that delegates every decision that
//! varies between plugin variants to a bundle of injected helpers
//! ([`RwSplitHelpers`](helpers::RwSplitHelpers)). The variants differ only in which
//! helper implementations they inject:
//!
//! - `autoReadWriteSplitting` ([`AutoReadWriteSplittingPlugin`]) — SQL-routed,
//!   topology-aware splitting with a sticky reader. The first variant implemented.
//! - `simpleReadWriteSplitting` (future) — endpoint-based splitting without topology.
//! - GDB variants (future) — Global Database region rules and Global Write Forwarding.
//!
//! Because the Rust plugin chain is enum-dispatched, only the leaf plugin becomes a
//! [`ConnectionPlugin`](crate::plugins::connection_plugin::ConnectionPlugin) variant;
//! the helper seams are an implementation detail of the engine, invisible to the chain.
//!
//! # Deferred (documented here so the gaps are explicit)
//!
//! Behavior arrives in later stages; search for `TODO(Stage N)` in this module for the
//! exact call sites. The staged plan is:
//!
//! - **Stage 3** — SQL routing decision (`SqlRoutingSignal::resolve`), log-only.
//! - **Stage 4** — reader/writer resolution (`ReaderResolver::switch_to_reader`,
//!   `WriterResolver::resolve_writer`).
//! - **Stage 5** — live connection switch (engine `perform_switch`, `SwitchGate`,
//!   `TopologyRefresher::refresh`).
//! - **Stage 6** — sticky-cache lifecycle (`notify_connection_changed`,
//!   `ConnectionUpdatePolicy`, `ReaderResolver::close_stale_reader_if_necessary`).
//! - **Stage 7** — initial-connection role verification
//!   (`InitialConnectionHandler::on_connect`).
//!
//! Longer-term deferrals (no stage assigned yet):
//!
//! - **`setReadOnly`-driven routing.** [`ClientWrapper::set_read_only`](crate::client_wrapper::ClientWrapper::set_read_only)
//!   is a no-op stub today and no `setReadOnly` method is routed through the pipeline,
//!   so [`ReadOnlyFlagSignal`](seams::routing_signal::ReadOnlyFlagSignal) is a no-op and
//!   routing is SQL-driven only.
//! - **`assumeWriteTransaction`.** Needs session-state read-only/autocommit tracking,
//!   which is only partially wired.
//! - **Query-level load balancing** (per-query reader rotation).
//! - **Simple and GDB variants** — each is a new helper bundle plus a thin assembling
//!   plugin; the engine does not change.

use crate::properties::WrapperProperty;

pub mod auto_rw_plugin;
// The engine internals are scaffolding for the later stages (routing, switching,
// caching), which use what is not used yet. Each `expect` turns into a warning once its
// module has no dead code left, which is the cue to remove it.
#[expect(
    dead_code,
    reason = "read/write splitting scaffolding used by later stages"
)]
pub(crate) mod context;
// Its tests use all of it, so only the non-test build has dead code here.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "read/write splitting scaffolding used by later stages"
    )
)]
pub(crate) mod engine;
#[expect(
    dead_code,
    reason = "read/write splitting scaffolding used by later stages"
)]
pub(crate) mod helpers;
#[expect(
    dead_code,
    unused_imports,
    reason = "read/write splitting scaffolding used by later stages"
)]
pub(crate) mod seams;

pub use auto_rw_plugin::AutoReadWriteSplittingPlugin;

// ─── Properties ──────────────────────────────────────────────────────────────

/// The host-selection strategy used to pick a reader when routing a read.
///
/// Distinct from `initialConnectionHostSelectorStrategy`
/// ([`INITIAL_CONNECTION_HOST_SELECTOR_STRATEGY`](crate::plugins::initial_connection_plugin::INITIAL_CONNECTION_HOST_SELECTOR_STRATEGY)):
/// that one picks the host for the one-time initial connection, while this one picks a
/// reader on every read-routing switch. They are separate knobs on purpose.
pub const READER_HOST_SELECTOR_STRATEGY: WrapperProperty = WrapperProperty::new(
    "readerHostSelectorStrategy",
    Some(crate::host_selector::STRATEGY_RANDOM),
    "The strategy used to select a reader host when routing a read-only query.",
);

/// Whether to verify the role of the initial connection by querying the database.
///
/// The read/write splitting plugin owns this verification itself rather than relying
/// on the initial-connection plugin. Defaults to `true`, matching the JDBC reference.
pub const VERIFY_INITIAL_CONNECTION_ROLE: WrapperProperty = WrapperProperty::with_choices(
    "verifyInitialConnectionRole",
    Some("true"),
    "Whether to verify the role of the initial connection by querying the database.",
    &["true", "false"],
);
