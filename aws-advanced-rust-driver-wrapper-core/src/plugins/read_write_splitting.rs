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
//! - **Stage 6** — connection-reuse cache + sticky-cache lifecycle: role-keyed parking
//!   and reuse of reader/writer connections (the [`connection_cache`] module). A parked
//!   connection is re-validated against the live topology at reuse time (its host must
//!   still carry the slot's role), and `notify_connection_changed` conservatively drops
//!   the cache on a role-changing event.
//! - **Stage 7** — initial-connection role verification
//!   (`InitialConnectionHandler::on_connect`).
//!
//! Longer-term deferrals (no stage assigned yet):
//!
//! - **Routing on a read-only API call.** The driver wrappers expose no public call to
//!   mark a connection read-only, so routing is SQL-driven only. Applications declare
//!   read-only in SQL, which the SQL signal routes, and which `assumeWriteTransaction`
//!   honors.
//! - **Query-level load balancing** (per-query reader rotation).
//! - **Simple and GDB variants** — each is a new helper bundle plus a thin assembling
//!   plugin; the engine does not change.

use crate::properties::WrapperProperty;

pub mod auto_rw_plugin;
pub(crate) mod connection_cache;
// The engine internals are scaffolding for the later stages (routing, switching,
// caching), which use what is not used yet. Each `expect` turns into a warning once its
// module has no dead code left, which is the cue to remove it.
#[expect(
    dead_code,
    reason = "read/write splitting scaffolding used by later stages"
)]
pub(crate) mod context;
pub(crate) mod engine;
// Its tests use all of it, so only the non-test build has dead code here.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "read/write splitting scaffolding used by later stages"
    )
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

/// Whether a transaction that was not declared read-only is treated as read-write.
///
/// When enabled, a plain read inside an open transaction, or with autocommit off, is
/// routed to the writer, so the transaction never starts on a reader it cannot finish
/// on. A session declared read-only is exempt. Disabled by default: it gives up read
/// offloading for transactional reads.
pub const ASSUME_WRITE_TRANSACTION: WrapperProperty = WrapperProperty::with_choices(
    "assumeWriteTransaction",
    Some("false"),
    "Treat a transaction that was not declared read-only as read-write, routing its \
     reads to the writer.",
    &["true", "false"],
);

/// How long, in milliseconds, a cached (parked) reader connection is kept for reuse
/// before it is considered stale and dropped on the next flip.
///
/// `0` (the default) keeps a cached connection indefinitely — it is reused until a
/// topology change invalidates it — matching the JDBC default. A positive value bounds
/// how long a parked connection is held, which also bounds how long a pooled connection
/// stays checked out while parked.
pub const CACHED_READER_KEEP_ALIVE_TIMEOUT_MS: WrapperProperty = WrapperProperty::new(
    "cachedReaderKeepAliveTimeoutMs",
    Some("0"),
    "How long (ms) a cached reader connection is kept for reuse; 0 means indefinitely.",
);
