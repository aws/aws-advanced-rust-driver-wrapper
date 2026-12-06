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
//! The plugin is `autoReadWriteSplitting` ([`AutoReadWriteSplittingPlugin`]): SQL-routed,
//! topology-aware splitting with a sticky reader. It is built around an orchestration
//! engine ([`RwSplitEngine`](engine::RwSplitEngine)) that delegates its decisions to a
//! bundle of injected helpers ([`RwSplitHelpers`](helpers::RwSplitHelpers)).
//!
//! Because the Rust plugin chain is enum-dispatched, only the leaf plugin becomes a
//! [`ConnectionPlugin`](crate::plugins::connection_plugin::ConnectionPlugin) variant;
//! the helper seams are an implementation detail of the engine, invisible to the chain.
//!
//! # Behavior
//!
//! - **SQL routing** — the routing decision for a call (`SqlRoutingSignal::resolve`).
//!   Routing is SQL-driven only: the driver wrappers expose no call to mark a
//!   connection read-only, so applications declare read-only in SQL, which the SQL
//!   signal routes and `assumeWriteTransaction` honors.
//! - **Reader/writer resolution** — `ReaderResolverSeam::resolve_reader_host` and
//!   `WriterResolverSeam::resolve_writer_host`.
//! - **Connection switch** — engine `perform_switch`, `SwitchGate`,
//!   `TopologyRefresher::refresh`.
//! - **Connection reuse** — role-keyed parking and reuse of reader/writer connections
//!   (the [`connection_cache`] module). A parked connection is re-validated against the
//!   live topology at reuse time (its host must still carry the slot's role), and
//!   `notify_connection_changed` conservatively drops the cache on a role-changing
//!   event.
//! - **Initial-connection role verification** (`InitialConnectionHandler::on_connect`).

use crate::properties::WrapperProperty;

pub mod auto_rw_plugin;
pub(crate) mod connection_cache;
pub(crate) mod engine;
pub(crate) mod helpers;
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
/// on the initial-connection plugin. Defaults to `true`.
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
/// topology change invalidates it. A positive value bounds
/// how long a parked connection is held, which also bounds how long a pooled connection
/// stays checked out while parked.
pub const CACHED_READER_KEEP_ALIVE_TIMEOUT_MS: WrapperProperty = WrapperProperty::new(
    "cachedReaderKeepAliveTimeoutMs",
    Some("0"),
    "How long (ms) a cached reader connection is kept for reuse; 0 means indefinitely.",
);
