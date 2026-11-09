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

//! Role-keyed connection cache for read/write splitting.
//!
//! The JDBC read/write splitting plugin keeps its writer and reader connections alive
//! and swaps between them on each read↔write flip, so a flip costs a connection *swap*
//! rather than a fresh TCP + TLS + auth handshake. This module provides the Rust analog.
//!
//! ## Why the wrapper is type-erased
//!
//! The live connections are `D::Wrapper` (generic over the driver dialect), but the
//! read/write splitting plugin and its [`RwSplitEngine`](super::engine::RwSplitEngine)
//! are **non-generic** — they live in the enum-dispatched plugin chain and cannot carry
//! a `D` type parameter. So a cached wrapper is stored erased as `Box<dyn Any + Send>`
//! and downcast back to `D::Wrapper` on reuse. The downcast is sound because a single
//! plugin instance only ever runs against one concrete `D`, so the stored type and the
//! requested type always agree. `D::Wrapper: 'static` (required by `Any`) is satisfied
//! by every real wrapper (none borrows), and asserted at the cache seam where the engine
//! parks and reuses.
//!
//! The cache uses interior mutability (the engine holds it behind a `Mutex`) because all
//! plugin hooks take `&self`. `D::Wrapper: Send` (guaranteed by `DriverDialect`) makes a
//! `Mutex<ConnectionCache>` both `Send` and `Sync`, keeping the non-generic engine
//! `Send + Sync`.
//!
//! ## Pooled wrappers
//!
//! For a pooled wrapper, dropping it returns the connection to its pool rather than
//! closing a socket. Parking such a wrapper therefore holds a checked-out pool slot for
//! the keep-alive duration — under a small pool, caching both a reader and a writer can
//! reduce the capacity available to other checkouts. This matches the JDBC behavior and
//! is accepted here; see the engine's park/reuse sites.

use std::any::Any;
use std::time::{Duration, Instant};

use crate::host_info::HostSpec;

/// A parked connection: the erased wrapper plus the facts needed to reuse it.
pub(super) struct CachedConn {
    /// The `D::Wrapper`, type-erased. Downcast back to `D::Wrapper` on reuse.
    wrapper: Box<dyn Any + Send>,
    /// The host the parked connection is attached to. Restored as the current host when
    /// the connection is reused, so routing/`current_host()` comparisons stay correct.
    host: HostSpec,
    /// When the connection was parked, used to enforce the keep-alive deadline.
    cached_at: Instant,
}

impl CachedConn {
    /// The host the parked connection is attached to.
    pub(super) fn host(&self) -> &HostSpec {
        &self.host
    }

    /// Whether this entry has outlived `keep_alive` (always live when `keep_alive` is
    /// `None`, i.e. "keep indefinitely").
    fn is_expired(&self, keep_alive: Option<Duration>) -> bool {
        match keep_alive {
            None => false,
            Some(ttl) => self.cached_at.elapsed() >= ttl,
        }
    }

    /// Consume the entry, downcasting the erased wrapper back to the concrete `D::Wrapper`.
    ///
    /// Returns the host alongside the wrapper. The downcast cannot fail in practice (a
    /// plugin instance sees one `D`), so a failure is a programmer error and is surfaced
    /// by returning `None` rather than panicking — the engine then falls back to opening
    /// a fresh connection.
    fn into_wrapper<W: Any + Send>(self) -> Option<(W, HostSpec)> {
        match self.wrapper.downcast::<W>() {
            Ok(boxed) => Some((*boxed, self.host)),
            Err(_) => None,
        }
    }
}

/// Role-keyed cache of parked connections: at most one writer and one reader.
///
/// Mirrors the JDBC plugin's two cached connections. Not `Debug` (a boxed `Any` wrapper
/// is not `Debug`); the engine's own `Debug` ignores runtime state.
#[derive(Default)]
pub(super) struct ConnectionCache {
    writer: Option<CachedConn>,
    reader: Option<CachedConn>,
}

/// Which cached slot a connection belongs to. A thin internal key (distinct from the
/// routing `TargetRole`, which also has `Keep`/`NoDecision` that never name a slot).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CacheSlot {
    Writer,
    Reader,
}

impl ConnectionCache {
    /// Park `wrapper` (attached to `host`) in `slot`, replacing (and dropping, which
    /// closes or returns-to-pool) any connection already there.
    ///
    /// `W` is the concrete `D::Wrapper`; the `'static` bound is what makes erasure into
    /// `Box<dyn Any + Send>` sound.
    pub(super) fn park<W: Any + Send + 'static>(
        &mut self,
        slot: CacheSlot,
        wrapper: W,
        host: HostSpec,
    ) {
        let entry = CachedConn {
            wrapper: Box::new(wrapper),
            host,
            cached_at: Instant::now(),
        };
        match slot {
            CacheSlot::Writer => self.writer = Some(entry),
            CacheSlot::Reader => self.reader = Some(entry),
        }
    }

    /// Take the connection parked in `slot` for reuse, if one is present and still within
    /// `keep_alive`. An expired entry is dropped (closing it / returning it to its pool)
    /// and `None` is returned so the caller opens a fresh connection.
    ///
    /// The keep-alive deadline applies to the **reader** slot only. The writer slot never
    /// expires, matching JDBC: there the reader is held in a `CacheItem` with a keep-alive
    /// deadline while the writer is a plain `Connection` with none. A `keep_alive` passed
    /// for the writer slot is therefore ignored.
    ///
    /// On success the erased wrapper is downcast back to `W` (the concrete `D::Wrapper`)
    /// and returned with its host.
    pub(super) fn take_for_reuse<W: Any + Send + 'static>(
        &mut self,
        slot: CacheSlot,
        keep_alive: Option<Duration>,
    ) -> Option<(W, HostSpec)> {
        let entry = self.slot_mut(slot).take()?;
        // Only the reader slot honors the keep-alive deadline; the writer never expires.
        if slot == CacheSlot::Reader && entry.is_expired(keep_alive) {
            // Dropping `entry` here closes the connection (or returns it to its pool).
            return None;
        }
        entry.into_wrapper::<W>()
    }

    /// Discard the connection parked in `slot`, if any (dropping it closes it / returns
    /// it to its pool). Used when topology changes make a cached connection stale.
    pub(super) fn invalidate(&mut self, slot: CacheSlot) {
        *self.slot_mut(slot) = None;
    }

    /// The host of the connection parked in `slot`, if any. Lets the engine decide
    /// whether a role change affects a cached connection without taking it.
    pub(super) fn host_in(&self, slot: CacheSlot) -> Option<&HostSpec> {
        self.slot(slot).as_ref().map(CachedConn::host)
    }

    fn slot(&self, slot: CacheSlot) -> &Option<CachedConn> {
        match slot {
            CacheSlot::Writer => &self.writer,
            CacheSlot::Reader => &self.reader,
        }
    }

    fn slot_mut(&mut self, slot: CacheSlot) -> &mut Option<CachedConn> {
        match slot {
            CacheSlot::Writer => &mut self.writer,
            CacheSlot::Reader => &mut self.reader,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::host_info::HostRole;

    fn host(name: &str, role: HostRole) -> HostSpec {
        HostSpec::new(name.to_string(), name.to_string(), 5432, role, 0)
    }

    /// A parked connection is returned on reuse, downcast back to its concrete type,
    /// with the host it was parked under.
    #[test]
    fn park_then_take_returns_the_same_connection() {
        let mut cache = ConnectionCache::default();
        cache.park(CacheSlot::Reader, 42u32, host("r", HostRole::Reader));

        let (value, h) = cache
            .take_for_reuse::<u32>(CacheSlot::Reader, None)
            .expect("the parked reader is reusable");
        assert_eq!(value, 42);
        assert_eq!(h.host, "r");
        // Taken out, so a second take finds nothing.
        assert!(
            cache
                .take_for_reuse::<u32>(CacheSlot::Reader, None)
                .is_none()
        );
    }

    /// Slots are independent: parking a reader does not populate the writer slot.
    #[test]
    fn slots_are_independent() {
        let mut cache = ConnectionCache::default();
        cache.park(CacheSlot::Reader, 1u32, host("r", HostRole::Reader));
        assert!(
            cache
                .take_for_reuse::<u32>(CacheSlot::Writer, None)
                .is_none()
        );
        assert!(
            cache
                .take_for_reuse::<u32>(CacheSlot::Reader, None)
                .is_some()
        );
    }

    /// A reader entry older than the keep-alive is evicted (dropped) and not reused.
    #[test]
    fn an_expired_reader_entry_is_not_reused() {
        let mut cache = ConnectionCache::default();
        cache.park(CacheSlot::Reader, 7u32, host("r", HostRole::Reader));
        // Zero-length keep-alive: any elapsed time counts as expired.
        std::thread::sleep(Duration::from_millis(5));
        assert!(
            cache
                .take_for_reuse::<u32>(CacheSlot::Reader, Some(Duration::from_millis(1)))
                .is_none(),
            "an expired reader entry must not be reused"
        );
        // And it was removed, not left behind.
        assert!(cache.host_in(CacheSlot::Reader).is_none());
    }

    /// The writer slot never expires: a keep-alive passed for it is ignored, matching
    /// JDBC where only the reader is held with a keep-alive deadline.
    #[test]
    fn the_writer_entry_never_expires() {
        let mut cache = ConnectionCache::default();
        cache.park(CacheSlot::Writer, 7u32, host("w", HostRole::Writer));
        std::thread::sleep(Duration::from_millis(5));
        assert!(
            cache
                .take_for_reuse::<u32>(CacheSlot::Writer, Some(Duration::from_millis(1)))
                .is_some(),
            "the writer entry must be reusable regardless of keep-alive"
        );
    }

    /// A keep-alive of `None` means keep indefinitely (reader slot).
    #[test]
    fn none_keep_alive_never_expires() {
        let mut cache = ConnectionCache::default();
        cache.park(CacheSlot::Reader, 7u32, host("r", HostRole::Reader));
        std::thread::sleep(Duration::from_millis(5));
        assert!(
            cache
                .take_for_reuse::<u32>(CacheSlot::Reader, None)
                .is_some()
        );
    }

    /// `invalidate` drops the parked connection.
    #[test]
    fn invalidate_discards_the_entry() {
        let mut cache = ConnectionCache::default();
        cache.park(CacheSlot::Reader, 1u32, host("r", HostRole::Reader));
        assert!(cache.host_in(CacheSlot::Reader).is_some());
        cache.invalidate(CacheSlot::Reader);
        assert!(cache.host_in(CacheSlot::Reader).is_none());
    }

    /// A wrong-type downcast fails gracefully (returns `None`) rather than panicking.
    /// This cannot happen in production (one plugin instance, one `D`) but the guard
    /// keeps a programmer error from aborting the process.
    #[test]
    fn a_mismatched_downcast_returns_none() {
        let mut cache = ConnectionCache::default();
        cache.park(CacheSlot::Reader, 1u32, host("r", HostRole::Reader));
        assert!(
            cache
                .take_for_reuse::<u64>(CacheSlot::Reader, None)
                .is_none(),
            "a type mismatch must not panic"
        );
    }
}
