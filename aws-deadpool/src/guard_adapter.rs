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

//! Adapter that presents a deadpool checkout as the pool-neutral guard.
//!
//! `DeadpoolGuardAdapter` wraps a `deadpool::managed::Object<M>` and implements
//! core's `PooledConn<C>`. The pooled unit `M::Type` is not itself the driver
//! connection `C`, so the adapter carries a projection closure that reaches `C`
//! inside the pooled unit. Return-to-pool happens by RAII: dropping the adapter
//! drops the `Object`, which returns the connection to its pool. A connection
//! whose abandon signal was set is detached from the pool and closed instead.

use aws_advanced_rust_driver_wrapper_core::{AbandonSignal, PooledConn};
use deadpool::managed::{Manager, Object};

/// Wraps a deadpool checkout guard and exposes it as the pool-neutral `PooledConn<C>`.
///
/// The projection reaches the driver connection `C` inside the pooled unit `M::Type`
/// (e.g. a field access on the pooled struct). Keeping the projection here keeps the
/// deadpool dependency out of both the core crate and any driver crate.
pub struct DeadpoolGuardAdapter<M, C, F>
where
    M: Manager,
    F: Fn(&mut M::Type) -> &mut C + Send,
{
    /// Always `Some` until drop, which may take it to detach the connection.
    guard: Option<Object<M>>,
    project: F,
    abandon: AbandonSignal,
    _marker: std::marker::PhantomData<fn() -> C>,
}

impl<M, C, F> DeadpoolGuardAdapter<M, C, F>
where
    M: Manager,
    F: Fn(&mut M::Type) -> &mut C + Send,
{
    /// Build an adapter over a checked-out `Object`, projecting to the driver connection.
    pub fn new(guard: Object<M>, project: F) -> Self {
        Self {
            guard: Some(guard),
            project,
            abandon: AbandonSignal::new(),
            _marker: std::marker::PhantomData,
        }
    }
}

impl<M, C, F> Drop for DeadpoolGuardAdapter<M, C, F>
where
    M: Manager,
    F: Fn(&mut M::Type) -> &mut C + Send,
{
    fn drop(&mut self) {
        if self.abandon.is_abandoned()
            && let Some(guard) = self.guard.take()
        {
            // Detach from the pool and drop the connection itself, which closes it
            // and frees its pool slot.
            drop(Object::take(guard));
        }
    }
}

impl<M, C, F> PooledConn<C> for DeadpoolGuardAdapter<M, C, F>
where
    M: Manager,
    M::Type: Send,
    C: Send,
    F: Fn(&mut M::Type) -> &mut C + Send,
{
    fn inner_mut(&mut self) -> &mut C {
        // `Object` DerefMuts to `M::Type`; the projection yields `&mut C`.
        let guard = self
            .guard
            .as_mut()
            .expect("the guard is only taken during drop");
        (self.project)(guard)
    }

    fn abandon_signal(&self) -> Option<AbandonSignal> {
        Some(self.abandon.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use deadpool::managed::{Metrics, Pool, RecycleResult};

    // A minimal in-memory manager so the adapter can be exercised without a DB.
    #[derive(Debug)]
    struct FakeError;
    impl std::fmt::Display for FakeError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("fake error")
        }
    }
    impl std::error::Error for FakeError {}

    // The pooled unit wraps the value, mirroring the real "unit wraps client" shape.
    struct FakeUnit {
        value: u32,
    }

    struct FakeManager;

    impl Manager for FakeManager {
        type Type = FakeUnit;
        type Error = FakeError;

        async fn create(&self) -> Result<FakeUnit, FakeError> {
            Ok(FakeUnit { value: 7 })
        }

        async fn recycle(
            &self,
            _conn: &mut FakeUnit,
            _metrics: &Metrics,
        ) -> RecycleResult<FakeError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn inner_mut_projects_into_pooled_unit() {
        let pool: Pool<FakeManager> = Pool::builder(FakeManager).max_size(1).build().unwrap();
        let guard = pool.get().await.unwrap();

        let mut adapter = DeadpoolGuardAdapter::new(guard, |u: &mut FakeUnit| &mut u.value);

        // The projection reaches the value inside the pooled unit.
        assert_eq!(*adapter.inner_mut(), 7);
        *adapter.inner_mut() = 42;
        assert_eq!(*adapter.inner_mut(), 42);
    }

    #[tokio::test]
    async fn dropping_adapter_returns_connection_to_pool() {
        let pool: Pool<FakeManager> = Pool::builder(FakeManager).max_size(1).build().unwrap();

        // Warm the pool so there is one idle connection.
        {
            let _warm = pool.get().await.unwrap();
        }
        assert_eq!(pool.status().available, 1);

        let guard = pool.get().await.unwrap();
        assert_eq!(pool.status().available, 0);

        let adapter = DeadpoolGuardAdapter::new(guard, |u: &mut FakeUnit| &mut u.value);

        // Dropping the adapter drops the Object, returning the connection via RAII.
        drop(adapter);
        assert_eq!(pool.status().available, 1);
    }

    #[tokio::test]
    async fn dropping_abandoned_adapter_discards_connection() {
        let pool: Pool<FakeManager> = Pool::builder(FakeManager).max_size(1).build().unwrap();
        let guard = pool.get().await.unwrap();
        assert_eq!(pool.status().size, 1);

        let adapter = DeadpoolGuardAdapter::new(guard, |u: &mut FakeUnit| &mut u.value);
        adapter
            .abandon_signal()
            .expect("the adapter supports discard")
            .abandon();
        drop(adapter);

        // The connection left the pool instead of returning to it.
        assert_eq!(pool.status().size, 0);
        assert_eq!(pool.status().available, 0);
    }

    // The adapter must be Send so a boxed guard can cross threads with the wrapper.
    #[test]
    fn adapter_is_send() {
        fn require_send<T: Send>() {}
        require_send::<DeadpoolGuardAdapter<FakeManager, u32, fn(&mut FakeUnit) -> &mut u32>>();
    }
}
