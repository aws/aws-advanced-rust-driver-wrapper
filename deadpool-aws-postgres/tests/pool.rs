// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// Licensed under the Apache License, Version 2.0 (the "License").

//! Offline tests for `deadpool-aws-postgres`.
//!
//! These tests never open a real `AwsClient` connection or touch a database.
//! The builder tests construct an `App` (which performs no I/O) and build a
//! pool (which opens no connections). The pool-mechanics tests run against a
//! trivial local manager that hands out dummy objects, exercising deadpool's
//! own slot and wait-queue behavior rather than the wrapper.
//!
//! The create/recycle behavior that requires a live endpoint is verified in the
//! shared integration-test crate, not here.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use aws_tokio_postgres::{App, NoTls, TokioDriverDialect};
use deadpool::managed::{Manager, Metrics, Pool, PoolError, RecycleResult, Timeouts};
use deadpool_aws_postgres::{AwsPostgresPool, AwsPostgresPoolConfig};

/// A `TokioDriverDialect<NoTls>`-typed `App` is enough to build a pool offline;
/// `App::new` performs no I/O.
type TestApp = App<TokioDriverDialect<NoTls>>;

fn test_app() -> Arc<TestApp> {
    Arc::new(App::new())
}

// ---------------------------------------------------------------------------
// Builder config (Property 5 + example cases)
// ---------------------------------------------------------------------------

mod builder {
    use super::*;
    use proptest::prelude::*;
    use rstest::rstest;

    fn timeouts(wait_ms: Option<u64>, create_ms: Option<u64>, recycle_ms: Option<u64>) -> Timeouts {
        Timeouts {
            wait: wait_ms.map(Duration::from_millis),
            create: create_ms.map(Duration::from_millis),
            recycle: recycle_ms.map(Duration::from_millis),
        }
    }

    /// Build a pool from the given optional max_size and timeouts and return it.
    fn build_pool(max_size: Option<usize>, timeouts: Timeouts) -> AwsPostgresPool<NoTls> {
        let mut config =
            AwsPostgresPoolConfig::new("host=localhost user=postgres", NoTls, test_app())
                .timeouts(timeouts);
        if let Some(n) = max_size {
            config = config.max_size(n);
        }
        config
            .build()
            .expect("build should succeed for valid config")
    }

    // Feature: external-pooling, Property 5: the built pool reflects the
    // configured size and timeouts (or the default size of 10 when unset).
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        #[test]
        fn built_pool_reflects_size_and_timeouts(
            max_size in proptest::option::of(1usize..=512),
            wait in proptest::option::of(0u64..=10_000),
            create in proptest::option::of(0u64..=10_000),
            recycle in proptest::option::of(0u64..=10_000),
        ) {
            let t = timeouts(wait, create, recycle);
            let pool = build_pool(max_size, t);

            let expected_size = max_size.unwrap_or(10);
            prop_assert_eq!(pool.status().max_size, expected_size);

            let applied = pool.timeouts();
            prop_assert_eq!(applied.wait, t.wait);
            prop_assert_eq!(applied.create, t.create);
            prop_assert_eq!(applied.recycle, t.recycle);
        }
    }

    #[rstest]
    #[case(None, 10)]
    #[case(Some(1), 1)]
    #[case(Some(8), 8)]
    #[case(Some(64), 64)]
    fn builder_applies_max_size(#[case] max_size: Option<usize>, #[case] expected: usize) {
        let pool = build_pool(max_size, Timeouts::default());
        assert_eq!(pool.status().max_size, expected);
    }

    #[rstest]
    #[case(timeouts(Some(100), None, None))]
    #[case(timeouts(None, Some(250), Some(500)))]
    #[case(timeouts(Some(1), Some(2), Some(3)))]
    fn builder_applies_timeouts(#[case] t: Timeouts) {
        let pool = build_pool(Some(4), t);
        let applied = pool.timeouts();
        assert_eq!(applied.wait, t.wait);
        assert_eq!(applied.create, t.create);
        assert_eq!(applied.recycle, t.recycle);
    }
}

// ---------------------------------------------------------------------------
// Pool mechanics via a trivial local test manager
// ---------------------------------------------------------------------------

mod mechanics {
    use super::*;

    /// A minimal deadpool manager that hands out unit objects and never fails.
    /// It exercises deadpool's slot/queue behavior without any real connection.
    /// `created` counts how many times `create` ran so reuse can be asserted.
    #[derive(Debug)]
    struct DummyManager {
        created: Arc<AtomicUsize>,
    }

    impl Manager for DummyManager {
        type Type = ();
        type Error = std::convert::Infallible;

        async fn create(&self) -> Result<(), Self::Error> {
            self.created.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        async fn recycle(&self, _obj: &mut (), _m: &Metrics) -> RecycleResult<Self::Error> {
            Ok(())
        }
    }

    fn dummy_pool(
        max_size: usize,
        wait: Option<Duration>,
        created: Arc<AtomicUsize>,
    ) -> Pool<DummyManager> {
        Pool::builder(DummyManager { created })
            .max_size(max_size)
            .timeouts(Timeouts {
                wait,
                ..Timeouts::default()
            })
            .runtime(deadpool::Runtime::Tokio1)
            .build()
            .expect("dummy pool builds")
    }

    #[tokio::test]
    async fn get_times_out_when_pool_is_exhausted() {
        let created = Arc::new(AtomicUsize::new(0));
        // A short wait timeout so the exhausted checkout fails fast.
        let pool = dummy_pool(1, Some(Duration::from_millis(50)), Arc::clone(&created));

        // Hold the single slot.
        let _held = pool.get().await.expect("first checkout succeeds");

        // A second checkout must time out because the pool is exhausted.
        let result = pool.get().await;
        assert!(
            matches!(result, Err(PoolError::Timeout(_))),
            "expected a timeout error, got: {result:?}"
        );
    }

    #[tokio::test]
    async fn connection_is_returned_on_drop_and_reused() {
        let created = Arc::new(AtomicUsize::new(0));
        let pool = dummy_pool(1, None, Arc::clone(&created));

        {
            let _obj = pool.get().await.expect("first checkout");
        } // dropped here, returned to the pool

        let _obj = pool.get().await.expect("second checkout");

        assert_eq!(
            created.load(Ordering::SeqCst),
            1,
            "the object should be reused, so create runs exactly once"
        );
    }
}

// ---------------------------------------------------------------------------
// Wiring / binding assertions
// ---------------------------------------------------------------------------

mod wiring {
    use super::*;

    /// Re-export surface: this `use` fails to compile if any public item is not
    /// re-exported from the crate root.
    #[allow(unused_imports)]
    use deadpool_aws_postgres::{AwsPostgresManager, AwsPostgresPool, AwsPostgresPoolConfig};

    /// Compile-time checks: these functions only type-check if the manager
    /// binds `Type = AwsClient<Tls>` and `Error = PluginError`, and if the pool
    /// alias is `Pool<AwsPostgresManager<Tls>>`. They are never called.
    #[allow(dead_code)]
    fn manager_type_is_aws_client(
        client: aws_tokio_postgres::AwsClient<NoTls>,
    ) -> <AwsPostgresManager<NoTls> as Manager>::Type {
        client
    }

    #[allow(dead_code)]
    fn manager_error_is_plugin_error(
        err: aws_tokio_postgres::PluginError,
    ) -> <AwsPostgresManager<NoTls> as Manager>::Error {
        err
    }

    #[allow(dead_code)]
    fn pool_alias_is_pool_of_manager(
        pool: Pool<AwsPostgresManager<NoTls>>,
    ) -> AwsPostgresPool<NoTls> {
        pool
    }
}
