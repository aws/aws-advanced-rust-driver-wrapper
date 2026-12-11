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

//! The deadpool-backed connection provider and its supporting types.

use std::time::Duration;

use aws_advanced_rust_wrapper_core::connection_provider::{ConnectFuture, ConnectionProvider};
use aws_advanced_rust_wrapper_core::driver_dialect::WrapperInner;
use aws_advanced_rust_wrapper_core::host_info::{HostRole, HostSpec};
use aws_advanced_rust_wrapper_core::host_selector::HostSelector;
use aws_advanced_rust_wrapper_core::property_definition::{DATABASE, USER};
use aws_advanced_rust_wrapper_core::{
    Error, PooledConn, PooledDialect, Properties, RdsUrlType, identify_rds_type,
};
use dashmap::DashMap;
use deadpool::Runtime;
use deadpool::managed::{Pool, PoolError, Timeouts};

use crate::guard_adapter::DeadpoolGuardAdapter;
use crate::manager::WrapperManager;

/// Default maximum number of pooled connections per reader host.
const DEFAULT_MAX_PER_READER: usize = 5;
/// Default time to wait for an available connection before timing out.
const DEFAULT_WAIT_TIMEOUT: Duration = Duration::from_secs(30);
/// Default time allowed to open a new physical connection.
const DEFAULT_CREATE_TIMEOUT: Duration = Duration::from_secs(30);
/// Default time allowed to health-check and reset a connection on checkout.
const DEFAULT_RECYCLE_TIMEOUT: Duration = Duration::from_secs(30);

/// Deterministic index for a per-host native pool.
///
/// Returns `"{cluster_id}:{host}:{port}:{user}:{database}"`, incorporating the
/// connecting user and target database from `props`.
///
/// It is an internal free function co-located with the provider, not a public seam.
pub(crate) fn pool_key(cluster_id: &str, host: &HostSpec, props: &Properties) -> String {
    let user = USER.get_string(props).unwrap_or_default();
    let database = DATABASE.get_string(props).unwrap_or_default();
    format!("{cluster_id}:{}:{}:{user}:{database}", host.host, host.port)
}

/// Pool configuration surface.
///
/// Controls per-host capacity and the timeouts governing checkout, creation, and
/// recycling of pooled connections.
#[derive(Debug, Clone)]
pub struct PoolSizing {
    /// Maximum number of pooled connections per reader host.
    pub max_per_reader: usize,
    /// Time to wait for an available connection before timing out.
    pub wait_timeout: Duration,
    /// Time allowed to open a new physical connection.
    pub create_timeout: Duration,
    /// Time allowed to health-check and reset a connection on checkout.
    pub recycle_timeout: Duration,
}

impl Default for PoolSizing {
    fn default() -> Self {
        Self {
            max_per_reader: DEFAULT_MAX_PER_READER,
            wait_timeout: DEFAULT_WAIT_TIMEOUT,
            create_timeout: DEFAULT_CREATE_TIMEOUT,
            recycle_timeout: DEFAULT_RECYCLE_TIMEOUT,
        }
    }
}

/// Deadpool-backed connection provider — deadpool-specific but datasource-generic.
///
/// Implements `ConnectionProvider<D>` directly and owns a per-host pool map keyed by
/// `pool_key(cluster_id, host)`. It OWNS the dialect by value (unlike
/// the borrowing `DriverConnectionProvider`) because each per-host `WrapperManager<D>`
/// needs a `D` to open raw connections; the dialect must be `Clone` on the checkout
/// path so each pool gets its own manager. Behavioral bounds (`Clone`, `'static`)
/// live on the impl blocks per rule #11; the lone `PooledDialect` bound here is
/// mandatory because the `pools` field names `WrapperManager<D>`, whose own type
/// definition requires `D: PooledDialect`.
pub struct DeadpoolConnectionProvider<D: PooledDialect> {
    pools: DashMap<String, Pool<WrapperManager<D>>>,
    cluster_id: String,
    config: PoolSizing,
    dialect: D,
}

impl<D: PooledDialect> DeadpoolConnectionProvider<D> {
    /// Build a provider for one cluster.
    ///
    /// Takes the `dialect` by value because the provider builds a `WrapperManager<D>`
    /// per host, which needs a `D` to open raw connections.
    pub fn new(dialect: D, config: PoolSizing, cluster_id: impl Into<String>) -> Self {
        Self {
            pools: DashMap::new(),
            cluster_id: cluster_id.into(),
            config,
            dialect,
        }
    }

    /// Drop the pool for one host/user/database. A later checkout to that same key
    /// lazily recreates it.
    ///
    /// The pool key incorporates the connecting user and target database, so `props`
    /// selects which of a host's pools to drop.
    ///
    /// Inherent capability, not part of the `ConnectionProvider` seam and wired to no
    /// automatic caller.
    pub fn invalidate_host(&self, host: &HostSpec, props: &Properties) {
        self.pools.remove(&pool_key(&self.cluster_id, host, props));
    }

    /// Drop every per-host pool.
    ///
    /// Inherent capability, not part of the `ConnectionProvider` seam and wired to no
    /// automatic caller.
    pub fn close_all(&self) {
        self.pools.clear();
    }

    /// Current deadpool `Status` for a host's pool, or `None` if no pool exists yet.
    ///
    /// `Status.size` is the number of physical connections the pool has created,
    /// `available` is how many are idle; `size - available` are checked out. Useful
    /// for observing reuse (a second checkout of the same host does not grow `size`).
    /// The pool key incorporates the connecting user and target database, so `props`
    /// selects which of a host's pools to inspect.
    /// Inherent capability, not part of the `ConnectionProvider` seam.
    pub fn pool_status(
        &self,
        host: &HostSpec,
        props: &Properties,
    ) -> Option<deadpool::managed::Status> {
        self.pools
            .get(&pool_key(&self.cluster_id, host, props))
            .map(|pool| pool.status())
    }
}

impl<D: PooledDialect + Clone + 'static> DeadpoolConnectionProvider<D> {
    /// Lazily get (or create) the per-host pool, refresh its credentials from the
    /// incoming `props`, check out a connection, and wrap it as a pooled `D::Wrapper`.
    ///
    /// Return is RAII on drop: dropping the returned wrapper drops the boxed guard,
    /// whose adapter returns the connection to its pool. There is no release call.
    async fn get_or_create(
        &self,
        host: &HostSpec,
        props: &Properties,
    ) -> Result<D::Wrapper, Error> {
        let key = pool_key(&self.cluster_id, host, props);

        // Resolve the per-host pool. DashMap re-entrancy rule: never hold a `get`
        // reference across an `insert`. Read the pool under a short-lived borrow and
        // clone the cheap handle out before dropping it; only on a miss do we build
        // fallibly (deadpool's builder returns a Result, so `entry`/`or_insert_with`
        // cannot be used) and insert. A racing insert is harmless — pools are per-key
        // handles and the last writer simply wins with an equivalent empty pool.
        let pool = {
            let existing = self.pools.get(&key).map(|entry| entry.clone());
            match existing {
                Some(pool) => pool,
                None => {
                    let manager = WrapperManager::new(self.dialect.clone(), props.clone());
                    let timeouts = Timeouts {
                        wait: Some(self.config.wait_timeout),
                        create: Some(self.config.create_timeout),
                        recycle: Some(self.config.recycle_timeout),
                    };
                    let pool = Pool::builder(manager)
                        .max_size(self.config.max_per_reader)
                        .timeouts(timeouts)
                        .runtime(Runtime::Tokio1)
                        .build()
                        .map_err(|e| Error::configuration(format!("failed to build pool: {e}")))?;
                    self.pools.insert(key.clone(), pool.clone());
                    pool
                }
            }
        };

        // Push the current credentials into the pool before checkout so a cold
        // `create` opens with the freshest credentials a plugin stamped into `props`.
        pool.manager().set_current_credentials(props);

        let guard = pool.get().await.map_err(map_pool_error)?;

        // Adapt the deadpool checkout to the neutral guard, reaching the inner
        // connection through the dialect's datasource-specific projection seam, then
        // build the pooled wrapper variant. The projection is a fn item (Send), which
        // satisfies the adapter's `F: Fn(&mut D::Pooled) -> &mut WrapperInner<D> + Send`.
        let adapter = DeadpoolGuardAdapter::new(guard, D::pooled_inner_mut);
        let boxed: Box<dyn PooledConn<WrapperInner<D>>> = Box::new(adapter);
        Ok(D::wrap_pooled(boxed))
    }
}

/// Map a deadpool checkout error to a structured `Error`, preferring a timeout
/// variant when the pool timed out.
fn map_pool_error(err: PoolError<Error>) -> Error {
    match err {
        PoolError::Timeout(kind) => Error::timeout(format!("pool checkout timed out: {kind:?}")),
        PoolError::Backend(inner) => inner,
        other => Error::configuration(format!("pool checkout failed: {other}")),
    }
}

impl<D: PooledDialect + Clone + 'static> ConnectionProvider<D> for DeadpoolConnectionProvider<D> {
    fn accepts_url(&self, _protocol: &str, host_spec: &HostSpec, _props: &Properties) -> bool {
        // Pool only instance endpoints, which map to a single physical node.
        // Cluster endpoints repoint to the current writer on failover, and reader
        // endpoints load-balance via round-robin DNS across replicas. Pooling
        // either would pin reused connections to whichever node the first
        // resolution happened to hit, so those endpoints are declined here and
        // fall through to the default (non-pooled) provider.
        identify_rds_type(&host_spec.host) == RdsUrlType::RdsInstance
    }

    fn accepts_strategy(&self, _role: Option<HostRole>, strategy: &str) -> bool {
        HostSelector::from_strategy_name(strategy).is_some()
    }

    fn get_host_spec_by_strategy(
        &self,
        hosts: &[HostSpec],
        role: Option<HostRole>,
        strategy: &str,
        props: &Properties,
    ) -> Result<HostSpec, Error> {
        let selector = HostSelector::from_strategy_name(strategy).ok_or_else(|| {
            Error::configuration(format!(
                "Unsupported host selection strategy '{strategy}' for DeadpoolConnectionProvider"
            ))
        })?;
        selector.get_host(hosts, role, props)
    }

    fn connect<'a>(
        &'a self,
        host_spec: &'a HostSpec,
        props: &'a Properties,
    ) -> ConnectFuture<'a, D::Wrapper> {
        Box::pin(self.get_or_create(host_spec, props))
    }

    fn target_name(&self) -> &str {
        "DeadpoolConnectionProvider"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_advanced_rust_wrapper_core::host_info::HostRole;
    use proptest::prelude::*;

    fn host(host: &str, port: u16) -> HostSpec {
        HostSpec::new(
            "id".to_string(),
            host.to_string(),
            port,
            HostRole::Reader,
            0,
        )
    }

    #[test]
    fn pool_key_formats_cluster_host_port_user_database() {
        let mut props = Properties::new();
        USER.set(&mut props, "alice");
        DATABASE.set(&mut props, "app_db");
        let key = pool_key("cluster-1", &host("reader-a.example.com", 5432), &props);
        assert_eq!(key, "cluster-1:reader-a.example.com:5432:alice:app_db");
    }

    #[test]
    fn pool_key_uses_empty_segments_for_missing_user_and_database() {
        let key = pool_key(
            "cluster-1",
            &host("reader-a.example.com", 5432),
            &Properties::new(),
        );
        assert_eq!(key, "cluster-1:reader-a.example.com:5432::");
    }

    #[test]
    fn pool_key_differs_by_user() {
        let host = host("reader-a.example.com", 5432);
        let mut alice = Properties::new();
        USER.set(&mut alice, "alice");
        let mut bob = Properties::new();
        USER.set(&mut bob, "bob");
        assert_ne!(
            pool_key("cluster-1", &host, &alice),
            pool_key("cluster-1", &host, &bob)
        );
    }

    #[test]
    fn pool_key_differs_by_database() {
        let host = host("reader-a.example.com", 5432);
        let mut db_a = Properties::new();
        DATABASE.set(&mut db_a, "a");
        let mut db_b = Properties::new();
        DATABASE.set(&mut db_b, "b");
        assert_ne!(
            pool_key("cluster-1", &host, &db_a),
            pool_key("cluster-1", &host, &db_b)
        );
    }

    #[test]
    fn pool_sizing_default_values() {
        let sizing = PoolSizing::default();
        assert_eq!(sizing.max_per_reader, 5);
        assert_eq!(sizing.wait_timeout, Duration::from_secs(30));
        assert_eq!(sizing.create_timeout, Duration::from_secs(30));
        assert_eq!(sizing.recycle_timeout, Duration::from_secs(30));
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(200))]

        // A pool key changes whenever any component (cluster, host, port) changes,
        // so distinct hosts never collide onto one pool.
        #[test]
        fn pool_key_differs_when_any_component_differs(
            cluster_a in "[a-zA-Z0-9_.-]{0,32}",
            cluster_b in "[a-zA-Z0-9_.-]{0,32}",
            host_a in "[a-zA-Z0-9_.-]{0,48}",
            host_b in "[a-zA-Z0-9_.-]{0,48}",
            port_a in any::<u16>(),
            port_b in any::<u16>(),
        ) {
            // Constrain to the case where at least one component differs.
            prop_assume!(cluster_a != cluster_b || host_a != host_b || port_a != port_b);
            let props = Properties::new();
            let a = pool_key(&cluster_a, &host(&host_a, port_a), &props);
            let b = pool_key(&cluster_b, &host(&host_b, port_b), &props);
            prop_assert_ne!(a, b);
        }
    }
}

// Tests for the real provider, built over a fake `PooledDialect` so checkouts
// succeed without a database.
#[cfg(test)]
mod provider_tests {
    use super::*;
    use crate::mock::{MockDialect, MockWrapper};
    use aws_advanced_rust_wrapper_core::client_wrapper::ClientWrapper;
    use aws_advanced_rust_wrapper_core::host_info::HostSpec;
    use aws_advanced_rust_wrapper_core::host_selector::{STRATEGY_RANDOM, STRATEGY_ROUND_ROBIN};
    use proptest::prelude::*;

    fn reader(name: &str, port: u16) -> HostSpec {
        HostSpec::new(
            "id".to_string(),
            name.to_string(),
            port,
            HostRole::Reader,
            0,
        )
    }

    fn provider(dialect: MockDialect, max: usize) -> DeadpoolConnectionProvider<MockDialect> {
        DeadpoolConnectionProvider::new(
            dialect,
            PoolSizing {
                max_per_reader: max,
                ..PoolSizing::default()
            },
            "cluster-1",
        )
    }

    // Unit tests: invalidate/close and strategy errors.

    #[tokio::test]
    async fn invalidate_host_removes_only_that_pool() {
        let provider = provider(MockDialect::ok(), 5);
        let a = reader("reader-a", 5432);
        let b = reader("reader-b", 5432);
        let props = Properties::new();

        let _wa = provider.connect(&a, &props).await.unwrap();
        let _wb = provider.connect(&b, &props).await.unwrap();
        assert_eq!(provider.pools.len(), 2);

        provider.invalidate_host(&a, &props);
        assert_eq!(provider.pools.len(), 1);
        assert!(
            !provider
                .pools
                .contains_key(&pool_key("cluster-1", &a, &props))
        );
        assert!(
            provider
                .pools
                .contains_key(&pool_key("cluster-1", &b, &props))
        );

        // Conservation still holds for the remaining pool: one guard is held.
        let status = provider
            .pools
            .get(&pool_key("cluster-1", &b, &props))
            .unwrap()
            .status();
        assert_eq!(status.size, status.available + 1);
    }

    #[tokio::test]
    async fn invalidate_host_recreates_pool_on_next_checkout() {
        let provider = provider(MockDialect::ok(), 5);
        let a = reader("reader-a", 5432);
        let props = Properties::new();

        {
            let _w = provider.connect(&a, &props).await.unwrap();
        }
        provider.invalidate_host(&a, &props);
        assert_eq!(provider.pools.len(), 0);

        // A later checkout lazily recreates the pool.
        let _w = provider.connect(&a, &props).await.unwrap();
        assert_eq!(provider.pools.len(), 1);
    }

    #[tokio::test]
    async fn close_all_clears_every_pool() {
        let provider = provider(MockDialect::ok(), 5);
        let props = Properties::new();
        let _wa = provider
            .connect(&reader("reader-a", 5432), &props)
            .await
            .unwrap();
        let _wb = provider
            .connect(&reader("reader-b", 5432), &props)
            .await
            .unwrap();
        assert_eq!(provider.pools.len(), 2);

        provider.close_all();
        assert_eq!(provider.pools.len(), 0);
    }

    /// Marking a checked-out connection abandoned makes the guard close it on drop
    /// instead of returning it to the pool, which is how the connection lifetime
    /// plugin retires an expired pooled connection.
    #[tokio::test]
    async fn an_abandoned_connection_is_closed_instead_of_returned() {
        let provider = provider(MockDialect::ok(), 5);
        let h = reader("reader-a", 5432);
        let props = Properties::new();
        {
            let _warm = provider.connect(&h, &props).await.unwrap();
        }

        let wrapper = provider.connect(&h, &props).await.unwrap();
        wrapper
            .abandon_signal()
            .expect("a pooled connection carries an abandon signal")
            .abandon();
        drop(wrapper);

        // The abandoned connection was closed, not returned as idle.
        let status = provider.pool_status(&h, &props).unwrap();
        assert_eq!(status.size, 0);
        assert_eq!(status.available, 0);

        // The next checkout opens a new physical connection.
        let _next = provider.connect(&h, &props).await.unwrap();
        assert_eq!(provider.pool_status(&h, &props).unwrap().size, 1);
    }

    #[tokio::test]
    async fn abandoning_a_connection_leaves_other_connections_and_pools_alone() {
        let provider = provider(MockDialect::ok(), 5);
        let a = reader("reader-a", 5432);
        let b = reader("reader-b", 5432);
        let props = Properties::new();

        let abandoned = provider.connect(&a, &props).await.unwrap();
        let same_pool = provider.connect(&a, &props).await.unwrap();
        let other_pool = provider.connect(&b, &props).await.unwrap();

        abandoned
            .abandon_signal()
            .expect("a pooled connection carries an abandon signal")
            .abandon();
        drop(abandoned);

        // Only the abandoned connection left pool A; its sibling is still checked out.
        let status_a = provider.pool_status(&a, &props).unwrap();
        assert_eq!(status_a.size, 1);
        assert_eq!(status_a.available, 0);
        let status_b = provider.pool_status(&b, &props).unwrap();
        assert_eq!(status_b.size, 1);
        assert_eq!(status_b.available, 0);

        // Both remaining connections return to their pools as usual.
        drop(same_pool);
        drop(other_pool);
        let status_a = provider.pool_status(&a, &props).unwrap();
        assert_eq!((status_a.size, status_a.available), (1, 1));
        let status_b = provider.pool_status(&b, &props).unwrap();
        assert_eq!((status_b.size, status_b.available), (1, 1));
    }

    #[tokio::test]
    async fn a_connection_that_is_not_abandoned_returns_to_the_pool() {
        let provider = provider(MockDialect::ok(), 5);
        let h = reader("reader-a", 5432);
        let props = Properties::new();

        drop(provider.connect(&h, &props).await.unwrap());

        let status = provider.pool_status(&h, &props).unwrap();
        assert_eq!(status.size, 1);
        assert_eq!(status.available, 1);
    }

    #[test]
    fn target_name_is_descriptive() {
        let provider = provider(MockDialect::ok(), 5);
        assert_eq!(provider.target_name(), "DeadpoolConnectionProvider");
    }

    #[tokio::test]
    async fn wait_timeout_elapses_when_pool_is_exhausted() {
        // A single-slot pool with a short wait timeout: holding the only checkout
        // forces a second checkout to wait, and the configured `wait_timeout` fires,
        // surfacing as an `Error::Timeout` via `map_pool_error`.
        let provider = DeadpoolConnectionProvider::new(
            MockDialect::ok(),
            PoolSizing {
                max_per_reader: 1,
                wait_timeout: Duration::from_millis(50),
                ..PoolSizing::default()
            },
            "cluster-1",
        );
        let h = reader("reader-a", 5432);
        let props = Properties::new();

        // Hold the only slot.
        let _held = provider.connect(&h, &props).await.expect("first checkout");

        let result = provider.connect(&h, &props).await;
        assert!(matches!(result, Err(Error::Timeout(_))));
    }

    #[tokio::test]
    async fn connect_twice_same_host_reuses_one_pool() {
        let provider = provider(MockDialect::ok(), 5);
        let h = reader("reader-a", 5432);
        let props = Properties::new();

        let _w1 = provider.connect(&h, &props).await.expect("first checkout");
        let _w2 = provider.connect(&h, &props).await.expect("second checkout");

        // Same host → one pool entry.
        assert_eq!(provider.pools.len(), 1);
        assert!(
            provider
                .pools
                .contains_key(&pool_key("cluster-1", &h, &props))
        );
    }

    #[tokio::test]
    async fn connect_same_host_different_user_uses_separate_pools() {
        let provider = provider(MockDialect::ok(), 5);
        let h = reader("reader-a", 5432);

        let mut alice = Properties::new();
        USER.set(&mut alice, "alice");
        let mut bob = Properties::new();
        USER.set(&mut bob, "bob");

        let _wa = provider.connect(&h, &alice).await.expect("alice checkout");
        let _wb = provider.connect(&h, &bob).await.expect("bob checkout");

        // Distinct users must never share a pool, so the same host yields two pools.
        assert_eq!(provider.pools.len(), 2);
    }

    #[tokio::test]
    async fn connect_same_host_different_database_uses_separate_pools() {
        let provider = provider(MockDialect::ok(), 5);
        let h = reader("reader-a", 5432);

        let mut db_a = Properties::new();
        DATABASE.set(&mut db_a, "a");
        let mut db_b = Properties::new();
        DATABASE.set(&mut db_b, "b");

        let _wa = provider.connect(&h, &db_a).await.expect("db_a checkout");
        let _wb = provider.connect(&h, &db_b).await.expect("db_b checkout");

        // A connection is bound to a single database, so distinct databases yield
        // two pools for the same host.
        assert_eq!(provider.pools.len(), 2);
    }

    // Only RDS instance endpoints are pooled. Cluster, reader, custom, and
    // non-RDS hosts are declined so the connection falls through to the default
    // provider.
    #[rstest::rstest]
    #[case::instance("my-instance.abc123.us-east-1.rds.amazonaws.com", true)]
    #[case::writer_cluster("my-cluster.cluster-abc123.us-east-1.rds.amazonaws.com", false)]
    #[case::reader_cluster("my-cluster.cluster-ro-abc123.us-east-1.rds.amazonaws.com", false)]
    #[case::custom_cluster("my-cluster.cluster-custom-abc123.us-east-1.rds.amazonaws.com", false)]
    #[case::non_rds("localhost", false)]
    fn accepts_url_only_for_instance_endpoints(#[case] host: &str, #[case] expected: bool) {
        let provider = provider(MockDialect::ok(), 5);
        assert_eq!(
            provider.accepts_url("postgresql", &reader(host, 5432), &Properties::new()),
            expected
        );
    }

    #[test]
    fn accepts_strategy_matches_recognition() {
        let provider = provider(MockDialect::ok(), 5);
        assert!(provider.accepts_strategy(None, STRATEGY_RANDOM));
        assert!(provider.accepts_strategy(Some(HostRole::Reader), STRATEGY_ROUND_ROBIN));
        assert!(!provider.accepts_strategy(None, "nope"));
    }

    #[test]
    fn unsupported_strategy_returns_configuration_error() {
        let provider = provider(MockDialect::ok(), 5);
        let hosts = vec![reader("reader-a", 5432)];
        let result =
            provider.get_host_spec_by_strategy(&hosts, None, "unknown", &Properties::new());
        assert!(matches!(result, Err(Error::Configuration(_))));
    }

    #[tokio::test]
    async fn failed_connect_leaves_pool_counts_unchanged() {
        let provider = provider(MockDialect::failing_create(), 5);
        let h = reader("reader-a", 5432);
        let props = Properties::new();

        let result = provider.connect(&h, &props).await;
        assert!(result.is_err());

        // The pool was created (get-or-create) but the failed create left no
        // objects in it: created == idle + checked_out == 0.
        let status = provider
            .pools
            .get(&pool_key("cluster-1", &h, &props))
            .unwrap()
            .status();
        assert_eq!(status.size, 0);
        assert_eq!(status.available, 0);
    }

    // ─── concurrency tests: shared provider across spawned tasks ─────────────

    // Concurrent checkouts from one shared provider respect the pool cap and
    // conserve connections. This proves that many tasks racing to check out from
    // the SAME host share a single pool, never exceed `max_per_reader`, all
    // succeed, and every connection is returned to idle once the tasks finish.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_checkouts_respect_cap_and_conserve() {
        use std::sync::Arc;

        const MAX: usize = 8;
        const TASKS: usize = 8;

        let provider = Arc::new(provider(MockDialect::ok(), MAX));
        let h = reader("reader-a", 5432);
        let props = Properties::new();

        // Spawn TASKS concurrent checkouts against the shared provider. Each task
        // holds its wrapper briefly (yielding so others make progress) then drops
        // it, returning the connection to the pool.
        let mut handles = Vec::with_capacity(TASKS);
        for _ in 0..TASKS {
            let provider = Arc::clone(&provider);
            let h = h.clone();
            let props = props.clone();
            handles.push(tokio::spawn(async move {
                let w = provider
                    .connect(&h, &props)
                    .await
                    .expect("concurrent checkout should succeed");
                // Hold the checkout briefly so tasks overlap.
                tokio::task::yield_now().await;
                tokio::task::yield_now().await;
                drop(w);
            }));
        }

        // All checkouts must complete successfully.
        for handle in handles {
            handle.await.expect("task should not panic");
        }

        // Exactly one pool entry — all checkouts to the same host shared it.
        assert_eq!(provider.pools.len(), 1);

        // Conservation: every connection returned to idle, and the pool never
        // grew past its cap.
        let status = provider
            .pool_status(&h, &props)
            .expect("pool exists after checkouts");
        assert_eq!(status.size, status.available);
        assert!(status.size <= MAX);
    }

    // An exhausted pool blocks a further checkout until a held connection is
    // returned. With `max_per_reader = 1`, holding the only connection forces a
    // second checkout to wait; dropping the first must unblock it. This proves
    // checkout blocking-until-return (the builder wires no checkout timeout).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn exhausted_pool_blocks_until_connection_returned() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::Duration;
        use tokio::time;

        let provider = Arc::new(provider(MockDialect::ok(), 1));
        let h = reader("reader-a", 5432);
        let props = Properties::new();

        // Check out the only connection and hold it.
        let held = provider
            .connect(&h, &props)
            .await
            .expect("first checkout should succeed");

        // The single slot is now checked out: created=1, idle=0.
        let status = provider.pool_status(&h, &props).expect("pool exists");
        assert_eq!(status.size, 1);
        assert_eq!(status.available, 0);
        assert_eq!(provider.pools.len(), 1);

        // Spawn a second checkout of the same host. It must block because the cap
        // is 1 and the only connection is held. The task flips `acquired` to true
        // only once `connect` returns.
        let acquired = Arc::new(AtomicBool::new(false));
        let handle = {
            let provider = Arc::clone(&provider);
            let acquired = Arc::clone(&acquired);
            let h = h.clone();
            let props = props.clone();
            tokio::spawn(async move {
                let w = provider
                    .connect(&h, &props)
                    .await
                    .expect("second checkout should eventually succeed");
                acquired.store(true, Ordering::SeqCst);
                w
            })
        };

        // While the first connection is held, the second checkout stays blocked.
        time::sleep(Duration::from_millis(200)).await;
        assert!(
            !acquired.load(Ordering::SeqCst),
            "second checkout must block while the only connection is held"
        );
        assert_eq!(provider.pools.len(), 1);

        // Return the first connection to the pool, unblocking the waiter.
        drop(held);

        // The blocked checkout now completes. A generous timeout guards against a
        // hung test if the unblock ever regresses.
        let second = time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("blocked checkout should complete after return")
            .expect("task should not panic");
        assert!(acquired.load(Ordering::SeqCst));

        // One shared pool throughout, and dropping the second checkout conserves.
        drop(second);
        assert_eq!(provider.pools.len(), 1);
    }

    // Property test: checkout conservation on the real provider.

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        // Checkout conservation.
        //
        // For any sequence of `connect` checkouts and `Drop`-returns against the real
        // provider, the deadpool `Status` invariant `size == available + held` holds
        // after every operation, where `size` is objects created, `available` is idle,
        // and `held` is the number of returned wrappers still alive (checked out).
        #[test]
        fn checkout_conservation(ops in prop::collection::vec(any::<bool>(), 0..40)) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .unwrap();
            rt.block_on(async {
                // A pool large enough that checkouts never block within a run.
                let provider = provider(MockDialect::ok(), 64);
                let h = reader("reader-a", 5432);
                let props = Properties::new();
                let key = pool_key("cluster-1", &h, &props);

                // Currently-held checkouts (dropping one returns it to the pool).
                let mut held: Vec<MockWrapper> = Vec::new();

                for op in ops {
                    if op || held.is_empty() {
                        // Check out one connection.
                        let w = provider.connect(&h, &props).await.expect("checkout");
                        held.push(w);
                    } else {
                        // Return one connection by dropping its wrapper.
                        held.pop();
                    }

                    // Conservation: created == idle + checked_out.
                    let status = provider.pools.get(&key).unwrap().status();
                    prop_assert_eq!(status.size, status.available + held.len());
                }

                // Draining all holds returns every object to idle. Only assert
                // once at least one checkout created the pool; an empty op
                // sequence never triggers a checkout, so no pool exists.
                held.clear();
                if let Some(entry) = provider.pools.get(&key) {
                    let status = entry.status();
                    prop_assert_eq!(status.size, status.available);
                }
                Ok(())
            })?;
        }

        // A failed `connect` leaves pool counts unchanged: the pool is created by
        // get-or-create, but the failed create leaves no objects in it.
        #[test]
        fn failed_connect_conserves_counts(attempts in 1usize..8) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .unwrap();
            rt.block_on(async {
                let provider = provider(MockDialect::failing_create(), 5);
                let h = reader("reader-a", 5432);
                let props = Properties::new();
                let key = pool_key("cluster-1", &h, &props);

                for _ in 0..attempts {
                    let result = provider.connect(&h, &props).await;
                    prop_assert!(result.is_err());
                    let status = provider.pools.get(&key).unwrap().status();
                    // No object ever materialized: created == idle == 0.
                    prop_assert_eq!(status.size, 0);
                    prop_assert_eq!(status.available, 0);
                }
                Ok(())
            })?;
        }
    }
}
