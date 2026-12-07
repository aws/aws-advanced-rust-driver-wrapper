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

//! Monitor service — manages background monitors keyed by type and key.
//!
//! Provides lazy creation (run-if-absent), heartbeat-based stuck detection,
//! error recovery (optional recreation), and periodic cleanup of expired monitors.
//!
//! Subscribes to the [`EventPublisher`] to:
//! - Extend monitor expiration when their produced data is accessed ([`DataAccessEvent`](crate::events::DataAccessEvent)).
//! - Stop monitors on demand ([`MonitorStopEvent`](crate::events::MonitorStopEvent)).
//! - Propagate other events to monitors that opt in.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::thread;
use std::time::Duration;

use dashmap::DashMap;
use parking_lot::Mutex;

use crate::events::{DataClass, EventEnvelope, EventPublisher, EventSubscriber, EventType};
use crate::monitoring::MonitorState;
use crate::storage::SlidingExpirationCache;
use crate::storage::StateSnapshot;

use super::monitor::{Monitor, MonitorErrorResponse};

const DEFAULT_CLEANUP_INTERVAL: Duration = Duration::from_secs(60);

/// Global counter for generating unique subscriber IDs.
static SUBSCRIBER_ID_COUNTER: AtomicU64 = AtomicU64::new(1);

/// Identifies the class of monitor being targeted by a stop event.
///
/// Used as a type-safe discriminator in [`MonitorStopEvent`](crate::events::MonitorStopEvent) so subscribers
/// can filter events to only the monitor types they manage.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MonitorClass {
    ClusterTopologyMonitor,
}

/// Configuration for a registered monitor type.
pub struct MonitorTypeConfig {
    /// How long a monitor can be unused before being eligible for removal.
    pub expiration_timeout: Duration,

    /// Maximum time between updates before a monitor is considered stuck.
    pub inactive_timeout: Duration,

    /// Actions to take if the monitor is stuck or in an error state.
    pub error_responses: Vec<MonitorErrorResponse>,

    /// Optional data class for data this monitor produces in the StorageService.
    /// When data of this class is accessed, the monitor's expiration will be extended.
    pub produced_data_class: Option<DataClass>,
}

/// Default config supplier function type.
type DefaultConfigFn = fn() -> MonitorTypeConfig;

/// Factory function that creates a monitor instance.
///
/// Re-callable (`Fn`) so the service can recreate the monitor after errors.
/// Shared across threads via `Arc`.
pub type MonitorInitializer =
    Arc<dyn Fn(&MonitorInitContext) -> Result<Arc<dyn Monitor>, MonitorServiceError> + Send + Sync>;

/// Context provided to a [`MonitorInitializer`] when creating a new monitor.
pub struct MonitorInitContext {
    /// Weak because the container owns the monitor cache that owns this context.
    /// A strong handle here would keep the container alive for as long as the monitor lives.
    pub core_services: Option<Weak<crate::core_services_container::CoreServicesContainer>>,
    pub original_url: Option<String>,
    pub properties: Option<crate::properties::Properties>,
    pub database_dialect: Option<crate::database_dialect::DatabaseDialect>,
}

/// Error type for monitor service operations.
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum MonitorServiceError {
    #[error("monitor initialization failed: {0}")]
    InitializationFailed(String),

    #[error("monitor type not registered: {0}")]
    TypeNotRegistered(String),

    #[error("internal error: {0}")]
    Internal(String),
}

// ─── Internal types ───────────────────────────────────────────────────────────

#[derive(Clone)]
struct MonitorItem {
    monitor: Arc<dyn Monitor>,
    initializer: MonitorInitializer,
    init_context: Arc<MonitorInitContext>,
}

struct CacheContainer {
    config: MonitorTypeConfig,
    cache: SlidingExpirationCache<String, MonitorItem>,
}

// ─── Event subscriber ─────────────────────────────────────────────────────────

/// Lightweight subscriber registered with the [`EventPublisher`].
///
/// Holds a shared reference to the monitor caches so it can extend expirations,
/// stop monitors on demand, and propagate events — without requiring `MonitorService`
/// itself to be `'static`.
struct MonitorServiceSubscriber {
    id: u64,
    monitor_caches: Arc<DashMap<MonitorClass, CacheContainer>>,
}

impl EventSubscriber for MonitorServiceSubscriber {
    fn subscriber_id(&self) -> u64 {
        self.id
    }

    fn process_event(&self, event: &EventEnvelope) {
        match event {
            EventEnvelope::DataAccess(access_event) => {
                self.handle_data_access(access_event);
            }
            EventEnvelope::MonitorStop(stop_event) => {
                let monitor_type = stop_event.monitor_class();
                if let Some(container) = self.monitor_caches.get(&monitor_type)
                    && let Some(item) = container
                        .cache
                        .remove_and_get(&stop_event.key().to_string())
                {
                    item.monitor.stop();
                }
            }
            _ => {
                self.propagate_event(event);
            }
        }
    }
}

impl MonitorServiceSubscriber {
    /// Extend monitor expiration when its produced data is accessed.
    fn handle_data_access(&self, access_event: &crate::events::DataAccessEvent) {
        for container_ref in self.monitor_caches.iter() {
            let container = container_ref.value();
            let Some(produced) = &container.config.produced_data_class else {
                continue;
            };
            if *produced != access_event.data_class() {
                continue;
            }
            container.cache.extend_expiration(
                &access_event.key().to_string(),
                container.config.expiration_timeout,
            );
        }
    }

    /// Forward events to monitors that implement event processing.
    fn propagate_event(&self, event: &EventEnvelope) {
        for container_ref in self.monitor_caches.iter() {
            let entries = container_ref.value().cache.get_entries();
            for item in entries.values() {
                item.monitor.process_event(event);
            }
        }
    }
}

// ─── MonitorService ───────────────────────────────────────────────────────────

/// Manages background monitors keyed by (monitor_type, key).
///
/// Handles registration, lazy creation (run-if-absent), stuck detection via
/// heartbeat timeouts, error recovery, and periodic cleanup of expired monitors.
///
/// When constructed with an [`EventPublisher`] (via [`MonitorService::with_publisher`]),
/// subscribes to:
/// - [`DataAccessEvent`](crate::events::DataAccessEvent): extends monitor expiration when produced data is used.
/// - [`MonitorStopEvent`](crate::events::MonitorStopEvent): stops and removes a specific monitor on demand.
/// - Other events: propagated to monitors that opt into event processing.
pub struct MonitorService {
    monitor_caches: Arc<DashMap<MonitorClass, CacheContainer>>,
    default_configs: HashMap<MonitorClass, DefaultConfigFn>,
    stop: Arc<AtomicBool>,
    cleanup_handle: Mutex<Option<thread::JoinHandle<()>>>,
}

impl Default for MonitorService {
    fn default() -> Self {
        Self::new()
    }
}

impl MonitorService {
    pub fn new() -> Self {
        Self::build(DEFAULT_CLEANUP_INTERVAL, HashMap::new(), None)
    }

    pub fn with_publisher(publisher: &EventPublisher) -> Self {
        Self::build(DEFAULT_CLEANUP_INTERVAL, HashMap::new(), Some(publisher))
    }

    pub fn with_cleanup_interval(cleanup_interval: Duration) -> Self {
        Self::build(cleanup_interval, HashMap::new(), None)
    }

    pub fn with_defaults(default_configs: HashMap<MonitorClass, DefaultConfigFn>) -> Self {
        Self::build(DEFAULT_CLEANUP_INTERVAL, default_configs, None)
    }

    fn build(
        cleanup_interval: Duration,
        default_configs: HashMap<MonitorClass, DefaultConfigFn>,
        publisher: Option<&EventPublisher>,
    ) -> Self {
        let monitor_caches: Arc<DashMap<MonitorClass, CacheContainer>> = Arc::new(DashMap::new());
        let stop = Arc::new(AtomicBool::new(false));

        if let Some(pub_ref) = publisher {
            Self::subscribe_caches(&monitor_caches, pub_ref);
        }

        let cleanup_caches = monitor_caches.clone();
        let cleanup_stop = Arc::clone(&stop);

        let handle = thread::Builder::new()
            .name("monitor-service-cleanup".into())
            .spawn(move || {
                Self::cleanup_loop(cleanup_caches, cleanup_stop, cleanup_interval);
            })
            .expect("failed to spawn monitor-service-cleanup thread");

        Self {
            monitor_caches,
            default_configs,
            stop,
            cleanup_handle: Mutex::new(Some(handle)),
        }
    }

    /// Subscribe to the events of another publisher as well.
    ///
    /// The storage service publishes data-access events on its own publisher. Without
    /// this subscription reading cached data never renews the monitor that produces it.
    pub(crate) fn subscribe_to(&self, publisher: &EventPublisher) {
        Self::subscribe_caches(&self.monitor_caches, publisher);
    }

    fn subscribe_caches(
        monitor_caches: &Arc<DashMap<MonitorClass, CacheContainer>>,
        publisher: &EventPublisher,
    ) {
        let subscriber = MonitorServiceSubscriber {
            id: SUBSCRIBER_ID_COUNTER.fetch_add(1, Ordering::Relaxed),
            monitor_caches: Arc::clone(monitor_caches),
        };
        let event_types: HashSet<EventType> = [
            EventType::DataAccess,
            EventType::MonitorStop,
            EventType::MonitorReset,
        ]
        .into_iter()
        .collect();
        publisher.subscribe(subscriber, event_types);
    }

    /// Register a new monitor type. Must be called before `run_if_absent` for that type
    /// (unless a default config exists). No-op if already registered.
    pub fn register_monitor_type_if_absent(
        &self,
        monitor_type: MonitorClass,
        config: MonitorTypeConfig,
    ) {
        self.monitor_caches
            .entry(monitor_type)
            .or_insert_with(|| CacheContainer {
                cache: SlidingExpirationCache::with_dispose_func(|item: &MonitorItem| {
                    item.monitor.can_dispose()
                }),
                config,
            });
    }

    /// Get or create a monitor. If one exists at (type, key), renew its expiration
    /// and return it. Otherwise call `initializer` to create, start, and store it.
    ///
    /// If the type is not registered, falls back to `default_configs`. Fails only
    /// if neither explicit registration nor a default exists.
    pub fn run_if_absent(
        &self,
        monitor_type: MonitorClass,
        key: &str,
        init_context: MonitorInitContext,
        initializer: MonitorInitializer,
    ) -> Result<Arc<dyn Monitor>, MonitorServiceError> {
        self.ensure_type_registered(monitor_type)?;

        let container = self.monitor_caches.get(&monitor_type).unwrap();
        let ttl = container.config.expiration_timeout;
        let init_context = Arc::new(init_context);

        let result = container.cache.try_compute_if_absent(
            &key.to_string(),
            || {
                let monitor_box = initializer(&init_context)?;
                let monitor: Arc<dyn Monitor> = monitor_box;
                monitor.start();

                Ok(MonitorItem {
                    monitor,
                    initializer: Arc::clone(&initializer),
                    init_context: Arc::clone(&init_context),
                })
            },
            ttl,
        )?;

        Ok(result.monitor)
    }

    /// Get the monitor at (type, key), if it exists.
    pub fn get(&self, monitor_type: MonitorClass, key: &str) -> Option<Arc<dyn Monitor>> {
        let container = self.monitor_caches.get(&monitor_type)?;
        let ttl = container.config.expiration_timeout;
        container
            .cache
            .get(&key.to_string(), ttl)
            .map(|item| item.monitor)
    }

    /// Remove the monitor at (type, key) without stopping it.
    pub fn remove(&self, monitor_type: MonitorClass, key: &str) -> Option<Arc<dyn Monitor>> {
        let container = self.monitor_caches.get(&monitor_type)?;
        container
            .cache
            .remove_and_get(&key.to_string())
            .map(|item| item.monitor)
    }

    /// Stop and remove the monitor at (type, key).
    pub fn stop_and_remove(&self, monitor_type: MonitorClass, key: &str) {
        if let Some(container) = self.monitor_caches.get(&monitor_type)
            && let Some(item) = container.cache.remove_and_get(&key.to_string())
        {
            item.monitor.stop();
        }
    }

    /// Stop and remove all monitors of the given type.
    pub fn stop_and_remove_monitors(&self, monitor_type: MonitorClass) {
        if let Some(container) = self.monitor_caches.get(&monitor_type) {
            let entries = container.cache.get_entries();
            for key in entries.keys() {
                if let Some(item) = container.cache.remove_and_get(key) {
                    item.monitor.stop();
                }
            }
        }
    }

    /// Stop and remove all monitors.
    pub fn stop_and_remove_all(&self) {
        let type_keys: Vec<MonitorClass> = self.monitor_caches.iter().map(|e| *e.key()).collect();
        for type_key in type_keys {
            self.stop_and_remove_monitors(type_key);
        }
    }

    /// Release all resources and shut down the cleanup thread.
    pub fn release_resources(&self) {
        self.stop.store(true, Ordering::SeqCst);
        self.stop_and_remove_all();

        if let Some(handle) = self.cleanup_handle.lock().take() {
            handle.thread().unpark();
            let _ = handle.join();
        }
    }

    /// Return a diagnostic snapshot of current state.
    pub fn snapshot_state(&self) -> Option<StateSnapshot> {
        let mut state = Vec::new();
        for container_ref in self.monitor_caches.iter() {
            let container = container_ref.value();
            if let Some(data_class) = &container.config.produced_data_class {
                let entries = container.cache.get_entries();
                for (key, item) in &entries {
                    state.push((
                        *data_class,
                        key.clone(),
                        format!("state={:?}", item.monitor.state()),
                    ));
                }
            }
        }
        if state.is_empty() { None } else { Some(state) }
    }

    // ─── Private helpers ──────────────────────────────────────────────────────

    fn ensure_type_registered(
        &self,
        monitor_type: MonitorClass,
    ) -> Result<(), MonitorServiceError> {
        if self.monitor_caches.contains_key(&monitor_type) {
            return Ok(());
        }

        let default_fn = self
            .default_configs
            .get(&monitor_type)
            .ok_or_else(|| MonitorServiceError::TypeNotRegistered(format!("{:?}", monitor_type)))?;

        self.monitor_caches.entry(monitor_type).or_insert_with(|| {
            let config = default_fn();
            CacheContainer {
                cache: SlidingExpirationCache::with_dispose_func(|item: &MonitorItem| {
                    item.monitor.can_dispose()
                }),
                config,
            }
        });

        Ok(())
    }

    // ─── Cleanup loop ─────────────────────────────────────────────────────────

    fn cleanup_loop(
        monitor_caches: Arc<DashMap<MonitorClass, CacheContainer>>,
        stop: Arc<AtomicBool>,
        interval: Duration,
    ) {
        while !stop.load(Ordering::SeqCst) {
            thread::park_timeout(interval);

            if stop.load(Ordering::SeqCst) {
                break;
            }

            Self::check_monitors(&monitor_caches);
        }
    }

    fn check_monitors(monitor_caches: &DashMap<MonitorClass, CacheContainer>) {
        for container_ref in monitor_caches.iter() {
            let container = container_ref.value();

            // Check all monitors for stopped/error/stuck/expired.
            let entries = container.cache.get_entries();

            for (key, item) in &entries {
                let state = item.monitor.state();

                // 1. Already stopped — conditionally remove.
                if state == MonitorState::Stopped {
                    if let Some(removed) = container
                        .cache
                        .remove_if(key, |i| i.monitor.state() == MonitorState::Stopped)
                    {
                        removed.monitor.stop();
                    }
                    continue;
                }

                // 2. Error state — conditionally remove and optionally recreate.
                if state == MonitorState::Error {
                    if let Some(removed) = container
                        .cache
                        .remove_if(key, |i| i.monitor.state() == MonitorState::Error)
                    {
                        log::debug!("[MonitorService] removed errored monitor: key={}", key);
                        Self::handle_monitor_error(container, key, &removed);
                    }
                    continue;
                }

                // 3. Stuck — no heartbeat within inactive_timeout.
                let inactive_timeout = container.config.inactive_timeout;
                if item.monitor.last_activity().elapsed() > inactive_timeout {
                    if let Some(removed) = container.cache.remove_if(key, |i| {
                        i.monitor.last_activity().elapsed() > inactive_timeout
                    }) {
                        log::debug!(
                            "[MonitorService] monitor stuck (no heartbeat for {:?}): key={}",
                            inactive_timeout,
                            key
                        );
                        Self::handle_monitor_error(container, key, &removed);
                    }
                    continue;
                }

                // 4. Expired — remove if can_dispose() allows it, and stop the monitor.
                if let Some(removed) = container
                    .cache
                    .remove_expired_if(key, |i| i.monitor.can_dispose())
                {
                    log::debug!("[MonitorService] removed expired monitor: key={}", key);
                    removed.monitor.stop();
                }
            }
        }
    }

    fn handle_monitor_error(container: &CacheContainer, key: &str, monitor_item: &MonitorItem) {
        monitor_item.monitor.stop();

        let should_recreate = container
            .config
            .error_responses
            .contains(&MonitorErrorResponse::Recreate);

        if should_recreate {
            let initializer = monitor_item.initializer.clone();
            let init_context = monitor_item.init_context.clone();
            let ttl = container.config.expiration_timeout;

            let result: Result<MonitorItem, MonitorServiceError> =
                container.cache.try_compute_if_absent(
                    &key.to_string(),
                    || {
                        let new_monitor_box = initializer(&init_context)?;
                        let new_monitor: Arc<dyn Monitor> = new_monitor_box;
                        new_monitor.start();
                        log::debug!("[MonitorService] recreated monitor for key={}", key);

                        Ok(MonitorItem {
                            monitor: new_monitor,
                            initializer,
                            init_context,
                        })
                    },
                    ttl,
                );

            if let Err(e) = result {
                log::warn!(
                    "[MonitorService] failed to recreate monitor for key={}: {}",
                    key,
                    e
                );
            }
        }
    }
}

/// Whether `Drop` may join the cleanup thread: only when the current thread is
/// not the cleanup thread itself. Joining the current thread is a self-join
/// (`EDEADLK`). Extracted as a pure function so the decision is unit-testable
/// without having to drive a drop onto the real cleanup thread.
fn may_join_cleanup_thread(current: std::thread::ThreadId, cleanup: std::thread::ThreadId) -> bool {
    current != cleanup
}

impl Drop for MonitorService {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        self.stop_and_remove_all();
        if let Some(handle) = self.cleanup_handle.lock().take() {
            handle.thread().unpark();
            // A monitor in the cache transitively holds an Arc to the services
            // container that owns this MonitorService. If the cleanup thread
            // disposes the last such monitor, it releases the final Arc and this
            // Drop runs ON the cleanup thread — joining the handle would then be a
            // self-join (EDEADLK). Skip the join in that case; `stop` is already
            // set, so the thread unwinds on its own once Drop returns.
            if may_join_cleanup_thread(std::thread::current().id(), handle.thread().id()) {
                let _ = handle.join();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
    use std::time::{Duration, Instant};

    use parking_lot::Mutex as PLMutex;

    // ─── NoOpMonitor ──────────────────────────────────────────────────────────

    /// Shared handle to control a NoOpMonitor's state from outside.
    #[derive(Clone)]
    struct MonitorHandle {
        /// 0=Stopped, 1=Running, 2=Error
        state: Arc<AtomicU8>,
        last_activity: Arc<PLMutex<Instant>>,
        stopped: Arc<AtomicBool>,
    }

    impl MonitorHandle {
        fn new() -> Self {
            Self {
                state: Arc::new(AtomicU8::new(0)),
                last_activity: Arc::new(PLMutex::new(Instant::now())),
                stopped: Arc::new(AtomicBool::new(false)),
            }
        }

        fn set_state(&self, state: MonitorState) {
            let val = match state {
                MonitorState::Stopped => 0,
                MonitorState::Running => 1,
                MonitorState::Error => 2,
            };
            self.state.store(val, Ordering::SeqCst);
        }

        fn set_last_activity(&self, instant: Instant) {
            *self.last_activity.lock() = instant;
        }

        fn is_stopped(&self) -> bool {
            self.stopped.load(Ordering::SeqCst)
        }
    }

    struct NoOpMonitor {
        handle: MonitorHandle,
    }

    impl NoOpMonitor {
        fn new(handle: MonitorHandle) -> Self {
            Self { handle }
        }
    }

    impl Monitor for NoOpMonitor {
        fn start(&self) {
            self.handle.state.store(1, Ordering::SeqCst);
        }

        fn stop(&self) {
            self.handle.state.store(0, Ordering::SeqCst);
            self.handle.stopped.store(true, Ordering::SeqCst);
        }

        fn close(&self) {}

        fn last_activity(&self) -> Instant {
            *self.handle.last_activity.lock()
        }

        fn state(&self) -> MonitorState {
            match self.handle.state.load(Ordering::SeqCst) {
                1 => MonitorState::Running,
                2 => MonitorState::Error,
                _ => MonitorState::Stopped,
            }
        }

        fn can_dispose(&self) -> bool {
            true
        }

        fn as_any_arc(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
            self
        }
    }

    // ─── Helpers ──────────────────────────────────────────────────────────────

    const MONITOR_TYPE: MonitorClass = MonitorClass::ClusterTopologyMonitor;

    fn long_duration() -> Duration {
        Duration::from_secs(60)
    }

    fn make_config(
        expiration: Duration,
        inactive: Duration,
        responses: Vec<MonitorErrorResponse>,
    ) -> MonitorTypeConfig {
        MonitorTypeConfig {
            expiration_timeout: expiration,
            inactive_timeout: inactive,
            error_responses: responses,
            produced_data_class: None,
        }
    }

    fn make_init_context() -> MonitorInitContext {
        MonitorInitContext {
            core_services: None,
            original_url: None,
            properties: None,
            database_dialect: None,
        }
    }

    fn make_initializer_with_handle(handle: MonitorHandle) -> MonitorInitializer {
        Arc::new(move |_ctx: &MonitorInitContext| {
            Ok(Arc::new(NoOpMonitor::new(handle.clone())) as Arc<dyn Monitor>)
        })
    }

    /// Create a MonitorService with a very long cleanup interval (effectively disabled).
    fn make_service() -> MonitorService {
        MonitorService::with_cleanup_interval(Duration::from_secs(3600))
    }

    // ─── Tests ────────────────────────────────────────────────────────────────

    /// A data-access event published on a second publisher, as the storage service does
    /// when cached topology is read, must keep the producing monitor from expiring.
    #[test]
    fn test_data_access_on_subscribed_publisher_renews_monitor() {
        let service = make_service();
        let storage_publisher = EventPublisher::with_message_interval(Duration::from_millis(10));
        service.subscribe_to(&storage_publisher);
        service.register_monitor_type_if_absent(
            MONITOR_TYPE,
            MonitorTypeConfig {
                produced_data_class: Some(DataClass::ClusterTopology),
                ..make_config(
                    Duration::from_millis(300),
                    long_duration(),
                    vec![MonitorErrorResponse::Recreate],
                )
            },
        );
        let handle = MonitorHandle::new();
        service
            .run_if_absent(
                MONITOR_TYPE,
                "cluster-a",
                make_init_context(),
                make_initializer_with_handle(handle.clone()),
            )
            .unwrap();

        thread::sleep(Duration::from_millis(200));
        storage_publisher.publish(crate::events::DataAccessEvent::new(
            DataClass::ClusterTopology,
            "cluster-a",
        ));
        // Flush the batched event before the original expiration passes.
        storage_publisher.release_resources();
        thread::sleep(Duration::from_millis(200));

        MonitorService::check_monitors(&service.monitor_caches);
        assert!(
            !handle.is_stopped(),
            "monitor expired although its data was read"
        );
    }

    #[test]
    fn test_monitor_error_recreated() {
        let service = make_service();
        service.register_monitor_type_if_absent(
            MONITOR_TYPE,
            make_config(
                long_duration(),
                long_duration(),
                vec![MonitorErrorResponse::Recreate],
            ),
        );

        let handle = MonitorHandle::new();
        let monitor = service
            .run_if_absent(
                MONITOR_TYPE,
                "key1",
                make_init_context(),
                make_initializer_with_handle(handle.clone()),
            )
            .unwrap();

        assert_eq!(monitor.state(), MonitorState::Running);

        // Simulate error state.
        handle.set_state(MonitorState::Error);
        assert_eq!(monitor.state(), MonitorState::Error);

        // Run cleanup check — should detect error, stop, and recreate.
        MonitorService::check_monitors(&service.monitor_caches);

        // Original monitor should be stopped.
        assert!(handle.is_stopped());

        // A new monitor should exist at the same key.
        let new_monitor = service.get(MONITOR_TYPE, "key1");
        assert!(new_monitor.is_some());
        let new_monitor = new_monitor.unwrap();
        assert_eq!(new_monitor.state(), MonitorState::Running);
    }

    #[test]
    fn test_monitor_stuck_recreated() {
        let service = make_service();
        service.register_monitor_type_if_absent(
            MONITOR_TYPE,
            make_config(
                long_duration(),
                Duration::from_nanos(1), // heartbeat times out immediately
                vec![MonitorErrorResponse::Recreate],
            ),
        );

        let handle = MonitorHandle::new();
        let monitor = service
            .run_if_absent(
                MONITOR_TYPE,
                "key1",
                make_init_context(),
                make_initializer_with_handle(handle.clone()),
            )
            .unwrap();

        assert_eq!(monitor.state(), MonitorState::Running);

        // Set last_activity far in the past to simulate stuck.
        handle.set_last_activity(Instant::now() - Duration::from_secs(120));

        // Run cleanup check — should detect stuck, stop, and recreate.
        MonitorService::check_monitors(&service.monitor_caches);

        // Original monitor should be stopped.
        assert!(handle.is_stopped());

        // A new monitor should exist at the same key.
        let new_monitor = service.get(MONITOR_TYPE, "key1");
        assert!(new_monitor.is_some());
        assert_eq!(new_monitor.unwrap().state(), MonitorState::Running);
    }

    #[test]
    fn test_monitor_expired() {
        let service = make_service();
        service.register_monitor_type_if_absent(
            MONITOR_TYPE,
            make_config(
                Duration::from_millis(50), // very short expiration
                long_duration(),
                vec![MonitorErrorResponse::Recreate], // should NOT recreate on expiration
            ),
        );

        let handle = MonitorHandle::new();
        let monitor = service
            .run_if_absent(
                MONITOR_TYPE,
                "key1",
                make_init_context(),
                make_initializer_with_handle(handle.clone()),
            )
            .unwrap();

        assert_eq!(monitor.state(), MonitorState::Running);

        // Wait for expiration.
        std::thread::sleep(Duration::from_millis(100));

        // Run cleanup check — should detect expiration, stop, and NOT recreate.
        MonitorService::check_monitors(&service.monitor_caches);

        // Original monitor should be stopped.
        assert!(handle.is_stopped());

        // Monitor should be removed, not recreated.
        assert!(service.get(MONITOR_TYPE, "key1").is_none());
    }

    #[test]
    fn test_remove_does_not_stop() {
        let service = make_service();
        service.register_monitor_type_if_absent(
            MONITOR_TYPE,
            make_config(long_duration(), long_duration(), vec![]),
        );

        let handle = MonitorHandle::new();
        let monitor = service
            .run_if_absent(
                MONITOR_TYPE,
                "key1",
                make_init_context(),
                make_initializer_with_handle(handle.clone()),
            )
            .unwrap();

        assert_eq!(monitor.state(), MonitorState::Running);

        let removed = service.remove(MONITOR_TYPE, "key1");
        assert!(removed.is_some());

        // Monitor should still be running — remove doesn't stop.
        assert_eq!(monitor.state(), MonitorState::Running);
        assert!(!handle.is_stopped());
    }

    #[test]
    fn test_stop_and_remove() {
        let service = make_service();
        service.register_monitor_type_if_absent(
            MONITOR_TYPE,
            make_config(long_duration(), long_duration(), vec![]),
        );

        let handle = MonitorHandle::new();
        let _monitor = service
            .run_if_absent(
                MONITOR_TYPE,
                "key1",
                make_init_context(),
                make_initializer_with_handle(handle.clone()),
            )
            .unwrap();

        service.stop_and_remove(MONITOR_TYPE, "key1");

        // Monitor should be stopped and removed.
        assert!(handle.is_stopped());
        assert!(service.get(MONITOR_TYPE, "key1").is_none());
    }

    #[test]
    fn test_type_not_registered_error() {
        let service = make_service();
        let handle = MonitorHandle::new();

        let result = service.run_if_absent(
            MonitorClass::ClusterTopologyMonitor,
            "key1",
            make_init_context(),
            make_initializer_with_handle(handle),
        );

        assert!(matches!(
            result,
            Err(MonitorServiceError::TypeNotRegistered(_))
        ));
    }

    #[test]
    fn test_run_if_absent_returns_existing() {
        let service = make_service();
        service.register_monitor_type_if_absent(
            MONITOR_TYPE,
            make_config(long_duration(), long_duration(), vec![]),
        );

        let handle1 = MonitorHandle::new();
        let monitor1 = service
            .run_if_absent(
                MONITOR_TYPE,
                "key1",
                make_init_context(),
                make_initializer_with_handle(handle1.clone()),
            )
            .unwrap();

        // Second call with same key should return the existing monitor.
        let handle2 = MonitorHandle::new();
        let monitor2 = service
            .run_if_absent(
                MONITOR_TYPE,
                "key1",
                make_init_context(),
                make_initializer_with_handle(handle2.clone()),
            )
            .unwrap();

        // Same monitor returned, second initializer never called.
        assert_eq!(monitor1.state(), monitor2.state());
        assert_eq!(monitor1.state(), MonitorState::Running);
        // handle2's monitor was never created so it was never stopped
        assert!(!handle2.is_stopped());
    }

    /// The join guard: `Drop` must NOT join when it is running on the cleanup
    /// thread itself (that is a self-join → `EDEADLK`, which surfaced in CI as
    /// "failed to join thread: Resource deadlock avoided"), and MUST join when
    /// dropped from any other thread so the cleanup thread is reaped.
    #[test]
    fn join_guard_skips_self_and_allows_others() {
        let a = std::thread::current().id();
        let b = std::thread::spawn(|| std::thread::current().id())
            .join()
            .unwrap();

        // Same thread (the cleanup thread dropping itself): do not join.
        assert!(!may_join_cleanup_thread(a, a));
        // Different thread (the normal case): join to reap the cleanup thread.
        assert!(may_join_cleanup_thread(a, b));
    }

    /// A normal drop (from a thread other than the cleanup thread) must complete
    /// without panicking and reap the cleanup thread.
    #[test]
    fn normal_drop_completes_without_panic() {
        let service = make_service();
        let cleanup_id = service
            .cleanup_handle
            .lock()
            .as_ref()
            .expect("cleanup handle present")
            .thread()
            .id();
        // The dropping (test) thread is not the cleanup thread, so the join runs.
        assert_ne!(std::thread::current().id(), cleanup_id);
        drop(service); // must not hang or panic
    }
}
