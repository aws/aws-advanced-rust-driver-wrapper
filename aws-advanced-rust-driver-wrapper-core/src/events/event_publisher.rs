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

//! Event publisher — pub/sub event bus with batching support.
//!
//! Manages subscriber registration and event dispatch with support for
//! immediate (synchronous) delivery and periodic batched delivery via a
//! background flush thread.

use std::collections::HashSet;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use dashmap::DashMap;
use parking_lot::{Condvar, Mutex};

use super::event_envelope::{EventEnvelope, EventType};
use super::event_subscriber::EventSubscriber;
use super::event_trait::Event;

/// Default message interval: 30 seconds.
const DEFAULT_MESSAGE_INTERVAL: Duration = Duration::from_secs(30);

/// Internal state shared between the publisher and the background flush thread.
struct ThreadState {
    /// When true, the background thread should terminate after a final flush.
    shutdown: Mutex<bool>,
    /// Used for timed waits and shutdown notification.
    condvar: Condvar,
}

/// A subscriber entry stored in the subscriber map.
///
/// Uses `Arc<dyn EventSubscriber>` directly so a single subscriber can be
/// shared across multiple event type registrations without an extra
/// `Box<ArcSubscriber(Arc<...>)>` wrapper layer.
struct SubscriberEntry {
    id: u64,
    subscriber: Arc<dyn EventSubscriber>,
}

/// Pub/sub event bus with batching support.
///
/// Shared globally via `CoreServicesContainer` as a plain field, accessed
/// through `&'static` references. Manages subscriber registration and
/// event dispatch with support for immediate and periodic batched delivery.
///
/// # Thread safety
///
/// `EventPublisher` is `Send + Sync`. Multiple threads can concurrently call
/// `publish`, `subscribe`, and `unsubscribe` without data races.
pub struct EventPublisher {
    /// event_type -> list of subscribers for that type.
    subscriber_map: Arc<DashMap<EventType, Vec<SubscriberEntry>>>,

    /// Channel sender for batched event messages. The publishing thread owns the receiver.
    event_messages_tx: Sender<EventEnvelope>,

    /// Message interval duration (how often batched events are delivered).
    message_interval: Duration,

    /// Shared state for the background thread (shutdown signaling).
    thread_state: Arc<ThreadState>,

    /// Handle to the background publishing thread (for join on shutdown).
    publishing_thread: Mutex<Option<JoinHandle<()>>>,
}

impl EventPublisher {
    /// Construct with default 30-second message interval.
    /// Spawns the background publishing thread immediately.
    pub fn new() -> Self {
        Self::with_message_interval(DEFAULT_MESSAGE_INTERVAL)
    }

    /// Construct with a custom message interval.
    /// Spawns the background publishing thread immediately.
    pub fn with_message_interval(interval: Duration) -> Self {
        let subscriber_map = Arc::new(DashMap::new());
        let (event_messages_tx, event_messages_rx) = mpsc::channel();
        let thread_state = Arc::new(ThreadState {
            shutdown: Mutex::new(false),
            condvar: Condvar::new(),
        });

        let publishing_thread = Self::init_publishing_thread(
            Arc::clone(&subscriber_map),
            event_messages_rx,
            Arc::clone(&thread_state),
            interval,
        );

        Self {
            subscriber_map,
            event_messages_tx,
            message_interval: interval,
            thread_state,
            publishing_thread: Mutex::new(Some(publishing_thread)),
        }
    }

    /// Register a subscriber to receive events of the given types.
    ///
    /// Idempotent: re-registering the same subscriber ID for the same
    /// event type is a no-op.
    pub fn subscribe(
        &self,
        subscriber: impl EventSubscriber + 'static,
        event_types: HashSet<EventType>,
    ) {
        let id = subscriber.subscriber_id();

        // Arc lets us share one subscriber across multiple event type entries
        // without requiring Clone on the trait object.
        let subscriber_arc: Arc<dyn EventSubscriber> = Arc::new(subscriber);

        for event_type in event_types {
            let mut entry = self.subscriber_map.entry(event_type).or_default();
            let subscribers = entry.value_mut();

            // skip if this subscriber ID is already registered
            if subscribers.iter().any(|e| e.id == id) {
                continue;
            }

            subscribers.push(SubscriberEntry {
                id,
                subscriber: Arc::clone(&subscriber_arc),
            });
        }
    }

    /// Unsubscribe from the given event types by subscriber ID.
    pub fn unsubscribe(&self, subscriber_id: u64, event_types: HashSet<EventType>) {
        for event_type in &event_types {
            if let Some(mut entry) = self.subscriber_map.get_mut(event_type) {
                entry.value_mut().retain(|e| e.id != subscriber_id);

                // Clean up empty entries
                if entry.value().is_empty() {
                    // Must drop the mutable ref before removing
                    drop(entry);
                    self.subscriber_map.remove(event_type);
                }
            }
        }
    }

    /// Publish an event. Immediate events are delivered synchronously;
    /// batched events are sent to the flush thread via channel.
    pub fn publish(&self, event: impl Event + 'static) {
        let immediate = event.is_immediate_delivery();
        let envelope: EventEnvelope = event.into();

        if immediate {
            Self::deliver_event(&self.subscriber_map, &envelope);
        } else {
            // After shutdown the receiver is dropped (publishing thread has exited),
            // so send() returns Err — which we ignore. This naturally discards
            // post-shutdown batched events without needing a lock on the hot path.
            let _ = self.event_messages_tx.send(envelope);
        }
    }

    /// Signal the background thread to send remaining events and terminate.
    pub fn release_resources(&self) {
        // Signal shutdown
        {
            let mut shutdown = self.thread_state.shutdown.lock();
            if *shutdown {
                // Already shut down — idempotent
                return;
            }
            *shutdown = true;
        }

        // Wake the background thread so it can do a final send and exit
        self.thread_state.condvar.notify_one();

        // Join the background thread
        let handle = self.publishing_thread.lock().take();
        if let Some(handle) = handle {
            if let Err(e) = handle.join() {
                log::warn!("Background publishing thread panicked: {:?}", e);
            }
        }
    }

    /// Returns the configured message interval.
    pub fn message_interval(&self) -> Duration {
        self.message_interval
    }

    /// Initialize the background publishing thread.
    fn init_publishing_thread(
        subscriber_map: Arc<DashMap<EventType, Vec<SubscriberEntry>>>,
        event_messages_rx: Receiver<EventEnvelope>,
        thread_state: Arc<ThreadState>,
        interval: Duration,
    ) -> JoinHandle<()> {
        thread::Builder::new()
            .name("event-publisher".to_string())
            .spawn(move || {
                Self::publishing_loop(&subscriber_map, &event_messages_rx, &thread_state, interval);
            })
            .expect("failed to spawn event publisher thread")
    }

    /// Main loop for the background publishing thread.
    fn publishing_loop(
        subscriber_map: &DashMap<EventType, Vec<SubscriberEntry>>,
        event_messages_rx: &Receiver<EventEnvelope>,
        thread_state: &ThreadState,
        interval: Duration,
    ) {
        loop {
            // Wait for the message interval or a shutdown signal
            let mut shutdown = thread_state.shutdown.lock();
            thread_state.condvar.wait_for(&mut shutdown, interval);

            let is_shutdown = *shutdown;
            drop(shutdown);

            // Drain the channel and deliver
            Self::send_messages(subscriber_map, event_messages_rx);

            if is_shutdown {
                break;
            }
        }
    }

    /// Drain the channel receiver and deliver all pending events to subscribers.
    /// Uses a `HashSet` to deduplicate events within a single delivery cycle.
    fn send_messages(
        subscriber_map: &DashMap<EventType, Vec<SubscriberEntry>>,
        event_messages_rx: &Receiver<EventEnvelope>,
    ) {
        let mut events = HashSet::new();
        while let Ok(envelope) = event_messages_rx.try_recv() {
            events.insert(envelope);
        }

        for envelope in &events {
            Self::deliver_event(subscriber_map, envelope);
        }
    }

    /// Deliver an event to all subscribers registered for its event type.
    /// Wraps each subscriber call in `catch_unwind` to isolate panics.
    fn deliver_event(
        subscriber_map: &DashMap<EventType, Vec<SubscriberEntry>>,
        envelope: &EventEnvelope,
    ) {
        let event_type = envelope.event_type();

        if let Some(subscribers) = subscriber_map.get(&event_type) {
            for entry in subscribers.value().iter() {
                let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
                    entry.subscriber.process_event(envelope);
                }));

                if let Err(e) = result {
                    log::warn!(
                        "Subscriber {} panicked while processing event '{:?}': {:?}",
                        entry.id,
                        event_type,
                        e
                    );
                }
            }
        }
    }
}

impl Default for EventPublisher {
    fn default() -> Self {
        Self::new()
    }
}

// Static assertion: EventPublisher must be Send + Sync
const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<EventPublisher>();
};

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;
    use std::time::Duration;

    use parking_lot::Mutex;

    use super::super::data_access_event::{DataAccessEvent, DataClass};
    use super::*;

    /// Test subscriber that records all events it receives.
    struct TestSubscriber {
        id: u64,
        received: Arc<Mutex<Vec<EventEnvelope>>>,
    }

    impl TestSubscriber {
        fn new(id: u64) -> (Self, Arc<Mutex<Vec<EventEnvelope>>>) {
            let received = Arc::new(Mutex::new(Vec::new()));
            let subscriber = Self {
                id,
                received: Arc::clone(&received),
            };
            (subscriber, received)
        }
    }

    impl EventSubscriber for TestSubscriber {
        fn subscriber_id(&self) -> u64 {
            self.id
        }

        fn process_event(&self, event: &EventEnvelope) {
            self.received.lock().push(event.clone());
        }
    }

    #[test]
    fn new_creates_publisher_with_30s_interval() {
        let publisher = EventPublisher::new();
        assert_eq!(publisher.message_interval(), Duration::from_secs(30));
        publisher.release_resources();
    }

    #[test]
    fn with_message_interval_stores_custom_interval() {
        let interval = Duration::from_millis(500);
        let publisher = EventPublisher::with_message_interval(interval);
        assert_eq!(publisher.message_interval(), interval);
        publisher.release_resources();
    }

    #[test]
    fn unsubscribe_non_existent_id_is_noop() {
        let publisher = EventPublisher::with_message_interval(Duration::from_millis(10));
        let event_types: HashSet<EventType> = [EventType::DataAccess].into_iter().collect();

        // Unsubscribing an ID that was never registered should not panic or error
        publisher.unsubscribe(9999, event_types);
        publisher.release_resources();
    }

    #[test]
    fn empty_batch_flush_is_noop() {
        let publisher = EventPublisher::with_message_interval(Duration::from_millis(10));
        let event_types: HashSet<EventType> = [EventType::DataAccess].into_iter().collect();

        let (sub, received) = TestSubscriber::new(1);
        publisher.subscribe(sub, event_types);

        // No events published — release_resources triggers a final flush on empty batch
        publisher.release_resources();

        let events = received.lock();
        assert_eq!(
            events.len(),
            0,
            "Subscriber should receive 0 events when no events were published"
        );
    }

    #[test]
    fn event_publisher_is_send_and_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<EventPublisher>();
    }

    #[test]
    fn background_thread_flushes_on_interval() {
        let publisher = EventPublisher::with_message_interval(Duration::from_millis(50));

        let (sub, received) = TestSubscriber::new(1);
        let event_types: HashSet<EventType> = [EventType::DataAccess].into_iter().collect();
        publisher.subscribe(sub, event_types);

        // Publish a batched event
        publisher.publish(DataAccessEvent::new(DataClass::ClusterTopology, "key1"));

        // Sleep longer than the flush interval to allow background thread to flush
        std::thread::sleep(Duration::from_millis(150));

        let events = received.lock();
        assert_eq!(
            events.len(),
            1,
            "Background thread should have flushed the batched event"
        );
        assert_eq!(
            events[0],
            EventEnvelope::DataAccess(DataAccessEvent::new(DataClass::ClusterTopology, "key1"))
        );

        drop(events);
        publisher.release_resources();
    }

    #[test]
    fn concurrent_publish_from_multiple_threads() {
        let publisher = Arc::new(EventPublisher::with_message_interval(Duration::from_secs(
            60,
        )));

        let (sub, received) = TestSubscriber::new(1);
        let event_types: HashSet<EventType> = [EventType::DataAccess].into_iter().collect();
        publisher.subscribe(sub, event_types);

        let num_threads = 8;
        let events_per_thread = 10;

        // Use scoped threads to publish unique events concurrently
        std::thread::scope(|s| {
            for thread_idx in 0..num_threads {
                let pub_ref = &publisher;
                s.spawn(move || {
                    for event_idx in 0..events_per_thread {
                        let key = format!("thread_{}_event_{}", thread_idx, event_idx);
                        pub_ref.publish(DataAccessEvent::new(DataClass::CustomEndpointInfo, &key));
                    }
                });
            }
        });

        // All events are batched; trigger flush via release_resources
        publisher.release_resources();

        let events = received.lock();
        let total_expected = num_threads * events_per_thread;
        assert_eq!(
            events.len(),
            total_expected,
            "All {} unique events from {} threads should be delivered",
            total_expected,
            num_threads
        );

        // Verify uniqueness: all events should be distinct
        let unique: HashSet<&EventEnvelope> = events.iter().collect();
        assert_eq!(
            unique.len(),
            total_expected,
            "All delivered events should be unique"
        );
    }

    #[test]
    fn concurrent_subscribe_unsubscribe_publish() {
        let publisher = Arc::new(EventPublisher::with_message_interval(
            Duration::from_millis(50),
        ));

        // This test verifies no panics or data races occur under concurrent
        // subscribe, unsubscribe, and publish operations.
        std::thread::scope(|s| {
            let pub_ref = &publisher;

            // Threads that subscribe
            for i in 0..4 {
                s.spawn(move || {
                    let (sub, _received) = TestSubscriber::new(100 + i);
                    let event_types: HashSet<EventType> =
                        [EventType::DataAccess].into_iter().collect();
                    pub_ref.subscribe(sub, event_types);
                });
            }

            // Threads that unsubscribe
            for i in 0..4 {
                s.spawn(move || {
                    let event_types: HashSet<EventType> =
                        [EventType::DataAccess].into_iter().collect();
                    pub_ref.unsubscribe(100 + i, event_types);
                });
            }

            // Threads that publish
            for i in 0..4 {
                s.spawn(move || {
                    for j in 0..10 {
                        let key = format!("race_{}_{}", i, j);
                        pub_ref.publish(DataAccessEvent::new(DataClass::TokenInfo, &key));
                    }
                });
            }
        });

        // If we reach here without a panic, the test passes
        publisher.release_resources();
    }

    #[test]
    fn release_resources_joins_thread_within_bounded_time() {
        let publisher = EventPublisher::with_message_interval(Duration::from_millis(50));

        // Publish some events to ensure the background thread has work
        publisher.publish(DataAccessEvent::new(DataClass::ClusterTopology, "key1"));
        publisher.publish(DataAccessEvent::new(DataClass::ClusterTopology, "key2"));

        let start = std::time::Instant::now();
        publisher.release_resources();
        let elapsed = start.elapsed();

        // Should complete well within 2 seconds for a 50ms interval publisher
        assert!(
            elapsed < Duration::from_secs(2),
            "release_resources should join the thread within 2 seconds, took {:?}",
            elapsed
        );
    }

    #[test]
    fn thread_spawned_immediately_on_construction() {
        let publisher = EventPublisher::with_message_interval(Duration::from_millis(50));

        let (sub, received) = TestSubscriber::new(1);
        let event_types: HashSet<EventType> = [EventType::DataAccess].into_iter().collect();
        publisher.subscribe(sub, event_types);

        // Publish a batched event immediately after construction
        publisher.publish(DataAccessEvent::new(DataClass::CustomEndpointInfo, "check"));

        // Sleep slightly past the flush interval — the background thread should
        // already be running and flush without any explicit trigger
        std::thread::sleep(Duration::from_millis(150));

        let events = received.lock();
        assert!(
            !events.is_empty(),
            "Background thread should have been spawned at construction time and flushed events"
        );

        drop(events);
        publisher.release_resources();
    }
}

#[cfg(test)]
mod proptests {
    use std::collections::HashSet;
    use std::hash::{DefaultHasher, Hash, Hasher};
    use std::sync::Arc;
    use std::time::Duration;

    use parking_lot::Mutex;
    use proptest::prelude::*;

    use super::*;
    use crate::events::data_access_event::{DataAccessEvent, DataClass};
    use crate::events::event_envelope::EventType;
    use crate::events::event_trait::Event;
    use crate::events::monitor_reset_event::MonitorResetEvent;
    use crate::events::monitor_stop_event::{MonitorClass, MonitorStopEvent};

    /// Test subscriber that records all events it receives.
    struct TestSubscriber {
        id: u64,
        received: Arc<Mutex<Vec<EventEnvelope>>>,
    }

    impl TestSubscriber {
        fn new(id: u64) -> (Self, Arc<Mutex<Vec<EventEnvelope>>>) {
            let received = Arc::new(Mutex::new(Vec::new()));
            let subscriber = Self {
                id,
                received: Arc::clone(&received),
            };
            (subscriber, received)
        }
    }

    impl EventSubscriber for TestSubscriber {
        fn subscriber_id(&self) -> u64 {
            self.id
        }

        fn process_event(&self, event: &EventEnvelope) {
            self.received.lock().push(event.clone());
        }
    }

    // --- Strategies ---

    /// Generate a non-empty string suitable for event fields.
    fn arb_field() -> impl Strategy<Value = String> {
        "[a-zA-Z0-9_]{1,20}"
    }

    /// Generate a HashSet of endpoint strings.
    fn arb_endpoints() -> impl Strategy<Value = HashSet<String>> {
        proptest::collection::hash_set(arb_field(), 0..=5)
    }

    /// Generate an arbitrary DataClass variant.
    fn arb_data_class() -> impl Strategy<Value = DataClass> {
        prop_oneof![
            Just(DataClass::CustomEndpointInfo),
            Just(DataClass::TokenInfo),
            Just(DataClass::Secret),
            Just(DataClass::LimitlessRouters),
            Just(DataClass::BlueGreenStatus),
            Just(DataClass::ClusterTopology),
        ]
    }

    /// Generate an arbitrary MonitorClass variant.
    fn arb_monitor_class() -> impl Strategy<Value = MonitorClass> {
        prop_oneof![Just(MonitorClass::ClusterTopologyMonitor),]
    }

    /// Generate an arbitrary DataAccessEvent.
    fn arb_data_access_event() -> impl Strategy<Value = DataAccessEvent> {
        (arb_data_class(), arb_field()).prop_map(|(dc, k)| DataAccessEvent::new(dc, k))
    }

    /// Generate an arbitrary MonitorStopEvent.
    fn arb_monitor_stop_event() -> impl Strategy<Value = MonitorStopEvent> {
        (arb_monitor_class(), arb_field()).prop_map(|(mc, k)| MonitorStopEvent::new(mc, k))
    }

    /// Generate an arbitrary MonitorResetEvent.
    fn arb_monitor_reset_event() -> impl Strategy<Value = MonitorResetEvent> {
        (arb_field(), arb_endpoints()).prop_map(|(cid, eps)| MonitorResetEvent::new(cid, eps))
    }

    /// Generate an arbitrary EventEnvelope.
    fn arb_event_envelope() -> impl Strategy<Value = EventEnvelope> {
        prop_oneof![
            arb_data_access_event().prop_map(EventEnvelope::DataAccess),
            arb_monitor_stop_event().prop_map(EventEnvelope::MonitorStop),
            arb_monitor_reset_event().prop_map(EventEnvelope::MonitorReset),
        ]
    }

    /// Generate an arbitrary immediate event (MonitorStop or MonitorReset).
    fn arb_immediate_event_envelope() -> impl Strategy<Value = EventEnvelope> {
        prop_oneof![
            arb_monitor_stop_event().prop_map(EventEnvelope::MonitorStop),
            arb_monitor_reset_event().prop_map(EventEnvelope::MonitorReset),
        ]
    }

    /// Helper to compute hash of a value.
    fn compute_hash<T: Hash>(value: &T) -> u64 {
        let mut hasher = DefaultHasher::new();
        value.hash(&mut hasher);
        hasher.finish()
    }

    /// Create an EventPublisher with a very short message interval for testing.
    fn test_publisher() -> EventPublisher {
        EventPublisher::with_message_interval(Duration::from_millis(10))
    }

    /// Helper to publish an EventEnvelope through the publisher by extracting the inner event.
    #[allow(unreachable_patterns)]
    fn publish_envelope(publisher: &EventPublisher, envelope: &EventEnvelope) {
        match envelope.clone() {
            EventEnvelope::DataAccess(e) => publisher.publish(e),
            EventEnvelope::MonitorStop(e) => publisher.publish(e),
            EventEnvelope::MonitorReset(e) => publisher.publish(e),
            _ => unreachable!(),
        }
    }

    // --- Pure data property tests (Properties 1-3) ---

    proptest! {
        #[test]
        fn prop_event_envelope_routing_invariants(envelope in arb_event_envelope()) {
            #[allow(unreachable_patterns)]
            match &envelope {
                EventEnvelope::DataAccess(_) => {
                    prop_assert_eq!(envelope.event_type(), EventType::DataAccess);
                    prop_assert!(!envelope.is_immediate_delivery());
                }
                EventEnvelope::MonitorStop(_) => {
                    prop_assert_eq!(envelope.event_type(), EventType::MonitorStop);
                    prop_assert!(envelope.is_immediate_delivery());
                }
                EventEnvelope::MonitorReset(_) => {
                    prop_assert_eq!(envelope.event_type(), EventType::MonitorReset);
                    prop_assert!(envelope.is_immediate_delivery());
                }
                _ => {
                    prop_assert!(false, "unexpected EventEnvelope variant");
                }
            }
        }

        #[test]
        fn prop_event_field_round_trip(
            dc in arb_data_class(),
            dk in arb_field(),
            mc in arb_monitor_class(),
            mk in arb_field(),
            cid in arb_field(),
            eps in arb_endpoints(),
        ) {
            let da = DataAccessEvent::new(dc, dk.clone());
            prop_assert_eq!(da.data_class(), dc);
            prop_assert_eq!(da.key(), dk.as_str());
            prop_assert!(!da.is_immediate_delivery());

            let ms = MonitorStopEvent::new(mc, mk.clone());
            prop_assert_eq!(ms.monitor_class(), mc);
            prop_assert_eq!(ms.key(), mk.as_str());
            prop_assert!(ms.is_immediate_delivery());

            let mr = MonitorResetEvent::new(cid.clone(), eps.clone());
            prop_assert_eq!(mr.cluster_id(), cid.as_str());
            prop_assert_eq!(mr.endpoints(), &eps);
            prop_assert!(mr.is_immediate_delivery());
        }

        #[test]
        fn prop_eq_hash_clone_contract(envelope in arb_event_envelope()) {
            let cloned = envelope.clone();
            prop_assert_eq!(&envelope, &cloned);

            let h1 = compute_hash(&envelope);
            let h2 = compute_hash(&cloned);
            prop_assert_eq!(h1, h2);
        }
    }

    // --- Publisher property tests (Properties 4-11) ---

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop_subscribe_routes_to_all_n_subscribers(
            n in 1u64..=8u64,
            envelope in arb_event_envelope(),
        ) {
            let publisher = test_publisher();
            let event_types: HashSet<EventType> = [envelope.event_type()].into_iter().collect();

            let mut receivers = Vec::new();

            for i in 1..=n {
                let (sub, received) = TestSubscriber::new(i);
                publisher.subscribe(sub, event_types.clone());
                receivers.push(received);
            }

            publish_envelope(&publisher, &envelope);

            if !envelope.is_immediate_delivery() {
                publisher.release_resources();
            }

            for (i, received) in receivers.iter().enumerate() {
                let events = received.lock();
                prop_assert_eq!(
                    events.len(), 1,
                    "Subscriber {} should receive exactly 1 event, got {}",
                    i + 1, events.len()
                );
                prop_assert_eq!(&events[0], &envelope);
            }

            if envelope.is_immediate_delivery() {
                publisher.release_resources();
            }
        }

        #[test]
        fn prop_subscribe_idempotence(
            k in 1u32..=10u32,
            envelope in arb_event_envelope(),
        ) {
            let publisher = test_publisher();
            let event_types: HashSet<EventType> = [envelope.event_type()].into_iter().collect();

            let received = Arc::new(Mutex::new(Vec::new()));

            for _ in 0..k {
                let sub = TestSubscriber {
                    id: 42,
                    received: Arc::clone(&received),
                };
                publisher.subscribe(sub, event_types.clone());
            }

            publish_envelope(&publisher, &envelope);

            if !envelope.is_immediate_delivery() {
                publisher.release_resources();
            }

            let events = received.lock();
            prop_assert_eq!(
                events.len(), 1,
                "Subscriber should receive exactly 1 delivery regardless of K={} registrations, got {}",
                k, events.len()
            );

            if envelope.is_immediate_delivery() {
                publisher.release_resources();
            }
        }

        #[test]
        fn prop_unsubscribe_stops_delivery(envelope in arb_event_envelope()) {
            let publisher = test_publisher();
            let event_types: HashSet<EventType> = [envelope.event_type()].into_iter().collect();

            let (sub, received) = TestSubscriber::new(99);
            publisher.subscribe(sub, event_types.clone());

            publisher.unsubscribe(99, event_types);

            publish_envelope(&publisher, &envelope);

            if !envelope.is_immediate_delivery() {
                publisher.release_resources();
            }

            let events = received.lock();
            prop_assert_eq!(
                events.len(), 0,
                "Unsubscribed subscriber should receive 0 events, got {}",
                events.len()
            );

            if envelope.is_immediate_delivery() {
                publisher.release_resources();
            }
        }

        #[test]
        fn prop_immediate_delivery_is_synchronous(envelope in arb_immediate_event_envelope()) {
            let publisher = test_publisher();
            let event_types: HashSet<EventType> = [envelope.event_type()].into_iter().collect();

            let (sub, received) = TestSubscriber::new(1);
            publisher.subscribe(sub, event_types);

            publish_envelope(&publisher, &envelope);

            let events = received.lock();
            prop_assert_eq!(
                events.len(), 1,
                "Immediate event should be delivered synchronously, got {} events",
                events.len()
            );
            prop_assert_eq!(&events[0], &envelope);

            publisher.release_resources();
        }

        #[test]
        fn prop_immediate_events_bypass_batch_set(envelope in arb_immediate_event_envelope()) {
            let publisher = test_publisher();
            let event_types: HashSet<EventType> = [envelope.event_type()].into_iter().collect();

            let (sub, received) = TestSubscriber::new(1);
            publisher.subscribe(sub, event_types);

            publish_envelope(&publisher, &envelope);

            publisher.release_resources();

            let events = received.lock();
            prop_assert_eq!(
                events.len(), 1,
                "Immediate event should be delivered exactly once (not doubled by flush), got {}",
                events.len()
            );
        }

        #[test]
        fn prop_batch_flush_delivers_unique_events_exactly_once(
            events_vec in proptest::collection::vec(arb_data_access_event(), 1..=10),
        ) {
            let publisher = test_publisher();
            let event_types: HashSet<EventType> = [EventType::DataAccess].into_iter().collect();

            let (sub, received) = TestSubscriber::new(1);
            publisher.subscribe(sub, event_types);

            let expected_unique: HashSet<DataAccessEvent> = events_vec.iter().cloned().collect();

            for e in events_vec {
                publisher.publish(e);
            }

            publisher.release_resources();

            let delivered = received.lock();
            prop_assert_eq!(
                delivered.len(), expected_unique.len(),
                "Should deliver {} unique events, got {}",
                expected_unique.len(), delivered.len()
            );

            let delivered_set: HashSet<EventEnvelope> = delivered.iter().cloned().collect();
            for expected_event in &expected_unique {
                let envelope = EventEnvelope::DataAccess(expected_event.clone());
                prop_assert!(
                    delivered_set.contains(&envelope),
                    "Expected event {:?} not found in delivered set",
                    expected_event
                );
            }
        }

        #[test]
        fn prop_release_resources_flushes_pending_events(
            events_vec in proptest::collection::vec(arb_data_access_event(), 1..=10),
        ) {
            let publisher = test_publisher();
            let event_types: HashSet<EventType> = [EventType::DataAccess].into_iter().collect();

            let (sub, received) = TestSubscriber::new(1);
            publisher.subscribe(sub, event_types);

            let expected_unique: HashSet<DataAccessEvent> = events_vec.iter().cloned().collect();

            for e in events_vec {
                publisher.publish(e);
            }

            publisher.release_resources();

            let delivered = received.lock();
            prop_assert_eq!(
                delivered.len(), expected_unique.len(),
                "release_resources should flush all {} pending events, got {}",
                expected_unique.len(), delivered.len()
            );
        }

        #[test]
        fn prop_post_shutdown_behavior(
            immediate_envelope in arb_immediate_event_envelope(),
            batched_event in arb_data_access_event(),
        ) {
            let publisher = test_publisher();

            let all_types: HashSet<EventType> = [
                immediate_envelope.event_type(),
                EventType::DataAccess,
            ].into_iter().collect();

            let (sub, received) = TestSubscriber::new(1);
            publisher.subscribe(sub, all_types);

            publisher.release_resources();

            publish_envelope(&publisher, &immediate_envelope);

            publisher.publish(batched_event);

            let events = received.lock();
            prop_assert_eq!(
                events.len(), 1,
                "After shutdown: immediate should be delivered, batched discarded. Got {} events",
                events.len()
            );
            prop_assert_eq!(&events[0], &immediate_envelope);
        }
    }
}
