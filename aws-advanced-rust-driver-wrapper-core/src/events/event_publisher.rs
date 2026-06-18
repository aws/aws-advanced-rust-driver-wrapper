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

//! Event publisher — pub/sub event bus for cross-component communication.
//!
//! Currently a no-op stub. Will be replaced with a real batching event publisher
//! in TICKET-026.

use std::collections::HashSet;

use super::event::Event;
use super::event_subscriber::EventSubscriber;

/// Pub/sub event bus for cross-component communication.
///
/// Shared globally via `CoreServicesContainer`. Manages subscriber registration
/// and event dispatch.
///
/// Currently a no-op stub — all operations are silent no-ops.
/// Will be replaced with a real batching publisher in TICKET-026.
#[derive(Default)]
pub struct EventPublisher;

impl EventPublisher {
    pub fn new() -> Self {
        Self
    }

    /// Register a subscriber to receive events of the given types.
    pub fn subscribe(
        &self,
        _subscriber: impl EventSubscriber + 'static,
        _event_types: HashSet<String>,
    ) {
    }

    /// Unsubscribe from the given event types by subscriber ID.
    pub fn unsubscribe(&self, _subscriber_id: u64, _event_types: HashSet<String>) {}

    /// Publish an event to all subscribers registered for its type.
    /// Immediate-delivery events are delivered synchronously; others may be batched.
    pub fn publish(&self, _event: impl Event + 'static) {}
}
