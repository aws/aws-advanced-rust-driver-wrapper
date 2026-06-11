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

//! Concrete event publisher implementation.
//!
//! Currently a no-op stub. Will be replaced with a real batching event publisher
//! in TICKET-026.

use std::collections::HashSet;

use super::event::Event;
use super::event_publisher::EventPublisher;
use super::event_subscriber::EventSubscriber;

/// Concrete event publisher implementation.
///
/// Currently a no-op stub — all operations are silent no-ops.
/// Will be replaced with a real batching publisher in TICKET-026.
pub struct EventPublisherImpl;

impl EventPublisherImpl {
    pub fn new() -> Self {
        Self
    }
}

impl Default for EventPublisherImpl {
    fn default() -> Self {
        Self::new()
    }
}

impl EventPublisher for EventPublisherImpl {
    fn subscribe(&self, _subscriber: Box<dyn EventSubscriber>, _event_types: HashSet<String>) {}

    fn unsubscribe(&self, _subscriber_id: u64, _event_types: HashSet<String>) {}

    fn publish(&self, _event: Box<dyn Event>) {}
}
