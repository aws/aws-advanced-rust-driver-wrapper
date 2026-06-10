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

//! Event publisher trait — pub/sub event bus for cross-component communication.

use std::collections::HashSet;

use super::event::Event;
use super::event_subscriber::EventSubscriber;

/// Pub/sub event bus for cross-component communication.
///
/// Shared globally via `Arc<dyn EventPublisher>`.
pub trait EventPublisher: Send + Sync {
    /// Register a subscriber to receive events of the given types.
    fn subscribe(&self, subscriber: Box<dyn EventSubscriber>, event_types: HashSet<String>);

    /// Unsubscribe from the given event types by subscriber ID.
    fn unsubscribe(&self, subscriber_id: u64, event_types: HashSet<String>);

    /// Publish an event to all subscribers registered for its type.
    /// Immediate-delivery events are delivered synchronously; others may be batched.
    fn publish(&self, event: Box<dyn Event>);
}
