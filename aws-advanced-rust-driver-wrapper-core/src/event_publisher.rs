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
//!
//! Shared across all connections. Used for data access events, monitor stop events,
//! and other inter-component notifications.
//!
//! Full implementation in TICKET-026.

use std::any::Any;

/// Pub/sub event bus for cross-component communication.
///
/// In Java this is `EventPublisher` — components publish events and other
/// components subscribe to receive them. Used for monitor lifecycle events,
/// data access events, etc.
pub trait EventPublisher: Send + Sync {
    /// Publish an event. The event payload is type-erased for object safety.
    fn publish(&self, event_type: &str, payload: Box<dyn Any + Send + Sync>);

    /// Subscribe to events of a given type. Returns a subscription ID.
    fn subscribe(&self, event_type: &str, handler: Box<dyn Fn(&dyn Any) + Send + Sync>) -> u64;

    /// Unsubscribe by subscription ID.
    fn unsubscribe(&self, subscription_id: u64);
}
