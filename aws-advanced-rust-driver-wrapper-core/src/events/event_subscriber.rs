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

//! Event subscriber trait — interface for components that receive events.

use super::event::Event;

/// Trait for event subscribers.
///
/// Subscribers register for specific event types and receive callbacks
/// when those events are published.
pub trait EventSubscriber: Send + Sync {
    /// Unique identifier for this subscriber instance.
    fn subscriber_id(&self) -> u64;

    /// Process a received event.
    fn process_event(&self, event: &dyn Event);
}
