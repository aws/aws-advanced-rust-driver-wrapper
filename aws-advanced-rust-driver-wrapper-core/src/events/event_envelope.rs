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

//! EventEnvelope — closed enum wrapping all concrete event types.
//!
//! This is the delivery type for the event bus. Subscribers receive
//! `&EventEnvelope` and pattern-match on the variant to extract the
//! concrete event data. No downcasting or `Any` usage needed.

use super::data_access_event::DataAccessEvent;
use super::event_trait::Event;
use super::monitor_reset_event::MonitorResetEvent;
use super::monitor_stop_event::MonitorStopEvent;

/// Discriminant identifying an event variant without the payload.
///
/// Used as the routing key in the subscriber map. Subscribers register
/// for one or more `EventType` values to receive only relevant events.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EventType {
    DataAccess,
    MonitorStop,
    MonitorReset,
}

/// Enum of all event types flowing through the publisher.
///
/// Used for:
/// - Routing (via `event_type()`)
/// - Delivery (subscribers receive `&EventEnvelope`)
/// - Batch deduplication (derives `Eq`/`Hash`)
///
/// Marked `#[non_exhaustive]` so new event variants can be added in the
/// future without breaking downstream match sites (subscribers must always
/// include a wildcard arm).
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum EventEnvelope {
    DataAccess(DataAccessEvent),
    MonitorStop(MonitorStopEvent),
    MonitorReset(MonitorResetEvent),
}

impl EventEnvelope {
    /// The event type used for routing to subscribers.
    pub fn event_type(&self) -> EventType {
        match self {
            Self::DataAccess(_) => EventType::DataAccess,
            Self::MonitorStop(_) => EventType::MonitorStop,
            Self::MonitorReset(_) => EventType::MonitorReset,
        }
    }

    /// Whether this event requires immediate (synchronous) delivery.
    pub fn is_immediate_delivery(&self) -> bool {
        match self {
            Self::DataAccess(e) => e.is_immediate_delivery(),
            Self::MonitorStop(e) => e.is_immediate_delivery(),
            Self::MonitorReset(e) => e.is_immediate_delivery(),
        }
    }
}

impl From<DataAccessEvent> for EventEnvelope {
    fn from(e: DataAccessEvent) -> Self {
        Self::DataAccess(e)
    }
}

impl From<MonitorStopEvent> for EventEnvelope {
    fn from(e: MonitorStopEvent) -> Self {
        Self::MonitorStop(e)
    }
}

impl From<MonitorResetEvent> for EventEnvelope {
    fn from(e: MonitorResetEvent) -> Self {
        Self::MonitorReset(e)
    }
}
