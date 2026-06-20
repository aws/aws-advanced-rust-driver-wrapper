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

//! Events module — pub/sub event bus for cross-component communication.
//!
//! Shared across all connections. Used for data access events, monitor lifecycle
//! events, topology change notifications, and other inter-component communication.

pub mod event_trait;
pub mod event_envelope;
pub mod data_access_event;
pub mod monitor_reset_event;
pub mod monitor_stop_event;
pub mod event_publisher;
pub mod event_subscriber;

pub use data_access_event::{DataAccessEvent, DataClass};
pub use event_trait::Event;
pub use event_envelope::{EventEnvelope, EventType};
pub use event_publisher::EventPublisher;
pub use event_subscriber::EventSubscriber;
pub use monitor_reset_event::MonitorResetEvent;
pub use monitor_stop_event::{MonitorClass, MonitorStopEvent};
