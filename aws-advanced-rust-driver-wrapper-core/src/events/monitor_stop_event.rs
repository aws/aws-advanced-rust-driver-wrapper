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

//! Monitor stop event — requests a specific monitor to stop.

use super::event_trait::Event;

/// Identifies the class of monitor being targeted by a stop event.
///
/// Used as a type-safe discriminator in [`MonitorStopEvent`] so subscribers
/// can filter events to only the monitor types they manage.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MonitorClass {
    ClusterTopologyMonitor,
}

/// Event requesting a specific monitor to stop.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct MonitorStopEvent {
    monitor_class: MonitorClass,
    key: String,
}

impl MonitorStopEvent {
    pub fn new(monitor_class: MonitorClass, key: impl Into<String>) -> Self {
        Self {
            monitor_class,
            key: key.into(),
        }
    }

    pub fn monitor_class(&self) -> MonitorClass {
        self.monitor_class
    }

    pub fn key(&self) -> &str {
        &self.key
    }
}

impl Event for MonitorStopEvent {
    fn is_immediate_delivery(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn monitor_stop_event_fields_round_trip() {
        let event = MonitorStopEvent::new(MonitorClass::ClusterTopologyMonitor, "cluster_1");
        assert_eq!(event.monitor_class(), MonitorClass::ClusterTopologyMonitor);
        assert_eq!(event.key(), "cluster_1");
    }

    #[test]
    fn monitor_stop_event_is_immediate() {
        let event = MonitorStopEvent::new(MonitorClass::ClusterTopologyMonitor, "k");
        assert!(event.is_immediate_delivery());
    }

    #[test]
    fn monitor_stop_event_equality() {
        let a = MonitorStopEvent::new(MonitorClass::ClusterTopologyMonitor, "key1");
        let b = MonitorStopEvent::new(MonitorClass::ClusterTopologyMonitor, "key1");
        let c = MonitorStopEvent::new(MonitorClass::ClusterTopologyMonitor, "key2");
        assert_eq!(a, b);
        assert_ne!(a, c);
    }
}
