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

//! Monitor reset event — requests monitors for a cluster to reset.

use std::collections::HashSet;
use std::hash::{Hash, Hasher};

use super::event_trait::Event;

/// Event requesting monitors for a cluster to reset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MonitorResetEvent {
    cluster_id: String,
    endpoints: HashSet<String>,
}

impl Hash for MonitorResetEvent {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.cluster_id.hash(state);
        // Sort endpoints for deterministic hashing regardless of HashSet iteration order.
        let mut sorted: Vec<&String> = self.endpoints.iter().collect();
        sorted.sort();
        sorted.hash(state);
    }
}

impl MonitorResetEvent {
    pub fn new(cluster_id: impl Into<String>, endpoints: HashSet<String>) -> Self {
        Self {
            cluster_id: cluster_id.into(),
            endpoints,
        }
    }

    pub fn cluster_id(&self) -> &str {
        &self.cluster_id
    }

    pub fn endpoints(&self) -> &HashSet<String> {
        &self.endpoints
    }
}

impl Event for MonitorResetEvent {
    fn is_immediate_delivery(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn monitor_reset_event_fields_round_trip() {
        let endpoints: HashSet<String> =
            ["ep1".to_string(), "ep2".to_string()].into_iter().collect();
        let event = MonitorResetEvent::new("cluster_abc", endpoints.clone());
        assert_eq!(event.cluster_id(), "cluster_abc");
        assert_eq!(event.endpoints(), &endpoints);
    }

    #[test]
    fn monitor_reset_event_is_immediate() {
        let event = MonitorResetEvent::new("c", HashSet::new());
        assert!(event.is_immediate_delivery());
    }

    #[test]
    fn monitor_reset_event_equality() {
        let eps: HashSet<String> = ["a".to_string()].into_iter().collect();
        let a = MonitorResetEvent::new("cluster", eps.clone());
        let b = MonitorResetEvent::new("cluster", eps.clone());
        let c = MonitorResetEvent::new("other", eps);
        assert_eq!(a, b);
        assert_ne!(a, c);
    }
}
