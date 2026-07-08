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

//! Data access event — emitted when cached data is accessed in the storage service.

use super::event_trait::Event;

/// Identifies the class of data being accessed in the storage service.
///
/// Used as a type-safe discriminator in [`DataAccessEvent`] so subscribers
/// can filter events to only the data types they care about.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DataClass {
    CustomEndpointInfo,
    TokenInfo,
    Secret,
    LimitlessRouters,
    BlueGreenStatus,
    ClusterTopology,
    AllowedAndBlockedHosts,
    ResponseTimeHolder,
}

/// Event indicating cached data was accessed.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DataAccessEvent {
    data_class: DataClass,
    key: String,
}

impl DataAccessEvent {
    pub fn new(data_class: DataClass, key: impl Into<String>) -> Self {
        Self {
            data_class,
            key: key.into(),
        }
    }

    pub fn data_class(&self) -> DataClass {
        self.data_class
    }

    pub fn key(&self) -> &str {
        &self.key
    }
}

impl Event for DataAccessEvent {
    fn is_immediate_delivery(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn data_access_event_fields_round_trip() {
        let event = DataAccessEvent::new(DataClass::TokenInfo, "my_key");
        assert_eq!(event.data_class(), DataClass::TokenInfo);
        assert_eq!(event.key(), "my_key");
    }

    #[test]
    fn data_access_event_is_not_immediate() {
        let event = DataAccessEvent::new(DataClass::Secret, "k");
        assert!(!event.is_immediate_delivery());
    }

    #[test]
    fn data_access_event_equality() {
        let a = DataAccessEvent::new(DataClass::ClusterTopology, "key1");
        let b = DataAccessEvent::new(DataClass::ClusterTopology, "key1");
        let c = DataAccessEvent::new(DataClass::ClusterTopology, "key2");
        assert_eq!(a, b);
        assert_ne!(a, c);
    }
}
