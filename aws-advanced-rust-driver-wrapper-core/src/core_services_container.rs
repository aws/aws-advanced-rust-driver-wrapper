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

//! Container for services shared across all connections.
//!
//! Holds concrete `StorageService`, `MonitorService`, and
//! `EventPublisher` instances shared by every `FullServiceContainer`
//! (per-connection).
//!
//! Uses concrete types — the compiler can inline service method calls and
//! there's no vtable overhead.
//!
//! Holds the shared `StorageService` (TTL caches), `MonitorService` (background
//! monitor lifecycle), and `EventPublisher` (pub/sub event bus).

use std::sync::Arc;

use dashmap::DashMap;

#[cfg(feature = "aws-secrets-manager")]
use dashmap::DashSet;

use crate::events::EventPublisher;
use crate::monitoring::MonitorService;
use crate::storage::StorageService;

/// Container holding services shared across all connections.
///
/// Owns `StorageService`, `MonitorService`, and `EventPublisher`.
/// These are cluster-scoped services that multiple connections coordinate through.
///
/// Constructed via `CoreServicesContainer::new()` (or `default()`) and shared
/// via `Arc` — typically owned by `App` and injected into each container.
pub struct CoreServicesContainer {
    pub storage_service: StorageService,
    pub monitor_service: MonitorService,
    pub event_publisher: EventPublisher,
    /// Cache keys with an in-flight background secret refresh.
    ///
    /// Shared across all connections so the SWR AWS Secrets Manager plugin can
    /// guarantee at most one concurrent background refresh per secret key, even
    /// though a fresh plugin core is built on every open.
    #[cfg(feature = "aws-secrets-manager")]
    pub secrets_refresh_in_flight: Arc<DashSet<String>>,
    /// Default-chain AWS credentials the IAM plugin reuses, keyed by `aws_profile`.
    #[cfg(feature = "iam")]
    pub(crate) default_aws_credentials: DashMap<Option<String>, aws_credential_types::Credentials>,
    /// Opens blue/green monitor connections through the plugin chain so an auth plugin
    /// supplies their credentials. Keyed by `bgd_id` like the provider it configures, so one
    /// deployment's monitors never use another's chain. Within a key the first install
    /// wins, which is also how that provider is created.
    bg_connect_factories: DashMap<String, crate::monitoring::blue_green::BlueGreenConnectFactory>,
}

impl CoreServicesContainer {
    /// Create a new `CoreServicesContainer` with default service implementations.
    ///
    /// Crate-private: `App` is the sole owner/constructor, so external code
    /// cannot build a container directly — it must go through `App`.
    pub(crate) fn new() -> Self {
        let event_publisher = EventPublisher::new();
        let monitor_service = MonitorService::with_publisher(&event_publisher);
        let storage_service = StorageService::default();
        monitor_service.subscribe_to(storage_service.publisher());
        Self {
            storage_service,
            monitor_service,
            event_publisher,
            #[cfg(feature = "aws-secrets-manager")]
            secrets_refresh_in_flight: Arc::new(DashSet::new()),
            #[cfg(feature = "iam")]
            default_aws_credentials: DashMap::new(),
            bg_connect_factories: DashMap::new(),
        }
    }

    /// Install the monitor connection factory for `bgd_id`; the first install wins.
    ///
    /// `build` runs only when the key is vacant, so a later connection to the same
    /// deployment never constructs a factory that would be dropped. It runs while the
    /// shard lock is held, so it must not touch this map.
    pub(crate) fn set_bg_connect_factory(
        &self,
        bgd_id: String,
        build: impl FnOnce() -> crate::monitoring::blue_green::BlueGreenConnectFactory,
    ) {
        self.bg_connect_factories
            .entry(bgd_id)
            .or_insert_with(build);
    }

    /// The monitor connection factory installed for `bgd_id`, if any.
    pub(crate) fn bg_connect_factory(
        &self,
        bgd_id: &str,
    ) -> Option<crate::monitoring::blue_green::BlueGreenConnectFactory> {
        self.bg_connect_factories
            .get(bgd_id)
            .map(|entry| Arc::clone(entry.value()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::monitoring::blue_green::BlueGreenConnectFactory;

    /// Never invoked: these tests compare factory identity, not behaviour.
    fn unused_factory() -> BlueGreenConnectFactory {
        Arc::new(|_props, _dialect, _info| unreachable!("factory is not called"))
    }

    #[test]
    fn bg_connect_factory_is_absent_until_installed() {
        let container = CoreServicesContainer::new();
        assert!(container.bg_connect_factory("1").is_none());
    }

    #[test]
    fn each_bgd_id_resolves_its_own_bg_connect_factory() {
        let container = CoreServicesContainer::new();
        let blue = unused_factory();
        let green = unused_factory();

        container.set_bg_connect_factory("blue".to_string(), || Arc::clone(&blue));
        container.set_bg_connect_factory("green".to_string(), || Arc::clone(&green));

        let installed_blue = container
            .bg_connect_factory("blue")
            .expect("a factory was installed for 'blue'");
        let installed_green = container
            .bg_connect_factory("green")
            .expect("a factory was installed for 'green'");

        assert!(Arc::ptr_eq(&installed_blue, &blue));
        assert!(Arc::ptr_eq(&installed_green, &green));
    }

    #[test]
    fn first_installed_bg_connect_factory_wins_within_one_bgd_id() {
        let container = CoreServicesContainer::new();
        let first = unused_factory();

        container.set_bg_connect_factory("1".to_string(), || Arc::clone(&first));
        container.set_bg_connect_factory("1".to_string(), || {
            panic!("the factory must not be built when the key is already occupied")
        });

        let installed = container
            .bg_connect_factory("1")
            .expect("a factory was installed");
        assert!(Arc::ptr_eq(&installed, &first));
    }
}
