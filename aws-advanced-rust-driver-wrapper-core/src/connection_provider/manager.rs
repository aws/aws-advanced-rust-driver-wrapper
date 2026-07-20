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

//! Resolver that holds a default connection provider plus an optional effective
//! provider and selects which provider to use via a priority chain:
//! custom > effective > default.

use crate::connection_provider::{ConnectFuture, ConnectionProvider};
use crate::driver_dialect::DriverDialect;
use crate::errors::plugin_error::PluginError;
use crate::host_info::{HostRole, HostSpec};
use crate::properties::Properties;

/// Resolves which [`ConnectionProvider`] to use based on a priority chain:
/// custom > effective > default.
///
/// The custom provider is set/cleared at runtime via the public API.
/// The effective provider is set at construction (e.g., an internal pool).
/// The default provider is always present.
pub struct ConnectionProviderManager<D: DriverDialect> {
    default_provider: Box<dyn ConnectionProvider<D>>,
    effective_provider: Option<Box<dyn ConnectionProvider<D>>>,
    custom_provider: Option<Box<dyn ConnectionProvider<D>>>,
}

impl<D: DriverDialect> ConnectionProviderManager<D> {
    /// Create a new manager with the given default provider and optional effective provider.
    ///
    /// The custom provider starts unset and can be added later via [`set_custom_provider`].
    ///
    /// [`set_custom_provider`]: ConnectionProviderManager::set_custom_provider
    pub fn new(
        default_provider: Box<dyn ConnectionProvider<D>>,
        effective_provider: Option<Box<dyn ConnectionProvider<D>>>,
    ) -> Self {
        Self {
            default_provider,
            effective_provider,
            custom_provider: None,
        }
    }

    /// Resolve which provider to use for the given connection parameters.
    ///
    /// Priority: custom > effective > default. A provider is only selected if it
    /// is present and its `accepts_url` returns true.
    pub fn get_connection_provider(
        &self,
        protocol: &str,
        host_spec: &HostSpec,
        props: &Properties,
    ) -> &dyn ConnectionProvider<D> {
        if let Some(custom) = &self.custom_provider
            && custom.accepts_url(protocol, host_spec, props)
        {
            return custom.as_ref();
        }
        if let Some(effective) = &self.effective_provider
            && effective.accepts_url(protocol, host_spec, props)
        {
            return effective.as_ref();
        }
        self.default_provider.as_ref()
    }

    /// Get the default provider (always present).
    pub fn get_default_provider(&self) -> &dyn ConnectionProvider<D> {
        self.default_provider.as_ref()
    }

    /// Check if any provider in the chain accepts the given strategy.
    ///
    /// Priority: custom > effective > default.
    pub fn accepts_strategy(&self, role: Option<HostRole>, strategy: &str) -> bool {
        if let Some(custom) = &self.custom_provider
            && custom.accepts_strategy(role, strategy)
        {
            return true;
        }
        if let Some(effective) = &self.effective_provider
            && effective.accepts_strategy(role, strategy)
        {
            return true;
        }
        self.default_provider.accepts_strategy(role, strategy)
    }

    /// Select a host using the first provider in the chain that accepts the strategy.
    ///
    /// Priority: custom > effective > default. Returns
    /// `PluginError::Configuration` if no provider accepts the strategy.
    pub fn get_host_spec_by_strategy(
        &self,
        hosts: &[HostSpec],
        role: Option<HostRole>,
        strategy: &str,
        props: &Properties,
    ) -> Result<HostSpec, PluginError> {
        if let Some(custom) = &self.custom_provider
            && custom.accepts_strategy(role, strategy)
        {
            return custom.get_host_spec_by_strategy(hosts, role, strategy, props);
        }
        if let Some(effective) = &self.effective_provider
            && effective.accepts_strategy(role, strategy)
        {
            return effective.get_host_spec_by_strategy(hosts, role, strategy, props);
        }
        if self.default_provider.accepts_strategy(role, strategy) {
            return self
                .default_provider
                .get_host_spec_by_strategy(hosts, role, strategy, props);
        }
        Err(PluginError::configuration(format!(
            "No connection provider supports strategy '{strategy}'"
        )))
    }

    /// Force a connection using the default provider, bypassing custom and effective.
    ///
    /// Used by failover and internal reconnection logic to get fresh physical connections.
    pub fn force_connect<'a>(
        &'a self,
        host_spec: &'a HostSpec,
        props: &'a Properties,
    ) -> ConnectFuture<'a, D::Wrapper> {
        self.default_provider.connect(host_spec, props)
    }

    /// Set a custom connection provider (highest priority in the resolution chain).
    pub fn set_custom_provider(&mut self, provider: Box<dyn ConnectionProvider<D>>) {
        self.custom_provider = Some(provider);
    }

    /// Clear the custom provider, reverting to effective > default resolution.
    pub fn clear_custom_provider(&mut self) {
        self.custom_provider = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::mock::{MockDialect, MockWrapper};
    use proptest::prelude::*;
    use rstest::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    // ─── Mock provider ─────────────────────────────────────────────────────────

    /// Configurable provider used to observe the manager's resolution chain.
    ///
    /// `name` identifies which provider was selected/delegated to. `connect`
    /// increments `connect_count` so tests can assert which provider handled a
    /// connection request.
    struct MockConnectionProvider {
        name: &'static str,
        accepts_url: bool,
        accepts_strategy: bool,
        connect_count: Arc<AtomicUsize>,
    }

    impl MockConnectionProvider {
        fn new(name: &'static str, accepts_url: bool, accepts_strategy: bool) -> Self {
            Self {
                name,
                accepts_url,
                accepts_strategy,
                connect_count: Arc::new(AtomicUsize::new(0)),
            }
        }

        fn boxed(
            name: &'static str,
            accepts_url: bool,
            accepts_strategy: bool,
        ) -> Box<dyn ConnectionProvider<MockDialect>> {
            Box::new(Self::new(name, accepts_url, accepts_strategy))
        }
    }

    impl ConnectionProvider<MockDialect> for MockConnectionProvider {
        fn accepts_url(&self, _protocol: &str, _host_spec: &HostSpec, _props: &Properties) -> bool {
            self.accepts_url
        }

        fn accepts_strategy(&self, _role: Option<HostRole>, _strategy: &str) -> bool {
            self.accepts_strategy
        }

        fn get_host_spec_by_strategy(
            &self,
            _hosts: &[HostSpec],
            _role: Option<HostRole>,
            _strategy: &str,
            _props: &Properties,
        ) -> Result<HostSpec, PluginError> {
            // Encode the provider identity in the returned host id so tests can
            // determine which provider handled the delegation.
            Ok(HostSpec::new(
                self.name.to_string(),
                "host".to_string(),
                5432,
                HostRole::Writer,
                100,
            ))
        }

        fn connect<'a>(
            &'a self,
            _host_spec: &'a HostSpec,
            _props: &'a Properties,
        ) -> ConnectFuture<'a, MockWrapper> {
            self.connect_count.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(MockWrapper::new()) })
        }

        fn target_name(&self) -> &str {
            self.name
        }
    }

    fn host_spec() -> HostSpec {
        HostSpec::new(
            "id".to_string(),
            "host".to_string(),
            5432,
            HostRole::Writer,
            100,
        )
    }

    // ─── Property tests ──────────────────────────────────────────────────────

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        // Feature: connection-provider, Property 4: Resolution chain follows priority order
        // Validates: Requirements 3.3, 3.4, 3.5
        #[test]
        fn resolution_chain_priority_order(
            custom_present in any::<bool>(),
            custom_accepts_url in any::<bool>(),
            effective_present in any::<bool>(),
            effective_accepts_url in any::<bool>(),
        ) {
            let default = MockConnectionProvider::boxed("default", true, true);
            let effective = effective_present
                .then(|| MockConnectionProvider::boxed("effective", effective_accepts_url, true));
            let mut manager = ConnectionProviderManager::new(default, effective);
            if custom_present {
                manager.set_custom_provider(
                    MockConnectionProvider::boxed("custom", custom_accepts_url, true),
                );
            }

            let expected = if custom_present && custom_accepts_url {
                "custom"
            } else if effective_present && effective_accepts_url {
                "effective"
            } else {
                "default"
            };

            let host = host_spec();
            let props = Properties::new();
            let selected = manager.get_connection_provider("postgresql", &host, &props);
            prop_assert_eq!(selected.target_name(), expected);
        }

        // Feature: connection-provider, Property 5: Manager accepts_strategy is the disjunction of all providers
        // Validates: Requirements 4.1
        #[test]
        fn accepts_strategy_is_disjunction(
            custom_present in any::<bool>(),
            custom_accepts in any::<bool>(),
            effective_present in any::<bool>(),
            effective_accepts in any::<bool>(),
            default_accepts in any::<bool>(),
        ) {
            let default = MockConnectionProvider::boxed("default", true, default_accepts);
            let effective = effective_present
                .then(|| MockConnectionProvider::boxed("effective", true, effective_accepts));
            let mut manager = ConnectionProviderManager::new(default, effective);
            if custom_present {
                manager.set_custom_provider(
                    MockConnectionProvider::boxed("custom", true, custom_accepts),
                );
            }

            let expected = (custom_present && custom_accepts)
                || (effective_present && effective_accepts)
                || default_accepts;

            prop_assert_eq!(manager.accepts_strategy(None, "random"), expected);
        }

        // Feature: connection-provider, Property 6: Manager strategy delegation follows priority with error on none
        // Validates: Requirements 4.2, 4.3, 9.3
        #[test]
        fn strategy_delegation_priority_with_error(
            custom_present in any::<bool>(),
            custom_accepts in any::<bool>(),
            effective_present in any::<bool>(),
            effective_accepts in any::<bool>(),
            default_accepts in any::<bool>(),
        ) {
            let default = MockConnectionProvider::boxed("default", true, default_accepts);
            let effective = effective_present
                .then(|| MockConnectionProvider::boxed("effective", true, effective_accepts));
            let mut manager = ConnectionProviderManager::new(default, effective);
            if custom_present {
                manager.set_custom_provider(
                    MockConnectionProvider::boxed("custom", true, custom_accepts),
                );
            }

            let hosts = vec![host_spec()];
            let props = Properties::new();
            let result = manager.get_host_spec_by_strategy(&hosts, None, "random", &props);

            if custom_present && custom_accepts {
                prop_assert_eq!(result.unwrap().host_id, "custom");
            } else if effective_present && effective_accepts {
                prop_assert_eq!(result.unwrap().host_id, "effective");
            } else if default_accepts {
                prop_assert_eq!(result.unwrap().host_id, "default");
            } else {
                prop_assert!(matches!(result, Err(PluginError::Configuration(_))));
            }
        }

        // Feature: connection-provider, Property 7: force_connect always uses the default provider
        // Validates: Requirements 5.1, 5.2
        #[test]
        fn force_connect_always_uses_default(
            custom_present in any::<bool>(),
            custom_accepts_url in any::<bool>(),
            effective_present in any::<bool>(),
            effective_accepts_url in any::<bool>(),
        ) {
            let default = MockConnectionProvider::new("default", true, true);
            let default_count = Arc::clone(&default.connect_count);

            let (effective, effective_count) = if effective_present {
                let e = MockConnectionProvider::new("effective", effective_accepts_url, true);
                let c = Arc::clone(&e.connect_count);
                (Some(Box::new(e) as Box<dyn ConnectionProvider<MockDialect>>), Some(c))
            } else {
                (None, None)
            };

            let mut manager = ConnectionProviderManager::new(Box::new(default), effective);

            let custom_count = if custom_present {
                let c = MockConnectionProvider::new("custom", custom_accepts_url, true);
                let count = Arc::clone(&c.connect_count);
                manager.set_custom_provider(Box::new(c));
                Some(count)
            } else {
                None
            };

            let host = host_spec();
            let props = Properties::new();
            let _future = manager.force_connect(&host, &props);

            prop_assert_eq!(default_count.load(Ordering::SeqCst), 1);
            if let Some(c) = effective_count {
                prop_assert_eq!(c.load(Ordering::SeqCst), 0);
            }
            if let Some(c) = custom_count {
                prop_assert_eq!(c.load(Ordering::SeqCst), 0);
            }
        }

        // Feature: connection-provider, Property 8: Custom provider registration immediately affects resolution
        // Validates: Requirements 6.1, 6.2, 6.3
        #[test]
        fn custom_provider_registration_affects_resolution(
            effective_present in any::<bool>(),
            effective_accepts_url in any::<bool>(),
        ) {
            let default = MockConnectionProvider::boxed("default", true, true);
            let effective = effective_present
                .then(|| MockConnectionProvider::boxed("effective", effective_accepts_url, true));
            let mut manager = ConnectionProviderManager::new(default, effective);

            let host = host_spec();
            let props = Properties::new();

            // Baseline before any custom provider: effective (if accepts) else default.
            let baseline = if effective_present && effective_accepts_url {
                "effective"
            } else {
                "default"
            };
            prop_assert_eq!(
                manager.get_connection_provider("postgresql", &host, &props).target_name(),
                baseline
            );

            // After setting an accepting custom provider, it takes priority.
            manager.set_custom_provider(MockConnectionProvider::boxed("custom", true, true));
            prop_assert_eq!(
                manager.get_connection_provider("postgresql", &host, &props).target_name(),
                "custom"
            );

            // After clearing, resolution reverts to the baseline.
            manager.clear_custom_provider();
            prop_assert_eq!(
                manager.get_connection_provider("postgresql", &host, &props).target_name(),
                baseline
            );
        }
    }

    // ─── Unit tests ────────────────────────────────────────────────────────────

    #[rstest]
    fn get_default_provider_returns_default() {
        let default = MockConnectionProvider::boxed("default", true, true);
        let manager = ConnectionProviderManager::new(default, None);
        assert_eq!(manager.get_default_provider().target_name(), "default");
    }

    #[rstest]
    fn new_with_no_effective_provider_resolves_to_default() {
        let default = MockConnectionProvider::boxed("default", true, true);
        let manager = ConnectionProviderManager::new(default, None);
        let host = host_spec();
        let props = Properties::new();
        let selected = manager.get_connection_provider("postgresql", &host, &props);
        assert_eq!(selected.target_name(), "default");
    }

    #[rstest]
    fn resolution_with_only_default_returns_default() {
        let default = MockConnectionProvider::boxed("default", false, false);
        let manager = ConnectionProviderManager::new(default, None);
        let host = host_spec();
        let props = Properties::new();
        // Even when the default reports it does not accept the URL, it remains the
        // fallback when no other provider is present.
        let selected = manager.get_connection_provider("postgresql", &host, &props);
        assert_eq!(selected.target_name(), "default");
    }

    #[tokio::test]
    async fn force_connect_returns_ok_using_default() {
        let default = MockConnectionProvider::new("default", true, true);
        let default_count = Arc::clone(&default.connect_count);
        let manager = ConnectionProviderManager::new(Box::new(default), None);
        let host = host_spec();
        let props = Properties::new();
        let result = manager.force_connect(&host, &props).await;
        assert!(result.is_ok());
        assert_eq!(default_count.load(Ordering::SeqCst), 1);
    }
}
