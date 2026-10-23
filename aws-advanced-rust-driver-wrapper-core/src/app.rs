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

//! `App<D>` — the explicitly-owned root of the wrapper's shared services.
//!
//! Replaces the `&'static CoreServicesContainer` singleton. An `App` owns the
//! `Arc<CoreServicesContainer>` (shared with per-connection containers and
//! monitors), the configuration profile registry, and an optional
//! application-scoped credentials handler. Consumers construct an `App` once,
//! then pass `&App<D>` into each driver crate's `connect` method.

use std::sync::Arc;

#[cfg(feature = "iam")]
use crate::authentication::AwsCredentialsProviderHandler;
use crate::connection_props::ConnectionStringParser;
use crate::connection_provider::ConnectionProvider;
use crate::core_services_container::CoreServicesContainer;
use crate::driver_dialect::DriverDialect;
use crate::errors::plugin_error::PluginError;
use crate::profile::{ConfigurationProfile, DriverConfigurationProfiles};
use crate::property_definition;

/// Top-level owner of shared services and the configuration profile registry.
///
/// Generic over `D: DriverDialect` because the profile registry stores
/// `ConfigurationProfile<D>`. It holds no connection-string-parser type: the
/// driver crates already hold their concrete parser, so `App` does not need to
/// carry it. Trait bounds are kept off the struct definition.
///
/// The `App` also owns an optional [`AwsCredentialsProviderHandler`]. It is
/// application-scoped: configure it once, and every connection opened from this
/// `App` uses it for IAM authentication. When `None`, the default AWS credential
/// chain is used.
pub struct App<D> {
    core_services: Arc<CoreServicesContainer>,
    profiles: DriverConfigurationProfiles<D>,
    /// User-supplied custom connection provider (the custom slot). Takes
    /// precedence over any profile's effective slot. A shared `Arc` so pools are
    /// retained across every logical connection vended from this `App`.
    connection_provider: Option<Arc<dyn ConnectionProvider<D>>>,
    #[cfg(feature = "iam")]
    credentials_handler: Option<Arc<dyn AwsCredentialsProviderHandler>>,
}

impl<D> App<D>
where
    D: DriverDialect,
{
    /// Construct an `App`: create the `CoreServicesContainer` and seed the
    /// profile presets.
    pub fn new() -> Self {
        Self {
            core_services: Arc::new(CoreServicesContainer::new()),
            profiles: DriverConfigurationProfiles::new(),
            connection_provider: None,
            #[cfg(feature = "iam")]
            credentials_handler: None,
        }
    }

    /// Construct an `App` with a custom connection provider installed in the
    /// custom slot. The provider takes precedence over any profile's effective
    /// slot when resolving a connection.
    pub fn with_connection_provider(provider: Arc<dyn ConnectionProvider<D>>) -> Self {
        Self {
            core_services: Arc::new(CoreServicesContainer::new()),
            profiles: DriverConfigurationProfiles::new(),
            connection_provider: Some(provider),
            #[cfg(feature = "iam")]
            credentials_handler: None,
        }
    }

    /// Set a custom AWS credentials provider handler for IAM authentication.
    ///
    /// The handler is shared across every connection opened from this `App`.
    #[cfg(feature = "iam")]
    pub fn with_credentials_handler(
        mut self,
        handler: impl AwsCredentialsProviderHandler + 'static,
    ) -> Self {
        self.credentials_handler = Some(Arc::new(handler));
        self
    }

    /// Clone of the shared services handle for injection into containers/monitors.
    pub fn core_services(&self) -> Arc<CoreServicesContainer> {
        Arc::clone(&self.core_services)
    }

    /// Clone of the configured credentials handle, if any, for injection into
    /// the service containers.
    #[cfg(feature = "iam")]
    pub fn credentials_handler(&self) -> Option<Arc<dyn AwsCredentialsProviderHandler>> {
        self.credentials_handler.clone()
    }

    /// Clone of the custom-slot provider handle, or `None` when absent.
    pub fn connection_provider(&self) -> Option<Arc<dyn ConnectionProvider<D>>> {
        self.connection_provider.clone()
    }

    /// Register or replace a named profile.
    pub fn add_or_replace_profile(&mut self, profile: ConfigurationProfile<D>) {
        self.profiles.add_or_replace_profile(profile);
    }

    /// Resolve a registered profile by name (active profiles first, then presets).
    ///
    /// Returns a clone of the shared `Arc` so the resolved profile can be passed
    /// to `create_standard_service_container` and applied to the connection.
    pub fn profile(&self, name: &str) -> Option<Arc<ConfigurationProfile<D>>> {
        self.profiles.get_profile_configuration(name)
    }

    /// Resolve an optional profile name for a connection.
    ///
    /// `None` yields `None`. A `Some(name)` that is not registered is a
    /// configuration error (rather than a silent fallback), so a typo in a
    /// profile name surfaces at connect time.
    pub fn resolve_profile(
        &self,
        name: Option<&str>,
    ) -> Result<Option<Arc<ConfigurationProfile<D>>>, PluginError> {
        match name {
            None => Ok(None),
            Some(name) => match self.profile(name) {
                Some(profile) => Ok(Some(profile)),
                None => Err(PluginError::Configuration(format!(
                    "configuration profile '{name}' is not registered on the App"
                ))),
            },
        }
    }

    /// Resolve the profile for a connection. An explicit `name` wins; otherwise the
    /// `wrapperProfileName` property in `conn_str` names it. Neither yields `None`.
    pub fn resolve_profile_for<P: ConnectionStringParser>(
        &self,
        name: Option<&str>,
        parser: &P,
        conn_str: &str,
    ) -> Result<Option<Arc<ConfigurationProfile<D>>>, PluginError> {
        if name.is_some() {
            return self.resolve_profile(name);
        }
        let props = parser.parse(conn_str).map_err(PluginError::ParseError)?;
        let from_props = property_definition::PROFILE_NAME
            .get_string(&props)
            .filter(|n| !n.is_empty());
        self.resolve_profile(from_props)
    }

    /// Remove a registered active profile by name.
    pub fn remove_profile(&mut self, name: &str) {
        self.profiles.remove(name);
    }
}

impl<D> Default for App<D>
where
    D: DriverDialect,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<D> Drop for App<D> {
    fn drop(&mut self) {
        // Best-effort teardown for the common single-owner case. Only the last
        // Arc holder can release resources; otherwise teardown defers to the
        // container's own Drop when the final clone drops.
        if let Some(core) = Arc::get_mut(&mut self.core_services) {
            core.monitor_service.release_resources();
        }
    }
}

#[cfg(test)]
mod resolve_profile_tests {
    use super::*;
    use crate::Properties;
    use crate::profile::Builder;
    use crate::tests::mock::MockDialect;

    /// Parses `key=value` pairs separated by spaces.
    #[derive(Debug)]
    struct KvParser;

    impl ConnectionStringParser for KvParser {
        fn parse(&self, url: &str) -> Result<Properties, Box<dyn std::error::Error + Send + Sync>> {
            let mut props = Properties::new();
            for pair in url.split_whitespace() {
                if let Some((k, v)) = pair.split_once('=') {
                    props.set(k, v);
                }
            }
            Ok(props)
        }

        fn build_url(&self, _props: &Properties, host: &str, port: u16) -> String {
            format!("host={host} port={port}")
        }
    }

    fn app_with_profile(name: &str) -> App<MockDialect> {
        let mut app = App::<MockDialect>::new();
        app.add_or_replace_profile(
            Builder::<MockDialect, _>::new()
                .name(name.to_string())
                .build()
                .unwrap(),
        );
        app
    }

    #[test]
    fn property_selects_profile() {
        let app = app_with_profile("mine");
        let profile = app
            .resolve_profile_for(None, &KvParser, "host=h wrapperProfileName=mine")
            .unwrap();
        assert!(profile.is_some());
    }

    #[test]
    fn explicit_name_wins_over_property() {
        let app = app_with_profile("mine");
        let result = app.resolve_profile_for(Some("other"), &KvParser, "wrapperProfileName=mine");
        let Err(err) = result else {
            panic!("expected the explicit, unregistered name to be used");
        };
        assert!(err.to_string().contains("'other'"));
    }

    #[test]
    fn no_name_and_no_property_is_none() {
        let app = app_with_profile("mine");
        assert!(
            app.resolve_profile_for(None, &KvParser, "host=h")
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn unregistered_property_name_is_an_error() {
        let app = app_with_profile("mine");
        assert!(
            app.resolve_profile_for(None, &KvParser, "wrapperProfileName=typo")
                .is_err()
        );
    }
}
