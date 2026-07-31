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

//! Full service container — per-connection service locator.
//!
//! Owns per-connection services (plugin chain, plugin service, driver dialect,
//! parser) and holds a `&'static CoreServicesContainer` for global shared
//! services (storage, monitor, event publisher).
//!
//! Pipeline execution (`run_open`, `run_execute`) lives in `plugin_manager` as
//! free functions. Driver-level clients call those directly, building a
//! `PipelineContext` from this container's fields.

use crate::connection_props::ConnectionStringParser;
use crate::connection_provider::ConnectionProviderManager;
use crate::core_services_container::CoreServicesContainer;
use crate::driver_dialect::DriverDialect;
use crate::events::EventPublisher;
use crate::monitoring::MonitorService;
use crate::pipeline_context::PipelineContext;
use crate::plugin_manager::PluginChain;
use crate::plugin_service::PluginService;
use crate::plugin_service_ref::AsPluginServiceRef;
use crate::plugin_service_trait::PluginServiceTrait;
use crate::profile::ConfigurationProfile;
use crate::storage::StorageService;

/// Per-connection container holding the plugin chain, plugin service (state),
/// driver dialect, parser, and references to global services.
///
/// Global services (`StorageService`, `MonitorService`, `EventPublisher`) are
/// accessed through the `core_services` field — a `&'static CoreServicesContainer`
/// reference to the lazily-initialized global singleton.
///
/// Use [`pipeline_context()`](Self::pipeline_context) to build a `PipelineContext`
/// for pipeline invocations.
///
/// Generic over the plugin service type `S`, defaulting to the full
/// [`PluginService`]. Monitors use `S = PartialPluginService`, mirroring JDBC's
/// `createMinimalServiceContainer`, where the monitor reuses the same container
/// type with a partial plugin service in the plugin-service slot.
pub struct FullServiceContainer<D: DriverDialect, P, S = PluginService<D>> {
    // -- Per-connection --
    plugins: PluginChain,
    plugin_service: S,
    driver_dialect: D,
    parser: P,

    // -- Global (shared via &'static reference) --
    core_services: &'static CoreServicesContainer,

    // -- Per-connection (optional/configurable) --
    configuration_profile: Option<ConfigurationProfile>,
    connection_provider_manager: ConnectionProviderManager<D>,
}

impl<D, P, S> std::fmt::Debug for FullServiceContainer<D, P, S>
where
    D: DriverDialect + std::fmt::Debug + 'static,
    P: ConnectionStringParser,
    S: std::fmt::Debug,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FullServiceContainer")
            .field("plugin_count", &self.plugins.len())
            .field("plugin_service", &self.plugin_service)
            .field(
                "has_configuration_profile",
                &self.configuration_profile.is_some(),
            )
            .finish()
    }
}

impl<D, P, S> FullServiceContainer<D, P, S>
where
    D: DriverDialect + std::fmt::Debug + 'static,
    P: ConnectionStringParser,
    S: PluginServiceTrait<D> + AsPluginServiceRef<D>,
{
    /// Create a service container with all services provided.
    ///
    /// The plugin service may be the full [`PluginService`] (standard
    /// connections) or a `PartialPluginService` (monitors).
    pub fn new(
        plugins: PluginChain,
        plugin_service: S,
        driver_dialect: D,
        parser: P,
        core_services: &'static CoreServicesContainer,
        configuration_profile: Option<ConfigurationProfile>,
        connection_provider_manager: ConnectionProviderManager<D>,
    ) -> Self {
        Self {
            plugins,
            plugin_service,
            driver_dialect,
            parser,
            core_services,
            configuration_profile,
            connection_provider_manager,
        }
    }

    // -- Pipeline context builder --

    /// Build a `PipelineContext` from this container's services.
    ///
    /// Clones the current properties from `plugin_service` into the context.
    /// This snapshot is used for the duration of the pipeline call.
    pub fn pipeline_context(&self) -> PipelineContext<'_, D, P> {
        PipelineContext::new(
            self.plugin_service.props(),
            &self.driver_dialect,
            &self.parser,
            self.plugin_service.as_plugin_service_ref(),
            self.core_services,
            &self.connection_provider_manager,
        )
    }

    /// Get the connection provider manager.
    pub fn connection_provider_manager(&self) -> &ConnectionProviderManager<D> {
        &self.connection_provider_manager
    }

    // -- Accessors: per-connection services --

    /// Get the plugin chain.
    pub fn plugins(&self) -> &PluginChain {
        &self.plugins
    }

    pub fn plugin_service(&self) -> &S {
        &self.plugin_service
    }

    pub fn driver_dialect(&self) -> &D {
        &self.driver_dialect
    }

    pub fn parser(&self) -> &P {
        &self.parser
    }

    // -- Accessors: global services (via CoreServicesContainer) --

    /// Get the core services container.
    pub fn core_services(&self) -> &'static CoreServicesContainer {
        self.core_services
    }

    pub fn storage_service(&self) -> &StorageService {
        &self.core_services.storage_service
    }

    pub fn monitor_service(&self) -> &MonitorService {
        &self.core_services.monitor_service
    }

    pub fn event_publisher(&self) -> &EventPublisher {
        &self.core_services.event_publisher
    }

    // -- Accessors: per-connection optional services --

    pub fn configuration_profile(&self) -> Option<&ConfigurationProfile> {
        self.configuration_profile.as_ref()
    }

    // -- Setters for late initialization --

    pub fn set_configuration_profile(&mut self, profile: Option<ConfigurationProfile>) {
        self.configuration_profile = profile;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connection_provider::manager::ConnectionProviderManager;
    use crate::core_services_container::get_core_services;
    use crate::plugin_manager::PluginChain;
    use crate::plugin_service::PluginService;
    use crate::profile::builder::Builder;
    use crate::profile::configuration_profile::ConfigurationProfile;
    use crate::properties::Properties;
    use crate::tests::mock::{MockDialect, MockParser};
    use rstest::*;

    type TestContainer = FullServiceContainer<MockDialect, MockParser>;

    fn make_container(profile: Option<ConfigurationProfile>) -> TestContainer {
        let props = Properties::new();
        let plugin_service = PluginService::<MockDialect>::new(
            props,
            "mock://somehost:5432".to_string(),
            crate::driver_dialect::DatabaseFamily::Postgres,
        )
        .unwrap();
        let plugins: PluginChain = Vec::new();

        FullServiceContainer::new(
            plugins,
            plugin_service,
            MockDialect,
            MockParser,
            get_core_services(),
            profile,
            ConnectionProviderManager::new(),
        )
    }

    #[fixture]
    fn container() -> TestContainer {
        make_container(None)
    }

    #[fixture]
    fn container_with_profile() -> TestContainer {
        let profile = Builder::new()
            .name("test-profile".to_string())
            .build()
            .unwrap();
        make_container(Some(profile))
    }

    // -- Global services --

    #[rstest]
    fn core_services_returns_static_ref(container: TestContainer) {
        let cs = container.core_services();
        // Verify it's the same global singleton
        let global_core_services = get_core_services();
        assert!(std::ptr::eq(cs, global_core_services));
    }

    #[rstest]
    fn storage_service_accessible(container: TestContainer) {
        let _ss = container.storage_service();
    }

    #[rstest]
    fn monitor_service_accessible(container: TestContainer) {
        let _ms = container.monitor_service();
    }

    #[rstest]
    fn event_publisher_accessible(container: TestContainer) {
        let _ep = container.event_publisher();
    }

    // -- Configuration profile --
    #[rstest]
    fn configuration_profile_none_by_default(container: TestContainer) {
        assert!(container.configuration_profile().is_none());
    }

    #[rstest]
    fn configuration_profile_returns_some_when_set(container_with_profile: TestContainer) {
        let profile = container_with_profile.configuration_profile().unwrap();
        assert_eq!(profile.name, "test-profile");
    }

    #[rstest]
    fn set_configuration_profile_updates_value(mut container: TestContainer) {
        assert!(container.configuration_profile().is_none());

        let profile = Builder::new()
            .name("new-profile".to_string())
            .build()
            .unwrap();
        container.set_configuration_profile(Some(profile));

        let p = container.configuration_profile().unwrap();
        assert_eq!(p.name, "new-profile");
    }

    #[rstest]
    fn set_configuration_profile_to_none_clears(mut container_with_profile: TestContainer) {
        assert!(container_with_profile.configuration_profile().is_some());
        container_with_profile.set_configuration_profile(None);
        assert!(container_with_profile.configuration_profile().is_none());
    }

    // -- Pipeline context --

    #[rstest]
    fn pipeline_context_has_correct_references(container: TestContainer) {
        let ctx = container.pipeline_context();
        // Verify core_services points to the global singleton
        assert!(std::ptr::eq(ctx.core_services, get_core_services()));
        // Verify driver_dialect points to the container's dialect
        assert!(std::ptr::eq(ctx.driver_dialect, container.driver_dialect()));
        // Verify parser points to the container's parser
        assert!(std::ptr::eq(ctx.parser, container.parser()));
    }

    // -- Debug --

    #[rstest]
    fn debug_format_includes_struct_name(container: TestContainer) {
        let debug = format!("{:?}", container);
        assert!(debug.contains("FullServiceContainer"));
        assert!(debug.contains("plugin_count"));
        assert!(debug.contains("has_configuration_profile"));
    }

    #[rstest]
    fn debug_shows_profile_presence(container_with_profile: TestContainer) {
        let debug = format!("{:?}", container_with_profile);
        assert!(debug.contains("has_configuration_profile"));
        assert!(debug.contains("true"));
    }
}
