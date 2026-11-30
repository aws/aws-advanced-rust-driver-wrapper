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
//! parser) and holds an `Arc<CoreServicesContainer>` for shared services
//! (storage, monitor, event publisher). Shared ownership via `Arc` avoids the
//! borrow cycle that would otherwise form between a monitor and the services it
//! references.
//!
//! Pipeline execution (`run_open`, `run_execute`) lives in `plugin_manager` as
//! free functions. Driver-level clients call those directly, building a
//! `PipelineContext` from this container's fields.

use std::sync::Arc;

#[cfg(feature = "iam")]
use crate::authentication::AwsCredentialsProviderHandler;
use crate::connection_plugin_service::PluginServiceHolder;
use crate::connection_props::ConnectionStringParser;
use crate::connection_provider::ConnectionProviderManager;
use crate::core_services_container::CoreServicesContainer;
use crate::driver_dialect::DriverDialect;
#[cfg(feature = "kms")]
use crate::encryption_services::EncryptionServices;
use crate::events::EventPublisher;
use crate::monitoring::MonitorService;
use crate::pipeline_context::PipelineContext;
use crate::plugin_manager::PluginChain;
use crate::profile::ConfigurationProfile;
use crate::storage::StorageService;

/// Per-connection container holding the plugin chain, plugin service (state),
/// driver dialect, parser, and shared services.
///
/// Shared services (`StorageService`, `MonitorService`, `EventPublisher`) are
/// accessed through the `core_services` field — an `Arc<CoreServicesContainer>`
/// clone shared with the owning `App` and any monitors.
///
/// Use [`pipeline_context()`](Self::pipeline_context) to build a `PipelineContext`
/// for pipeline invocations.
pub struct FullServiceContainer<D: DriverDialect, P> {
    // -- Per-connection --
    plugins: PluginChain,
    plugin_service: PluginServiceHolder<D>,
    driver_dialect: D,
    parser: P,

    // -- Shared (via Arc) --
    core_services: Arc<CoreServicesContainer>,

    // -- Per-connection (optional/configurable) --
    configuration_profile: Option<Arc<ConfigurationProfile<D>>>,
    connection_provider_manager: ConnectionProviderManager<D>,
    #[cfg(feature = "iam")]
    credentials_handler: Option<Arc<dyn AwsCredentialsProviderHandler>>,
    #[cfg(feature = "kms")]
    encryption: Option<Arc<EncryptionServices>>,
}

impl<D, P> std::fmt::Debug for FullServiceContainer<D, P>
where
    D: DriverDialect + std::fmt::Debug + 'static,
    P: ConnectionStringParser,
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

impl<D, P> FullServiceContainer<D, P>
where
    D: DriverDialect + std::fmt::Debug + 'static,
    P: ConnectionStringParser,
{
    /// Create a service container with all services provided.
    ///
    /// The plugin service may be the full [`PluginService`](crate::connection_plugin_service::PluginService) (standard
    /// connections) or a `PartialPluginService` (monitors), wrapped in a
    /// [`PluginServiceHolder`].
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        plugins: PluginChain,
        plugin_service: PluginServiceHolder<D>,
        driver_dialect: D,
        parser: P,
        core_services: Arc<CoreServicesContainer>,
        configuration_profile: Option<Arc<ConfigurationProfile<D>>>,
        connection_provider_manager: ConnectionProviderManager<D>,
        #[cfg(feature = "iam")] credentials_handler: Option<Arc<dyn AwsCredentialsProviderHandler>>,
    ) -> Self {
        Self {
            plugins,
            plugin_service,
            driver_dialect,
            parser,
            core_services,
            configuration_profile,
            connection_provider_manager,
            #[cfg(feature = "iam")]
            credentials_handler,
            #[cfg(feature = "kms")]
            encryption: None,
        }
    }

    /// Attach per-connection encryption services to this container.
    #[cfg(feature = "kms")]
    pub fn with_encryption(mut self, encryption: Arc<EncryptionServices>) -> Self {
        self.encryption = Some(encryption);
        self
    }

    // -- Pipeline context builder --

    /// Build a `PipelineContext` from this container's services.
    ///
    /// Clones the current properties from `plugin_service` into the context.
    /// This snapshot is used for the duration of the pipeline call.
    pub fn pipeline_context(&self) -> PipelineContext<'_, D, P> {
        let ctx = PipelineContext::new(
            self.plugin_service.props(),
            &self.driver_dialect,
            &self.parser,
            &self.plugin_service,
            Arc::clone(&self.core_services),
            &self.connection_provider_manager,
            #[cfg(feature = "iam")]
            self.credentials_handler.as_deref(),
        );
        #[cfg(feature = "kms")]
        let ctx = ctx.with_encryption(self.encryption.as_deref());
        ctx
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

    pub fn plugin_service(&self) -> &PluginServiceHolder<D> {
        &self.plugin_service
    }

    pub fn driver_dialect(&self) -> &D {
        &self.driver_dialect
    }

    pub fn parser(&self) -> &P {
        &self.parser
    }

    // -- Accessors: shared services (via CoreServicesContainer) --

    /// Get the core services container (a borrow of the shared `Arc`'s contents).
    pub fn core_services(&self) -> &CoreServicesContainer {
        &self.core_services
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

    pub fn configuration_profile(&self) -> Option<&ConfigurationProfile<D>> {
        self.configuration_profile.as_deref()
    }

    /// Get the AWS credentials provider handler, if one was configured.
    #[cfg(feature = "iam")]
    pub fn credentials_handler(&self) -> Option<&dyn AwsCredentialsProviderHandler> {
        self.credentials_handler.as_deref()
    }

    /// Get the per-connection encryption services, if any were configured.
    #[cfg(feature = "kms")]
    pub fn encryption(&self) -> Option<&Arc<EncryptionServices>> {
        self.encryption.as_ref()
    }

    // -- Setters for late initialization --

    pub fn set_configuration_profile(&mut self, profile: Option<Arc<ConfigurationProfile<D>>>) {
        self.configuration_profile = profile;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connection_plugin_service::{PluginService, PluginServiceHolder};
    use crate::connection_provider::manager::ConnectionProviderManager;
    use crate::core_services_container::CoreServicesContainer;
    use crate::plugin_manager::PluginChain;
    use crate::profile::builder::Builder;
    use crate::profile::configuration_profile::ConfigurationProfile;
    use crate::properties::Properties;
    use crate::tests::mock::{MockDialect, MockParser};
    use rstest::*;

    type TestContainer = FullServiceContainer<MockDialect, MockParser>;

    fn make_container(
        core_services: Arc<CoreServicesContainer>,
        profile: Option<ConfigurationProfile<MockDialect>>,
    ) -> TestContainer {
        let props = Properties::new();
        let plugin_service = PluginService::<MockDialect>::new(
            props,
            "mock://somehost:5432".to_string(),
            crate::driver_dialect::DatabaseFamily::Postgres,
            None,
        )
        .unwrap();
        let plugins = PluginChain::new(Vec::new());

        FullServiceContainer::new(
            plugins,
            PluginServiceHolder::Full(plugin_service),
            MockDialect,
            MockParser,
            core_services,
            profile.map(Arc::new),
            ConnectionProviderManager::new(),
            #[cfg(feature = "iam")]
            None,
        )
    }

    #[fixture]
    fn core_services() -> Arc<CoreServicesContainer> {
        Arc::new(CoreServicesContainer::new())
    }

    #[fixture]
    fn container(core_services: Arc<CoreServicesContainer>) -> TestContainer {
        make_container(core_services, None)
    }

    #[fixture]
    fn container_with_profile(core_services: Arc<CoreServicesContainer>) -> TestContainer {
        let profile = Builder::<MockDialect, _>::new()
            .name("test-profile".to_string())
            .build()
            .unwrap();
        make_container(core_services, Some(profile))
    }

    // -- Shared services --

    #[rstest]
    fn core_services_returns_injected_arc(core_services: Arc<CoreServicesContainer>) {
        let container = make_container(Arc::clone(&core_services), None);
        let cs = container.core_services();
        // Verify it borrows the same allocation we injected.
        assert!(std::ptr::eq(cs, Arc::as_ptr(&core_services)));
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

        let profile = Builder::<MockDialect, _>::new()
            .name("new-profile".to_string())
            .build()
            .unwrap();
        container.set_configuration_profile(Some(Arc::new(profile)));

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
    fn pipeline_context_has_correct_references(core_services: Arc<CoreServicesContainer>) {
        let container = make_container(Arc::clone(&core_services), None);
        let ctx = container.pipeline_context();
        // Verify core_services shares the injected Arc's allocation.
        assert!(Arc::ptr_eq(&ctx.core_services, &core_services));
        // Verify driver_dialect points to the container's dialect
        assert!(std::ptr::eq(ctx.driver_dialect, container.driver_dialect()));
        // Verify parser points to the container's parser
        assert!(std::ptr::eq(ctx.parser, container.parser()));
    }

    // -- Encryption --

    #[cfg(feature = "kms")]
    #[rstest]
    fn new_container_has_no_encryption(container: TestContainer) {
        assert!(container.encryption().is_none());
        assert!(container.pipeline_context().encryption().is_none());
    }

    #[cfg(feature = "kms")]
    #[rstest]
    fn with_encryption_reaches_pipeline_context(container: TestContainer) {
        let services = Arc::new(EncryptionServices::new_for_tests());
        let container = container.with_encryption(Arc::clone(&services));
        assert!(Arc::ptr_eq(container.encryption().unwrap(), &services));
        // The context borrows the Arc's contents, so compare by the services address.
        assert!(std::ptr::eq(
            container.pipeline_context().encryption().unwrap(),
            services.as_ref()
        ));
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
